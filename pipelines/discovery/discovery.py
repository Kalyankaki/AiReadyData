"""Discovery engine core: profile sources and emit schema manifests.

Entry points:
    - `discover_source(...)` programmatic API
    - `python -m pipelines.discovery --source postgres --connection-name ...`
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import math
import statistics
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    import networkx as nx  # type: ignore
    _HAS_NX = True
except ImportError:  # pragma: no cover
    _HAS_NX = False

from .connectors import BaseConnector, Column, Table, get_connector
from .pii import PIIHit, detect_pii

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Profile dataclasses
# ---------------------------------------------------------------------------
@dataclass
class ColumnProfile:
    name: str
    data_type: str
    nullable: bool
    null_pct: float = 0.0
    distinct_count: int = 0
    distinct_pct: float = 0.0
    min_value: Optional[str] = None
    max_value: Optional[str] = None
    avg_value: Optional[float] = None
    stddev_value: Optional[float] = None
    percentiles: Dict[str, float] = field(default_factory=dict)
    top_10_values: List[Tuple[str, int]] = field(default_factory=list)
    pii: Optional[Dict[str, Any]] = None
    entropy: float = 0.0


@dataclass
class TableProfile:
    schema: str
    name: str
    kind: str
    row_count: int
    sampled_rows: int
    primary_key: List[str]
    foreign_keys: List[Dict[str, Any]]
    unique_keys: List[List[str]]
    columns: List[ColumnProfile]
    ai_readiness_score: float
    ai_readiness_breakdown: Dict[str, float]


@dataclass
class SourceManifest:
    source_name: str
    source_type: str
    discovered_at: str
    schemas: List[str]
    dependency_order: List[str]  # list of fqn in topological order
    tables: List[TableProfile]

    def to_json(self) -> str:
        return json.dumps(dataclasses.asdict(self), indent=2, default=str)


# ---------------------------------------------------------------------------
# AI Readiness scorer
# ---------------------------------------------------------------------------
class AIReadinessScorer:
    """Compute an AI-readiness score (0..100) for a profiled table.

    Weights:
      - completeness (30%)   1 - avg null_pct
      - uniqueness  (20%)    avg distinct_pct on non-PK columns
      - freshness   (20%)    proxied via updated_at column presence
      - cardinality (15%)    normalized entropy
      - referential (15%)    FK coverage
    """

    WEIGHTS = {
        "completeness": 0.30,
        "uniqueness": 0.20,
        "freshness": 0.20,
        "cardinality": 0.15,
        "referential": 0.15,
    }

    def score(self, table: Table, profiles: List[ColumnProfile]) -> Tuple[float, Dict[str, float]]:
        # completeness
        nulls = [c.null_pct for c in profiles] or [0.0]
        completeness = max(0.0, 1.0 - (sum(nulls) / len(nulls)))

        # uniqueness on non-PK columns
        non_pk = [c for c in profiles if c.name not in table.primary_key]
        if non_pk:
            uniqueness = sum(c.distinct_pct for c in non_pk) / len(non_pk)
        else:
            uniqueness = 1.0

        # freshness proxy: presence of updated_at / modified_at / last_update column
        freshness_cols = {"updated_at", "last_updated", "modified_at", "last_modified", "ts"}
        has_freshness = any(c.name.lower() in freshness_cols for c in profiles)
        freshness = 1.0 if has_freshness else 0.5

        # cardinality: normalized average entropy
        entropies = [c.entropy for c in profiles if c.entropy > 0]
        cardinality = (sum(entropies) / len(entropies)) if entropies else 0.0
        cardinality = min(1.0, cardinality / 4.0)  # normalize: 4 bits is "rich"

        # referential integrity: fraction of columns that are FKs (naive but useful)
        fk_cols = {col for fk in table.foreign_keys for col in fk.columns}
        referential = len(fk_cols) / max(1, len(profiles))
        # Tables with at least one FK relationship get a floor of 0.5
        if table.foreign_keys:
            referential = max(referential, 0.5)
        referential = min(1.0, referential * 2)  # amplify

        components = {
            "completeness": round(completeness, 4),
            "uniqueness": round(uniqueness, 4),
            "freshness": round(freshness, 4),
            "cardinality": round(cardinality, 4),
            "referential": round(referential, 4),
        }
        weighted = sum(self.WEIGHTS[k] * v for k, v in components.items())
        return round(weighted * 100, 2), components


# ---------------------------------------------------------------------------
# Column profiler
# ---------------------------------------------------------------------------
_NUMERIC_TYPES = {
    "int", "integer", "bigint", "smallint", "tinyint", "real", "double",
    "decimal", "numeric", "number", "float", "money", "int4", "int8",
}


def _is_numeric(col: Column) -> bool:
    base = (col.data_type or "").lower().split("(")[0].strip()
    return base in _NUMERIC_TYPES or any(t in base for t in _NUMERIC_TYPES)


def _safe_float(v: Any) -> Optional[float]:
    try:
        return float(v)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _quantile(sorted_vals: List[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * q
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    d0 = sorted_vals[f] * (c - k)
    d1 = sorted_vals[c] * (k - f)
    return d0 + d1


def _entropy(counts: Dict[Any, int]) -> float:
    total = sum(counts.values())
    if total == 0:
        return 0.0
    h = 0.0
    for c in counts.values():
        p = c / total
        if p > 0:
            h -= p * math.log2(p)
    return h


def profile_column(
    conn: BaseConnector,
    table: Table,
    col: Column,
    sample_limit: int,
) -> ColumnProfile:
    """Profile a single column using a LIMIT sample."""
    prof = ColumnProfile(name=col.name, data_type=col.data_type, nullable=col.nullable)
    qcol = conn.quote(col.name)
    qtable = conn.quote_table(table.schema, table.name)
    try:
        rows = conn.fetch(f"SELECT {qcol} FROM {qtable} LIMIT {sample_limit}")
    except Exception as exc:
        log.warning("profile fetch failed %s.%s: %s", table.fqn, col.name, exc)
        return prof

    values = [r[0] for r in rows]
    total = len(values) or 1
    nulls = sum(1 for v in values if v is None)
    non_null = [v for v in values if v is not None]

    prof.null_pct = nulls / total

    # distinct
    counts: Dict[Any, int] = {}
    for v in non_null:
        key = str(v) if not isinstance(v, (str, int, float, bool)) else v
        counts[key] = counts.get(key, 0) + 1
    prof.distinct_count = len(counts)
    prof.distinct_pct = len(counts) / total

    prof.entropy = _entropy(counts)

    # top 10
    top = sorted(counts.items(), key=lambda kv: kv[1], reverse=True)[:10]
    prof.top_10_values = [(str(k), v) for k, v in top]

    # numeric stats
    nums = [f for f in (_safe_float(v) for v in non_null) if f is not None]
    if nums and _is_numeric(col):
        prof.min_value = str(min(nums))
        prof.max_value = str(max(nums))
        prof.avg_value = sum(nums) / len(nums)
        if len(nums) > 1:
            try:
                prof.stddev_value = statistics.stdev(nums)
            except statistics.StatisticsError:
                prof.stddev_value = 0.0
        nums_sorted = sorted(nums)
        prof.percentiles = {
            "p5": _quantile(nums_sorted, 0.05),
            "p25": _quantile(nums_sorted, 0.25),
            "p50": _quantile(nums_sorted, 0.50),
            "p75": _quantile(nums_sorted, 0.75),
            "p95": _quantile(nums_sorted, 0.95),
            "p99": _quantile(nums_sorted, 0.99),
        }
    elif non_null:
        try:
            prof.min_value = str(min(non_null, key=lambda x: str(x)))
            prof.max_value = str(max(non_null, key=lambda x: str(x)))
        except Exception:
            pass

    # PII
    hit = detect_pii(col.name, non_null[:200])
    if hit:
        prof.pii = {"category": hit.category, "confidence": hit.confidence, "evidence": hit.evidence}
    return prof


# ---------------------------------------------------------------------------
# Dependency graph (topological sort)
# ---------------------------------------------------------------------------
def topological_order(tables: List[Table]) -> List[str]:
    if _HAS_NX:
        g = nx.DiGraph()
        for t in tables:
            g.add_node(t.fqn)
        for t in tables:
            for fk in t.foreign_keys:
                ref = f"{fk.ref_schema}.{fk.ref_table}"
                if ref in g.nodes:
                    g.add_edge(ref, t.fqn)
        try:
            return list(nx.topological_sort(g))
        except nx.NetworkXUnfeasible:
            log.warning("Cyclic FK graph detected — falling back to insertion order")
            return [t.fqn for t in tables]
    # Fallback Kahn's algorithm
    nodes = {t.fqn: set() for t in tables}
    for t in tables:
        for fk in t.foreign_keys:
            ref = f"{fk.ref_schema}.{fk.ref_table}"
            if ref in nodes and ref != t.fqn:
                nodes[t.fqn].add(ref)
    order: List[str] = []
    while nodes:
        ready = [n for n, deps in nodes.items() if not deps]
        if not ready:
            # cycle fallback
            order.extend(nodes.keys())
            break
        for n in ready:
            order.append(n)
            del nodes[n]
        for deps in nodes.values():
            deps.difference_update(ready)
    return order


# ---------------------------------------------------------------------------
# Main discover API
# ---------------------------------------------------------------------------
def discover_source(
    source_type: str,
    connection_name: str,
    connection_kwargs: Dict[str, Any],
    output_dir: Optional[Path] = None,
    schemas: Optional[List[str]] = None,
    sample_limit: int = 5000,
) -> SourceManifest:
    """Run end-to-end discovery against a source and persist the manifest."""
    from config import ensure_runtime_dirs
    import config.settings as _cfg

    ensure_runtime_dirs()
    out_dir = Path(output_dir) if output_dir else _cfg.MANIFESTS_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    scorer = AIReadinessScorer()
    table_profiles: List[TableProfile] = []
    raw_tables: List[Table] = []

    with get_connector(source_type, connection_name, **connection_kwargs) as conn:
        schemas_to_scan = schemas or conn.list_schemas()
        for sch in schemas_to_scan:
            for t in conn.list_tables(sch):
                conn.describe_table(t)
                raw_tables.append(t)

        dep_order = topological_order(raw_tables)

        for t in raw_tables:
            col_profs: List[ColumnProfile] = []
            for col in t.columns:
                col_profs.append(profile_column(conn, t, col, sample_limit))
            score, breakdown = scorer.score(t, col_profs)
            table_profiles.append(
                TableProfile(
                    schema=t.schema,
                    name=t.name,
                    kind=t.kind,
                    row_count=t.row_count,
                    sampled_rows=min(sample_limit, t.row_count or sample_limit),
                    primary_key=t.primary_key,
                    foreign_keys=[asdict(fk) for fk in t.foreign_keys],
                    unique_keys=t.unique_keys,
                    columns=col_profs,
                    ai_readiness_score=score,
                    ai_readiness_breakdown=breakdown,
                )
            )

    manifest = SourceManifest(
        source_name=connection_name,
        source_type=source_type,
        discovered_at=datetime.now(timezone.utc).isoformat(),
        schemas=schemas_to_scan,
        dependency_order=dep_order,
        tables=table_profiles,
    )
    out_path = out_dir / f"{connection_name}.json"
    out_path.write_text(manifest.to_json())
    log.info("Wrote manifest: %s (%d tables)", out_path, len(table_profiles))
    return manifest


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _parse_conn_kwargs(pairs: List[str]) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    for p in pairs:
        if "=" not in p:
            continue
        k, v = p.split("=", 1)
        result[k.strip()] = v.strip()
    return result


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser("aireadydata-discovery")
    parser.add_argument("--source", required=True, choices=["oracle", "postgres", "postgresql", "sqlite"])
    parser.add_argument("--connection-name", required=True)
    parser.add_argument("--output-dir", default=None)
    parser.add_argument("--schemas", default=None, help="Comma-separated list")
    parser.add_argument("--sample-limit", type=int, default=5000)
    parser.add_argument("--conn", action="append", default=[],
                        help="Connection kwarg in key=value form (repeatable)")
    args = parser.parse_args(argv)

    schemas = args.schemas.split(",") if args.schemas else None
    conn_kwargs = _parse_conn_kwargs(args.conn)
    manifest = discover_source(
        source_type=args.source,
        connection_name=args.connection_name,
        connection_kwargs=conn_kwargs,
        output_dir=Path(args.output_dir) if args.output_dir else None,
        schemas=schemas,
        sample_limit=args.sample_limit,
    )
    print(f"Discovered {len(manifest.tables)} tables. Manifest: {args.connection_name}.json")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
