"""Data Quality engine.

Generates rules from a manifest (null, uniqueness, range, regex, referential,
volume, freshness) and executes them against an in-memory record set.  Failed
records are routed to a quarantine sink.  Each run emits a summary DQResult.
"""
from __future__ import annotations

import json
import logging
import re
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Rule dataclasses
# ---------------------------------------------------------------------------
@dataclass
class DQRule:
    rule_id: str
    rule_type: str            # null | unique | range | regex | referential | volume | freshness
    table: str
    column: Optional[str] = None
    params: Dict[str, Any] = field(default_factory=dict)
    severity: str = "error"    # error | warn
    description: str = ""


@dataclass
class DQResult:
    batch_id: str
    table: str
    timestamp: str
    total_rules: int
    passed: int
    failed: int
    score: float
    failed_records: int
    quarantined: int
    rule_breakdown: List[Dict[str, Any]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Rule generation from manifest
# ---------------------------------------------------------------------------
_PII_PATTERNS = {
    "SSN": r"^\d{3}-?\d{2}-?\d{4}$",
    "EMAIL": r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$",
    "PHONE": r"^\+?\d[\d\s\-\(\)]{7,}$",
}


def generate_rules_from_manifest(manifest: Dict[str, Any]) -> List[DQRule]:
    """Derive DQ rules for every table in a manifest."""
    rules: List[DQRule] = []
    for t in manifest.get("tables", []):
        table_name = t["name"]
        # Volume baseline
        baseline = t.get("row_count", 0)
        if baseline > 0:
            rules.append(DQRule(
                rule_id=f"vol_{table_name}",
                rule_type="volume",
                table=table_name,
                params={"min": int(baseline * 0.8), "max": int(baseline * 1.2)},
                description=f"Row count within ±20% of {baseline}",
            ))
        # Freshness if we have a timestamp-ish column
        ts_cols = [c["name"] for c in t["columns"]
                   if c["name"].lower() in ("updated_at", "modified_at", "last_update", "processed_at")]
        if ts_cols:
            rules.append(DQRule(
                rule_id=f"fresh_{table_name}",
                rule_type="freshness",
                table=table_name,
                column=ts_cols[0],
                params={"max_age_days": 7},
                description=f"MAX({ts_cols[0]}) within 7 days",
            ))
        # Column rules
        for c in t["columns"]:
            col = c["name"]
            # null
            if c.get("null_pct", 1.0) == 0.0:
                rules.append(DQRule(
                    rule_id=f"null_{table_name}_{col}",
                    rule_type="null",
                    table=table_name,
                    column=col,
                    description=f"{col} must not be null",
                ))
            # uniqueness
            if c.get("distinct_pct", 0.0) > 0.999:
                rules.append(DQRule(
                    rule_id=f"uniq_{table_name}_{col}",
                    rule_type="unique",
                    table=table_name,
                    column=col,
                    description=f"{col} must be unique",
                ))
            # range
            pcts = c.get("percentiles") or {}
            if pcts and "p5" in pcts and "p95" in pcts:
                rules.append(DQRule(
                    rule_id=f"range_{table_name}_{col}",
                    rule_type="range",
                    table=table_name,
                    column=col,
                    params={"min": float(pcts["p5"]), "max": float(pcts["p95"])},
                    severity="warn",
                    description=f"{col} within p5..p95",
                ))
            # regex (PII)
            pii = c.get("pii")
            if pii and pii.get("category") in _PII_PATTERNS:
                rules.append(DQRule(
                    rule_id=f"regex_{table_name}_{col}",
                    rule_type="regex",
                    table=table_name,
                    column=col,
                    params={"pattern": _PII_PATTERNS[pii["category"]]},
                    description=f"{col} must match {pii['category']} pattern",
                ))
        # Referential rules
        for fk in t.get("foreign_keys", []):
            rules.append(DQRule(
                rule_id=f"ref_{table_name}_{fk['name']}",
                rule_type="referential",
                table=table_name,
                params={
                    "columns": fk["columns"],
                    "ref_table": fk["ref_table"],
                    "ref_columns": fk["ref_columns"],
                },
                description=f"FK {fk['name']}: {fk['columns']} → {fk['ref_table']}.{fk['ref_columns']}",
            ))
    return rules


# ---------------------------------------------------------------------------
# DQ Engine
# ---------------------------------------------------------------------------
class DQEngine:
    """Execute DQ rules against an in-memory record set.

    The ``lookup`` parameter is used for referential checks: supply a callable
    returning the parent table's rows (or a set of PK tuples) for a given
    table name. In production this wraps a Spark DataFrame lookup.
    """

    def __init__(
        self,
        rules: Sequence[DQRule],
        quarantine_sink: Optional[Callable[[str, Dict[str, Any], List[str]], None]] = None,
        metrics_sink: Optional[Callable[[DQResult], None]] = None,
        pass_threshold: float = 95.0,
        lookup: Optional[Callable[[str], Iterable[Dict[str, Any]]]] = None,
    ):
        self.rules = list(rules)
        self.quarantine_sink = quarantine_sink
        self.metrics_sink = metrics_sink
        self.pass_threshold = pass_threshold
        self.lookup = lookup

    # ---------------------- individual rule evaluators -----------------------
    def _eval_null(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        bad: List[int] = []
        for i, r in enumerate(records):
            if r.get(rule.column) is None:
                bad.append(i)
        return bad

    def _eval_unique(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        seen: Dict[Any, int] = {}
        bad: List[int] = []
        for i, r in enumerate(records):
            v = r.get(rule.column)
            if v in seen:
                bad.append(i)
            else:
                seen[v] = i
        return bad

    def _eval_range(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        lo = rule.params.get("min")
        hi = rule.params.get("max")
        bad: List[int] = []
        for i, r in enumerate(records):
            v = r.get(rule.column)
            try:
                x = float(v) if v is not None else None
            except (ValueError, TypeError):
                x = None
            if x is None:
                continue
            if (lo is not None and x < lo) or (hi is not None and x > hi):
                bad.append(i)
        return bad

    def _eval_regex(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        pat = re.compile(rule.params["pattern"])
        bad: List[int] = []
        for i, r in enumerate(records):
            v = r.get(rule.column)
            if v is None:
                continue
            if not pat.match(str(v)):
                bad.append(i)
        return bad

    def _eval_referential(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        if not self.lookup:
            return []
        ref_rows = list(self.lookup(rule.params["ref_table"]))
        ref_cols = rule.params["ref_columns"]
        valid_keys = {tuple(r.get(c) for c in ref_cols) for r in ref_rows}
        src_cols = rule.params["columns"]
        bad: List[int] = []
        for i, r in enumerate(records):
            key = tuple(r.get(c) for c in src_cols)
            if None in key:
                continue
            if key not in valid_keys:
                bad.append(i)
        return bad

    def _eval_volume(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        lo = rule.params.get("min", 0)
        hi = rule.params.get("max")
        n = len(records)
        if (lo is not None and n < lo) or (hi is not None and n > hi):
            return list(range(n))  # mark full batch as failing volume
        return []

    def _eval_freshness(self, rule: DQRule, records: List[Dict[str, Any]]) -> List[int]:
        if not records:
            return []
        max_age_days = rule.params.get("max_age_days", 7)
        now = datetime.now(timezone.utc)
        values: List[datetime] = []
        for r in records:
            v = r.get(rule.column)
            if isinstance(v, datetime):
                values.append(v if v.tzinfo else v.replace(tzinfo=timezone.utc))
            elif isinstance(v, str):
                try:
                    parsed = datetime.fromisoformat(v.replace("Z", "+00:00"))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    values.append(parsed)
                except ValueError:
                    pass
        if not values:
            return list(range(len(records)))
        max_ts = max(values)
        age = (now - max_ts).days
        if age > max_age_days:
            return list(range(len(records)))
        return []

    # ------------------------------ run --------------------------------------
    def run(self, table: str, records: List[Dict[str, Any]], batch_id: Optional[str] = None) -> DQResult:
        batch_id = batch_id or uuid.uuid4().hex
        table_rules = [r for r in self.rules if r.table == table]
        passed = 0
        failed = 0
        breakdown: List[Dict[str, Any]] = []
        failing_idx: Dict[int, List[str]] = {}

        evaluators = {
            "null": self._eval_null,
            "unique": self._eval_unique,
            "range": self._eval_range,
            "regex": self._eval_regex,
            "referential": self._eval_referential,
            "volume": self._eval_volume,
            "freshness": self._eval_freshness,
        }

        for rule in table_rules:
            fn = evaluators.get(rule.rule_type)
            if not fn:
                continue
            try:
                bad_idx = fn(rule, records)
            except Exception as exc:
                log.warning("rule %s crashed: %s", rule.rule_id, exc)
                bad_idx = []
            rule_failed = len(bad_idx)
            breakdown.append({
                "rule_id": rule.rule_id,
                "type": rule.rule_type,
                "column": rule.column,
                "failed_records": rule_failed,
                "severity": rule.severity,
            })
            if rule_failed:
                failed += 1
                if rule.severity == "error":
                    for i in bad_idx:
                        failing_idx.setdefault(i, []).append(rule.rule_id)
            else:
                passed += 1

        total = max(1, passed + failed)
        score = (passed / total) * 100.0 if total else 100.0

        # Route failing records to quarantine
        quarantined = 0
        if failing_idx and self.quarantine_sink:
            for idx, rule_ids in failing_idx.items():
                self.quarantine_sink(table, records[idx], rule_ids)
                quarantined += 1

        result = DQResult(
            batch_id=batch_id,
            table=table,
            timestamp=datetime.now(timezone.utc).isoformat(),
            total_rules=len(table_rules),
            passed=passed,
            failed=failed,
            score=round(score, 2),
            failed_records=sum(1 for _ in failing_idx),
            quarantined=quarantined,
            rule_breakdown=breakdown,
        )
        if self.metrics_sink:
            self.metrics_sink(result)
        return result

    def should_quarantine_batch(self, result: DQResult) -> bool:
        return result.score < self.pass_threshold


# ---------------------------------------------------------------------------
# File-backed quarantine sink
# ---------------------------------------------------------------------------
class QuarantineSink:
    """Append-only JSONL quarantine.

    Production swap: Delta table ``quarantine_lakehouse``.
    """

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def __call__(self, table: str, record: Dict[str, Any], rules: List[str]) -> None:
        entry = {
            "source_table": table,
            "record_json": json.dumps(record, default=str),
            "failed_rules": rules,
            "failure_timestamp": datetime.now(timezone.utc).isoformat(),
        }
        with self.path.open("a") as f:
            f.write(json.dumps(entry, default=str) + "\n")

    def read_all(self) -> List[Dict[str, Any]]:
        if not self.path.exists():
            return []
        return [json.loads(l) for l in self.path.read_text().splitlines() if l.strip()]


class MetricsSink:
    """Append DQ results to a JSONL metrics file."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def __call__(self, result: DQResult) -> None:
        with self.path.open("a") as f:
            f.write(json.dumps(asdict(result), default=str) + "\n")

    def read_all(self) -> List[Dict[str, Any]]:
        if not self.path.exists():
            return []
        return [json.loads(l) for l in self.path.read_text().splitlines() if l.strip()]
