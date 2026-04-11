"""Generate Bronze/Silver/Gold/Platinum layer artifacts from a manifest.

The generator emits:
  * Delta DDL (SQL) per layer under ``pipelines/architect/out/{source}/{layer}``
  * One Fabric notebook (.ipynb) per table per layer under ``notebooks/``
  * A high-level ``MedallionPlan`` dataclass returned by ``generate_medallion``

Chunking of long text columns uses a naïve word-splitter (tiktoken is optional
and imported lazily; we fall back to whitespace tokenization if unavailable).
"""
from __future__ import annotations

import dataclasses
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from .types import map_source_type_to_spark
from .notebook_writer import build_cells, write_notebook

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Plan dataclasses
# ---------------------------------------------------------------------------
@dataclass
class LayerTable:
    layer: str            # bronze | silver | gold | platinum
    name: str             # physical table name
    ddl: str
    notebook_path: Optional[str] = None
    partitioned_by: List[str] = field(default_factory=list)
    z_order_columns: List[str] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)


@dataclass
class MedallionPlan:
    source_name: str
    bronze: List[LayerTable] = field(default_factory=list)
    silver: List[LayerTable] = field(default_factory=list)
    gold: List[LayerTable] = field(default_factory=list)
    platinum: List[LayerTable] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "source_name": self.source_name,
            "bronze": [dataclasses.asdict(b) for b in self.bronze],
            "silver": [dataclasses.asdict(s) for s in self.silver],
            "gold": [dataclasses.asdict(g) for g in self.gold],
            "platinum": [dataclasses.asdict(p) for p in self.platinum],
        }


# ---------------------------------------------------------------------------
# Bronze DDL
# ---------------------------------------------------------------------------
def _bronze_ddl(source_name: str, table: Dict[str, Any]) -> str:
    cols = []
    for c in table["columns"]:
        spark_t, _ = map_source_type_to_spark(
            c["data_type"],
            c.get("numeric_precision") if "numeric_precision" in c else None,
            c.get("numeric_scale") if "numeric_scale" in c else None,
        )
        cols.append(f"  {c['name']} {spark_t}")
    # System columns
    cols.extend([
        "  _source_system STRING",
        "  _source_table STRING",
        "  _ingested_at TIMESTAMP",
        "  _batch_id STRING",
        "  _row_hash STRING",
        "  _operation STRING",
        "  _ingested_date DATE",
    ])
    body = ",\n".join(cols)
    return (
        f"-- Bronze: {source_name}.{table['name']}\n"
        f"CREATE TABLE IF NOT EXISTS bronze_{source_name}_{table['name']} (\n{body}\n)\n"
        f"USING DELTA\n"
        f"PARTITIONED BY (_ingested_date)\n"
        f"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');\n"
    )


# ---------------------------------------------------------------------------
# Silver DDL + transform
# ---------------------------------------------------------------------------
_DIM_HEURISTIC_MAX_ROWS = 50_000


def _is_dimension(table: Dict[str, Any]) -> bool:
    return (table.get("row_count") or 0) <= _DIM_HEURISTIC_MAX_ROWS and bool(table.get("primary_key"))


def _silver_ddl(source_name: str, table: Dict[str, Any]) -> str:
    cols = []
    for c in table["columns"]:
        spark_t, _ = map_source_type_to_spark(c["data_type"])
        cols.append(f"  {c['name']} {spark_t}")
    if _is_dimension(table):
        cols.extend([
            "  effective_from TIMESTAMP",
            "  effective_to TIMESTAMP",
            "  is_current BOOLEAN",
        ])
    cols.append("  _updated_at TIMESTAMP")
    body = ",\n".join(cols)
    return (
        f"-- Silver: cleansed/typed/deduplicated\n"
        f"CREATE TABLE IF NOT EXISTS silver_{source_name}_{table['name']} (\n{body}\n)\n"
        f"USING DELTA\n"
        f"TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true');\n"
    )


def _silver_transform_sql(source_name: str, table: Dict[str, Any]) -> str:
    pk = table.get("primary_key") or ["_row_hash"]
    order_col = "_ingested_at"
    pk_csv = ", ".join(pk)
    cleansing_exprs = []
    for c in table["columns"]:
        name = c["name"]
        dt = (c["data_type"] or "").upper()
        if "CHAR" in dt or dt in ("TEXT",):
            if name.lower() in ("country", "country_code", "currency", "currency_code"):
                cleansing_exprs.append(f"UPPER(TRIM({name})) AS {name}")
            else:
                cleansing_exprs.append(f"TRIM({name}) AS {name}")
        elif dt in ("DATE", "TIMESTAMP") or "TIMESTAMP" in dt:
            cleansing_exprs.append(f"CAST({name} AS TIMESTAMP) AS {name}")
        else:
            cleansing_exprs.append(name)
    select_list = ",\n    ".join(cleansing_exprs)
    return (
        f"-- Silver transform\n"
        f"INSERT OVERWRITE silver_{source_name}_{table['name']}\n"
        f"WITH deduped AS (\n"
        f"  SELECT *,\n"
        f"    ROW_NUMBER() OVER (PARTITION BY {pk_csv} ORDER BY {order_col} DESC) AS _rn\n"
        f"  FROM bronze_{source_name}_{table['name']}\n"
        f")\n"
        f"SELECT\n    {select_list},\n    current_timestamp() AS _updated_at\n"
        f"FROM deduped WHERE _rn = 1;\n"
    )


# ---------------------------------------------------------------------------
# Gold DDL
# ---------------------------------------------------------------------------
def _gold_ddl(source_name: str, table: Dict[str, Any], top_cardinality: List[str]) -> str:
    z_hint = ",".join(top_cardinality[:3]) if top_cardinality else ""
    zhint_sql = (
        f"-- Suggested Z-ORDER: {z_hint}\n" if z_hint else ""
    )
    # Aggregation: daily rollup if table has an order_date / created_at / event_ts column
    ts_candidates = {"order_date", "created_at", "event_ts", "updated_at", "processed_at"}
    ts_col = next((c["name"] for c in table["columns"] if c["name"].lower() in ts_candidates), None)
    numeric_cols = [c["name"] for c in table["columns"]
                    if any(t in (c["data_type"] or "").upper() for t in ("INT", "NUM", "DEC", "FLOAT", "DOUBLE", "REAL"))]
    if ts_col and numeric_cols:
        agg_cols = ",\n       ".join([f"SUM({c}) AS {c}_sum, AVG({c}) AS {c}_avg" for c in numeric_cols[:5]])
        sql = (
            f"{zhint_sql}"
            f"-- Gold daily aggregate\n"
            f"CREATE OR REPLACE TABLE gold_{source_name}_{table['name']}_daily\n"
            f"USING DELTA AS\n"
            f"SELECT date_trunc('DAY', {ts_col}) AS bucket_day,\n"
            f"       COUNT(*) AS row_count,\n"
            f"       {agg_cols}\n"
            f"FROM silver_{source_name}_{table['name']}\n"
            f"GROUP BY 1;\n"
        )
    else:
        sql = (
            f"{zhint_sql}"
            f"-- Gold pre-joined wide table\n"
            f"CREATE OR REPLACE TABLE gold_{source_name}_{table['name']}\n"
            f"USING DELTA AS SELECT * FROM silver_{source_name}_{table['name']};\n"
        )
    return sql


# ---------------------------------------------------------------------------
# Platinum / AI feature tables
# ---------------------------------------------------------------------------
def _platinum_ddl(source_name: str, table: Dict[str, Any]) -> str:
    pk = (table.get("primary_key") or [None])[0]
    numeric_cols = [c["name"] for c in table["columns"]
                    if any(t in (c["data_type"] or "").upper() for t in ("INT", "NUM", "DEC", "FLOAT", "DOUBLE", "REAL"))
                    and c["name"] != pk]
    if not pk or not numeric_cols:
        return f"-- Platinum: no feature table candidate for {table['name']}\n"
    windows = [1, 7, 30, 90, 365]
    feature_exprs: List[str] = []
    for w in windows:
        for col in numeric_cols[:5]:
            feature_exprs.append(
                f"    AVG({col}) OVER (PARTITION BY {pk} "
                f"ORDER BY _updated_at RANGE BETWEEN INTERVAL {w} DAYS PRECEDING AND CURRENT ROW) AS {col}_avg_{w}d"
            )
    body = ",\n".join(feature_exprs)
    return (
        f"-- Platinum: feature table for {table['name']}\n"
        f"CREATE OR REPLACE TABLE platinum_{source_name}_{table['name']}_features\n"
        f"USING DELTA AS\n"
        f"SELECT {pk}, _updated_at,\n{body}\n"
        f"FROM silver_{source_name}_{table['name']};\n"
    )


def _chunk_table_ddl(source_name: str, table: Dict[str, Any]) -> Optional[str]:
    text_cols = [c for c in table["columns"]
                 if (c.get("data_type") or "").upper() in ("CLOB", "NCLOB", "TEXT")
                 or ("max" in str(c.get("top_10_values") or "").lower())]
    # Also add: STRING columns where min/max suggest >200 chars
    long_text = [c["name"] for c in table["columns"]
                 if (c.get("max_value") and len(str(c["max_value"])) > 200)]
    if not long_text:
        return None
    col = long_text[0]
    pk = (table.get("primary_key") or ["_row_hash"])[0]
    return (
        f"-- Platinum: text chunks for {table['name']}.{col}\n"
        f"CREATE TABLE IF NOT EXISTS platinum_{source_name}_{table['name']}_chunks (\n"
        f"  entity_id STRING,\n"
        f"  chunk_index INT,\n"
        f"  chunk_text STRING,\n"
        f"  token_count INT\n"
        f") USING DELTA;\n"
        f"-- Populate via chunk_text UDF with max 512 tokens (see pipelines/architect/chunking.py)\n"
    )


# ---------------------------------------------------------------------------
# Main generator
# ---------------------------------------------------------------------------
def generate_medallion(
    manifest_path: Path,
    output_dir: Optional[Path] = None,
    notebooks_dir: Optional[Path] = None,
) -> MedallionPlan:
    """Generate the full medallion plan from a manifest JSON file."""
    manifest = json.loads(Path(manifest_path).read_text())
    source_name = manifest["source_name"]
    out_root = Path(output_dir or Path(__file__).parent / "out") / source_name
    notebooks_root = Path(notebooks_dir or Path(__file__).parent.parent.parent / "notebooks") / source_name
    out_root.mkdir(parents=True, exist_ok=True)
    notebooks_root.mkdir(parents=True, exist_ok=True)

    plan = MedallionPlan(source_name=source_name)

    for table in manifest["tables"]:
        tname = table["name"]
        # Top cardinality columns for Z-ORDER
        top_cols = sorted(
            [(c["name"], c.get("distinct_count", 0)) for c in table["columns"]],
            key=lambda kv: kv[1],
            reverse=True,
        )
        top_card = [c[0] for c in top_cols]

        # Bronze
        bronze_ddl = _bronze_ddl(source_name, table)
        (out_root / "bronze").mkdir(parents=True, exist_ok=True)
        (out_root / "bronze" / f"{tname}.sql").write_text(bronze_ddl)
        nb_path = notebooks_root / f"bronze_{tname}.ipynb"
        write_notebook(
            nb_path,
            build_cells(
                f"# Bronze — {source_name}.{tname}\nRaw landing with source-faithful schema.",
                bronze_ddl,
                f"# PySpark write (JDBC)\n"
                f"df = (spark.read.format('jdbc').option('dbtable', '{table['schema']}.{tname}').load())\n"
                f"(df.withColumn('_source_system', lit('{source_name}'))\n"
                f"    .withColumn('_source_table', lit('{tname}'))\n"
                f"    .withColumn('_ingested_at', current_timestamp())\n"
                f"    .write.format('delta').mode('append')\n"
                f"    .saveAsTable('bronze_{source_name}_{tname}'))",
            ),
        )
        plan.bronze.append(
            LayerTable("bronze", f"bronze_{source_name}_{tname}", bronze_ddl,
                       notebook_path=str(nb_path), partitioned_by=["_ingested_date"])
        )

        # Silver
        silver_ddl = _silver_ddl(source_name, table)
        silver_xform = _silver_transform_sql(source_name, table)
        (out_root / "silver").mkdir(parents=True, exist_ok=True)
        (out_root / "silver" / f"{tname}.sql").write_text(silver_ddl + "\n" + silver_xform)
        nb_path = notebooks_root / f"silver_{tname}.ipynb"
        write_notebook(
            nb_path,
            build_cells(
                f"# Silver — {source_name}.{tname}\nCleansed, typed, deduplicated. SCD2={_is_dimension(table)}.",
                silver_ddl,
                silver_xform,
            ),
        )
        plan.silver.append(
            LayerTable("silver", f"silver_{source_name}_{tname}", silver_ddl,
                       notebook_path=str(nb_path),
                       notes=["SCD2" if _is_dimension(table) else "type-1"])
        )

        # Gold
        gold_sql = _gold_ddl(source_name, table, top_card)
        (out_root / "gold").mkdir(parents=True, exist_ok=True)
        (out_root / "gold" / f"{tname}.sql").write_text(gold_sql)
        nb_path = notebooks_root / f"gold_{tname}.ipynb"
        write_notebook(
            nb_path,
            build_cells(
                f"# Gold — {source_name}.{tname}\nBusiness-ready aggregate / wide table.",
                gold_sql,
            ),
        )
        plan.gold.append(
            LayerTable("gold", f"gold_{source_name}_{tname}", gold_sql,
                       notebook_path=str(nb_path), z_order_columns=top_card[:3])
        )

        # Platinum
        plat_sql = _platinum_ddl(source_name, table)
        chunk_sql = _chunk_table_ddl(source_name, table)
        full_plat = plat_sql + ("\n" + chunk_sql if chunk_sql else "")
        (out_root / "platinum").mkdir(parents=True, exist_ok=True)
        (out_root / "platinum" / f"{tname}.sql").write_text(full_plat)
        nb_path = notebooks_root / f"platinum_{tname}.ipynb"
        write_notebook(
            nb_path,
            build_cells(
                f"# Platinum / AI — {source_name}.{tname}\nFeature table + optional text chunks (512 tokens each).",
                full_plat,
            ),
        )
        plan.platinum.append(
            LayerTable("platinum", f"platinum_{source_name}_{tname}_features", full_plat,
                       notebook_path=str(nb_path))
        )

    # Write the full plan JSON
    (out_root / "plan.json").write_text(json.dumps(plan.to_dict(), indent=2))
    log.info("Generated medallion plan for %s — %d tables", source_name, len(manifest["tables"]))
    return plan


def main(argv: Optional[List[str]] = None) -> int:
    import argparse
    logging.basicConfig(level=logging.INFO)
    p = argparse.ArgumentParser("aireadydata-architect")
    p.add_argument("--manifest", required=True)
    p.add_argument("--output-dir", default=None)
    args = p.parse_args(argv)
    plan = generate_medallion(Path(args.manifest), Path(args.output_dir) if args.output_dir else None)
    print(f"Bronze: {len(plan.bronze)}  Silver: {len(plan.silver)}  Gold: {len(plan.gold)}  Platinum: {len(plan.platinum)}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
