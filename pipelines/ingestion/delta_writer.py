"""Delta-writer abstraction.

- ``SparkDeltaWriter`` is used when a SparkSession is available (real Fabric /
  Databricks runtime).
- ``LocalDeltaWriter`` simulates a Delta table by writing JSONL files into
  ``data/onelake/{layer}/{table}/``.  It supports append / overwrite / merge
  semantics sufficient for local testing.
"""
from __future__ import annotations

import abc
import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence

log = logging.getLogger(__name__)


def _row_hash(row: Dict[str, Any]) -> str:
    canonical = json.dumps({k: row[k] for k in sorted(row)}, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


# ---------------------------------------------------------------------------
# Abstract writer
# ---------------------------------------------------------------------------
class DeltaWriter(abc.ABC):
    """Common API for Delta writers."""

    @abc.abstractmethod
    def append(self, table: str, rows: Sequence[Dict[str, Any]]) -> int: ...

    @abc.abstractmethod
    def overwrite(self, table: str, rows: Sequence[Dict[str, Any]]) -> int: ...

    @abc.abstractmethod
    def merge(
        self,
        table: str,
        rows: Sequence[Dict[str, Any]],
        pk_columns: Sequence[str],
    ) -> int: ...

    @abc.abstractmethod
    def read(self, table: str) -> List[Dict[str, Any]]: ...

    @abc.abstractmethod
    def count(self, table: str) -> int: ...


# ---------------------------------------------------------------------------
# Local (JSONL) writer
# ---------------------------------------------------------------------------
class LocalDeltaWriter(DeltaWriter):
    """JSONL-backed simulation of Delta.

    Layout::

        data/onelake/
          bronze/<table>/part-<uuid>.jsonl
          bronze/<table>/_manifest.json

    Each append creates a new part file, each overwrite replaces the directory,
    merge rewrites the single consolidated part file.
    """

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    # Helpers -----------------------------------------------------------------
    def _table_dir(self, table: str) -> Path:
        return self.root / table

    def _all_parts(self, table: str) -> List[Path]:
        d = self._table_dir(table)
        if not d.exists():
            return []
        return sorted(d.glob("part-*.jsonl"))

    @staticmethod
    def _enrich_row(row: Dict[str, Any], batch_id: str, source_system: str, source_table: str) -> Dict[str, Any]:
        enriched = dict(row)
        enriched.setdefault("_source_system", source_system)
        enriched.setdefault("_source_table", source_table)
        enriched.setdefault("_ingested_at", datetime.now(timezone.utc).isoformat())
        enriched.setdefault("_batch_id", batch_id)
        enriched.setdefault("_operation", "I")
        enriched.setdefault("_ingested_date", datetime.now(timezone.utc).date().isoformat())
        enriched["_row_hash"] = _row_hash(row)
        return enriched

    # Core API ----------------------------------------------------------------
    def append(self, table: str, rows: Sequence[Dict[str, Any]]) -> int:
        if not rows:
            return 0
        d = self._table_dir(table)
        d.mkdir(parents=True, exist_ok=True)
        part = d / f"part-{uuid.uuid4().hex}.jsonl"
        with part.open("w") as f:
            for r in rows:
                f.write(json.dumps(r, default=str) + "\n")
        self._bump_manifest(table, added_rows=len(rows))
        return len(rows)

    def overwrite(self, table: str, rows: Sequence[Dict[str, Any]]) -> int:
        d = self._table_dir(table)
        if d.exists():
            for p in d.glob("*"):
                p.unlink()
        return self.append(table, rows)

    def merge(
        self,
        table: str,
        rows: Sequence[Dict[str, Any]],
        pk_columns: Sequence[str],
    ) -> int:
        if not rows:
            return 0
        existing = {tuple(r.get(k) for k in pk_columns): r for r in self.read(table)}
        for r in rows:
            key = tuple(r.get(k) for k in pk_columns)
            op = r.get("_operation", "I").upper()
            if op == "D":
                existing.pop(key, None)
            else:
                existing[key] = r
        return self.overwrite(table, list(existing.values()))

    def read(self, table: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for p in self._all_parts(table):
            with p.open() as f:
                for line in f:
                    if line.strip():
                        out.append(json.loads(line))
        return out

    def count(self, table: str) -> int:
        total = 0
        for p in self._all_parts(table):
            with p.open() as f:
                for _ in f:
                    total += 1
        return total

    def _bump_manifest(self, table: str, added_rows: int) -> None:
        m_path = self._table_dir(table) / "_manifest.json"
        m = {"rows": 0, "parts": 0, "updated_at": ""}
        if m_path.exists():
            try:
                m = json.loads(m_path.read_text())
            except Exception:
                pass
        m["rows"] = int(m.get("rows", 0)) + added_rows
        m["parts"] = len(self._all_parts(table))
        m["updated_at"] = datetime.now(timezone.utc).isoformat()
        m_path.write_text(json.dumps(m, indent=2))


# ---------------------------------------------------------------------------
# Spark writer (real)
# ---------------------------------------------------------------------------
class SparkDeltaWriter(DeltaWriter):  # pragma: no cover - only runs inside Spark
    def __init__(self, spark: "Any", root: str):
        self.spark = spark
        self.root = root

    def _path(self, table: str) -> str:
        return f"{self.root}/{table}"

    def append(self, table: str, rows: Sequence[Dict[str, Any]]) -> int:
        df = self.spark.createDataFrame(rows)
        df.write.format("delta").mode("append").save(self._path(table))
        return df.count()

    def overwrite(self, table: str, rows: Sequence[Dict[str, Any]]) -> int:
        df = self.spark.createDataFrame(rows)
        (df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(self._path(table)))
        return df.count()

    def merge(self, table: str, rows, pk_columns):
        from delta.tables import DeltaTable  # type: ignore

        df = self.spark.createDataFrame(rows)
        target = DeltaTable.forPath(self.spark, self._path(table))
        condition = " AND ".join([f"target.{k}=source.{k}" for k in pk_columns])
        (target.alias("target")
               .merge(df.alias("source"), condition)
               .whenMatchedUpdateAll()
               .whenNotMatchedInsertAll()
               .execute())
        return df.count()

    def read(self, table):
        return [r.asDict() for r in self.spark.read.format("delta").load(self._path(table)).collect()]

    def count(self, table):
        return self.spark.read.format("delta").load(self._path(table)).count()


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------
def get_writer(use_spark: bool = False, root: Optional[str] = None) -> DeltaWriter:
    if use_spark:
        try:
            from pyspark.sql import SparkSession  # type: ignore

            spark = SparkSession.builder.getOrCreate()
            return SparkDeltaWriter(spark, root or "/lakehouse/default/Tables")
        except Exception as exc:
            log.warning("Spark unavailable, falling back to LocalDeltaWriter: %s", exc)
    default_root = Path(os.environ.get("ONELAKE_LOCAL_ROOT", "data/onelake"))
    return LocalDeltaWriter(default_root)
