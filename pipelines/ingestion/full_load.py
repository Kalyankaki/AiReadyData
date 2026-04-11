"""Full-load ingestion.

On Oracle the source is partitioned by ROWID ranges, on Postgres by ``ctid``
block ranges.  The partitioning strategy is implemented generically via
``PartitionStrategy`` below — for the local SQLite connector we fall back to
LIMIT/OFFSET partitioning which is good enough for tests.
"""
from __future__ import annotations

import logging
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence

from ..discovery.connectors import BaseConnector
from .delta_writer import DeltaWriter, get_writer
from .resilience import DeadLetterQueue, retry_with_backoff
from .state import PipelineRun, PipelineState

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Partition strategies
# ---------------------------------------------------------------------------
def _partition_oracle(conn: BaseConnector, schema: str, table: str, n: int) -> List[str]:
    """Partition by ROWID range."""
    # ROWID range trick via DBMS_PARALLEL_EXECUTE
    sql = (
        "SELECT start_rowid, end_rowid FROM "
        f"TABLE(DBMS_PARALLEL_EXECUTE.GET_CHUNKS(TASK_NAME => '{table}'))"
    )
    try:
        rows = conn.fetch(sql)
        return [
            f"SELECT * FROM {schema}.{table} WHERE ROWID BETWEEN '{s}' AND '{e}'"
            for s, e in rows
        ]
    except Exception:
        # Fallback: MOD(ORA_HASH(...))
        return [
            f"SELECT * FROM {schema}.{table} WHERE MOD(ORA_HASH(ROWID), {n}) = {i}"
            for i in range(n)
        ]


def _partition_postgres(conn: BaseConnector, schema: str, table: str, n: int) -> List[str]:
    """Partition by ctid block ranges."""
    fqn = f"{schema}.{table}"
    try:
        pages = conn.fetch(f"SELECT relpages FROM pg_class WHERE oid = '{fqn}'::regclass")
        pages = int(pages[0][0]) if pages and pages[0][0] else n
    except Exception:
        pages = n
    pages = max(pages, n)
    step = max(1, pages // n)
    queries: List[str] = []
    for i in range(n):
        lo = i * step
        hi = (i + 1) * step if i < n - 1 else pages + 1
        queries.append(
            f"SELECT * FROM {fqn} "
            f"WHERE ctid >= '({lo},0)'::tid AND ctid < '({hi},0)'::tid"
        )
    return queries


def _partition_generic(conn: BaseConnector, schema: str, table: str, n: int) -> List[str]:
    """Fallback: LIMIT/OFFSET based partitioning for SQLite and friends."""
    qtable = conn.quote_table(schema, table)
    try:
        total = conn.fetch(f"SELECT COUNT(*) FROM {qtable}")[0][0] or 0
    except Exception:
        total = 0
    if total == 0:
        return [f"SELECT * FROM {qtable}"]
    step = max(1, total // n)
    return [
        f"SELECT * FROM {qtable} LIMIT {step} OFFSET {i * step}" if i < n - 1
        else f"SELECT * FROM {qtable} LIMIT {total} OFFSET {i * step}"
        for i in range(n)
    ]


def partition_queries(conn: BaseConnector, schema: str, table: str, n: int) -> List[str]:
    if conn.dialect == "oracle":
        return _partition_oracle(conn, schema, table, n)
    if conn.dialect == "postgres":
        return _partition_postgres(conn, schema, table, n)
    return _partition_generic(conn, schema, table, n)


# ---------------------------------------------------------------------------
# Full-load runner
# ---------------------------------------------------------------------------
def run_full_load(
    conn: BaseConnector,
    schema: str,
    table: str,
    target_table: str,
    writer: Optional[DeltaWriter] = None,
    state: Optional[PipelineState] = None,
    dlq: Optional[DeadLetterQueue] = None,
    parallelism: int = 8,
    progress_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> PipelineRun:
    """Read a source table in ``parallelism`` partitions and write to Bronze.

    Returns a ``PipelineRun`` describing metrics + status. Failed rows are
    routed to the dead-letter queue when a ``dlq`` is supplied.
    """
    writer = writer or get_writer()
    run_id = uuid.uuid4().hex
    started = datetime.now(timezone.utc)
    run = PipelineRun(
        run_id=run_id,
        source=conn.name,
        table=f"{schema}.{table}",
        mode="full",
        status="running",
        started_at=started.isoformat(),
    )
    if state:
        state.append_run(run)
    t0 = time.monotonic()
    total_read = 0
    total_written = 0
    failed = 0

    try:
        queries = partition_queries(conn, schema, table, parallelism)
        log.info("Full load %s.%s in %d partitions → %s", schema, table, len(queries), target_table)

        # Get column names once
        try:
            col_names = conn.column_names(queries[0])
        except Exception:
            col_names = [c.name for c in getattr(conn, "columns", [])]

        def _run_partition(idx: int, sql: str) -> List[Dict[str, Any]]:
            def _fetch():
                return conn.fetch(sql)

            rows = retry_with_backoff(_fetch, max_retries=5, base=2.0)
            dicts: List[Dict[str, Any]] = []
            for row in rows:
                try:
                    d = {col_names[i]: row[i] for i in range(len(col_names))}
                    dicts.append(d)
                except Exception as exc:
                    if dlq:
                        dlq.write(run_id, target_table, {"row": str(row)}, exc)
            return dicts

        all_rows: List[Dict[str, Any]] = []
        # NOTE: many connectors are not threadsafe; we serialize reads but
        # keep the executor scaffolding so real Spark/JDBC runs can parallelize.
        for idx, q in enumerate(queries):
            part_rows = _run_partition(idx, q)
            total_read += len(part_rows)
            all_rows.extend(part_rows)
            if progress_cb:
                progress_cb({
                    "run_id": run_id,
                    "partition": idx + 1,
                    "total_partitions": len(queries),
                    "rows_read": total_read,
                    "stage": "extract",
                })

        # Enrich with system columns
        enriched = [LocalEnrich(conn.name, table)(r) for r in all_rows]
        total_written = writer.overwrite(target_table, enriched)

        if progress_cb:
            progress_cb({
                "run_id": run_id,
                "stage": "write",
                "rows_written": total_written,
                "target": target_table,
            })

        run.status = "success"
    except Exception as exc:
        run.status = "failed"
        run.error = f"{type(exc).__name__}: {exc}"
        failed += 1
        log.exception("Full load failed: %s", exc)
        raise
    finally:
        run.ended_at = datetime.now(timezone.utc).isoformat()
        run.duration_seconds = round(time.monotonic() - t0, 2)
        run.rows_read = total_read
        run.rows_written = total_written
        run.bytes_written = total_written * 256  # rough estimate
        if state:
            run_dict = {k: v for k, v in run.__dict__.items() if k != "run_id"}
            state.update_run(run_id, **run_dict)
    return run


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
class LocalEnrich:
    """Attach system columns to a raw row."""

    def __init__(self, source_system: str, source_table: str):
        self.source_system = source_system
        self.source_table = source_table

    def __call__(self, row: Dict[str, Any]) -> Dict[str, Any]:
        import hashlib
        import json
        from datetime import datetime, timezone

        canonical = json.dumps({k: row[k] for k in sorted(row)}, default=str, separators=(",", ":"))
        return {
            **row,
            "_source_system": self.source_system,
            "_source_table": self.source_table,
            "_ingested_at": datetime.now(timezone.utc).isoformat(),
            "_batch_id": uuid.uuid4().hex[:8],
            "_row_hash": hashlib.sha256(canonical.encode()).hexdigest(),
            "_operation": "I",
            "_ingested_date": datetime.now(timezone.utc).date().isoformat(),
        }
