"""Incremental ingestion with watermark-based strategies."""
from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from ..discovery.connectors import BaseConnector
from .delta_writer import DeltaWriter, get_writer
from .full_load import LocalEnrich
from .resilience import retry_with_backoff
from .state import PipelineRun, PipelineState, WatermarkRecord

log = logging.getLogger(__name__)

SUPPORTED_STRATEGIES = {"TIMESTAMP", "SEQUENCE", "VERSION"}


def _format_watermark(value: Any) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _build_incremental_query(
    conn: BaseConnector,
    schema: str,
    table: str,
    watermark_column: str,
    last_watermark: Optional[str],
    strategy: str,
) -> str:
    qtable = conn.quote_table(schema, table)
    qcol = conn.quote(watermark_column)
    if last_watermark is None:
        return f"SELECT * FROM {qtable}"
    if strategy == "TIMESTAMP":
        return f"SELECT * FROM {qtable} WHERE {qcol} > '{last_watermark}'"
    if strategy == "SEQUENCE":
        return f"SELECT * FROM {qtable} WHERE {qcol} > {last_watermark}"
    if strategy == "VERSION":
        # Oracle FLASHBACK_QUERY / Postgres xmin — real impl switches per dialect
        return f"SELECT * FROM {qtable} WHERE {qcol} > '{last_watermark}'"
    raise ValueError(f"Unknown strategy: {strategy}")


def run_incremental(
    conn: BaseConnector,
    schema: str,
    table: str,
    target_table: str,
    watermark_column: str,
    strategy: str = "TIMESTAMP",
    writer: Optional[DeltaWriter] = None,
    state: Optional[PipelineState] = None,
    pk_columns: Optional[List[str]] = None,
    progress_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> PipelineRun:
    """Read new/changed rows since last watermark and MERGE into Bronze."""
    if strategy not in SUPPORTED_STRATEGIES:
        raise ValueError(f"Unsupported strategy {strategy}. Must be {SUPPORTED_STRATEGIES}")

    writer = writer or get_writer()
    run_id = uuid.uuid4().hex
    started = datetime.now(timezone.utc)
    run = PipelineRun(
        run_id=run_id,
        source=conn.name,
        table=f"{schema}.{table}",
        mode="incremental",
        status="running",
        started_at=started.isoformat(),
    )
    if state:
        state.append_run(run)

    t0 = time.monotonic()
    total_read = total_written = 0
    try:
        last_wm = None
        if state:
            existing = state.get_watermark(conn.name, table)
            if existing:
                last_wm = existing.last_watermark

        sql = _build_incremental_query(conn, schema, table, watermark_column, last_wm, strategy)
        log.info("Incremental: %s", sql)

        rows = retry_with_backoff(conn.fetch, sql)
        col_names = conn.column_names(sql)
        dict_rows = [{col_names[i]: row[i] for i in range(len(col_names))} for row in rows]
        total_read = len(dict_rows)

        enriched = [LocalEnrich(conn.name, table)(r) for r in dict_rows]
        if pk_columns:
            total_written = writer.merge(target_table, enriched, pk_columns)
        else:
            total_written = writer.append(target_table, enriched)

        # Update watermark
        if dict_rows:
            new_wm = max(r.get(watermark_column) for r in dict_rows if r.get(watermark_column) is not None)
            if state and new_wm is not None:
                state.set_watermark(WatermarkRecord(
                    source=conn.name,
                    table=table,
                    watermark_column=watermark_column,
                    last_watermark=_format_watermark(new_wm),
                    strategy=strategy,
                ))

        if progress_cb:
            progress_cb({
                "run_id": run_id,
                "stage": "write",
                "rows_read": total_read,
                "rows_written": total_written,
            })
        run.status = "success"
    except Exception as exc:
        run.status = "failed"
        run.error = f"{type(exc).__name__}: {exc}"
        log.exception("Incremental failed: %s", exc)
        raise
    finally:
        run.ended_at = datetime.now(timezone.utc).isoformat()
        run.duration_seconds = round(time.monotonic() - t0, 2)
        run.rows_read = total_read
        run.rows_written = total_written
        if state:
            run_dict = {k: v for k, v in run.__dict__.items() if k != "run_id"}
            state.update_run(run_id, **run_dict)
    return run
