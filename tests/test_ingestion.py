"""End-to-end ingestion tests."""
from __future__ import annotations

from pathlib import Path

from pipelines.discovery.connectors import get_connector
from pipelines.ingestion.cdc_streaming import CDCEvent, CDCEventProcessor
from pipelines.ingestion.delta_writer import LocalDeltaWriter
from pipelines.ingestion.full_load import run_full_load
from pipelines.ingestion.incremental import run_incremental
from pipelines.ingestion.resilience import DeadLetterQueue, retry_with_backoff
from pipelines.ingestion.state import PipelineState


def test_full_load_writes_bronze(sample_sqlite, tmp_path):
    conn = get_connector("sqlite", "t", database=str(sample_sqlite))
    conn.connect()
    writer = LocalDeltaWriter(tmp_path / "onelake")
    state = PipelineState(tmp_path / "state.json")
    dlq = DeadLetterQueue(tmp_path / "dlq.jsonl")

    run = run_full_load(conn, "main", "customers", "bronze_t_customers",
                        writer=writer, state=state, dlq=dlq, parallelism=2)
    conn.close()

    assert run.status == "success"
    assert run.rows_read == 50
    assert run.rows_written == 50
    assert writer.count("bronze_t_customers") == 50


def test_incremental_uses_watermark(sample_sqlite, tmp_path):
    conn = get_connector("sqlite", "t", database=str(sample_sqlite))
    conn.connect()
    writer = LocalDeltaWriter(tmp_path / "onelake")
    state = PipelineState(tmp_path / "state.json")

    r1 = run_incremental(conn, "main", "orders", "bronze_t_orders", "updated_at",
                         writer=writer, state=state, pk_columns=["id"])
    r2 = run_incremental(conn, "main", "orders", "bronze_t_orders", "updated_at",
                         writer=writer, state=state, pk_columns=["id"])
    conn.close()
    assert r1.rows_read == 100
    assert r2.rows_read == 0  # nothing new


def test_cdc_merge_applies_operations(tmp_path):
    writer = LocalDeltaWriter(tmp_path / "onelake")
    # Seed
    writer.append("silver_main_customers", [
        {"id": 1, "name": "Alice", "_operation": "I"},
        {"id": 2, "name": "Bob", "_operation": "I"},
    ])
    proc = CDCEventProcessor(writer=writer,
                             checkpoint_path=tmp_path / "cp.json",
                             pk_map={"customers": ["id"]})
    events = [
        CDCEvent(op="U", schema="main", table="customers", after={"id": 1, "name": "Alice V2"}, lsn="10"),
        CDCEvent(op="I", schema="main", table="customers", after={"id": 3, "name": "Carol"}, lsn="11"),
        CDCEvent(op="D", schema="main", table="customers", before={"id": 2}, lsn="12"),
    ]
    proc.process(events)
    rows = {r["id"]: r["name"] for r in writer.read("silver_main_customers")}
    assert rows[1] == "Alice V2"
    assert 2 not in rows
    assert rows[3] == "Carol"
    assert proc.last_lsn("silver_main_customers") == "12"


def test_retry_with_backoff_gives_up():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        raise RuntimeError("nope")

    import pytest

    with pytest.raises(RuntimeError):
        retry_with_backoff(flaky, max_retries=2, base=0.001)
    assert calls["n"] == 3
