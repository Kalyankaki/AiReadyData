"""FastAPI control plane for AIReadyData.

Run locally:
    uvicorn backend.app.main:app --reload --port 8000
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import (BackgroundTasks, Depends, FastAPI, HTTPException,
                     WebSocket, WebSocketDisconnect)
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session

import config.settings as _cfg
from config import ensure_runtime_dirs, get_settings
from dq.dq_engine import (DQEngine, MetricsSink, QuarantineSink,
                          generate_rules_from_manifest)
from dq.reconciliation import reconcile_layers
from governance.purview_client import PurviewClient
from pipelines.architect.architect import generate_medallion
from pipelines.discovery.connectors import get_connector
from pipelines.discovery.discovery import discover_source
from pipelines.ingestion.delta_writer import LocalDeltaWriter
from pipelines.ingestion.full_load import run_full_load
from pipelines.ingestion.incremental import run_incremental
from pipelines.ingestion.resilience import DeadLetterQueue
from pipelines.ingestion.state import PipelineState

from .models import (AlertRow, DQMetricRow, PipelineRunRow, QuarantineRow,
                     Source, get_db, init_db)
from .schemas import (DQMetricSummary, LineageEdgeRead, LineageGraph,
                      LineageNode, QuarantineRead, ROIRequest, ROIResponse,
                      RunRead, RunRequest, SourceCreate, SourceRead)

log = logging.getLogger(__name__)
settings = get_settings()

app = FastAPI(
    title="AIReadyData",
    description="Hyperscale data pipeline accelerator — Oracle/Postgres → Fabric OneLake",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins.split(",") if settings.cors_origins else ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Run progress broker (WebSocket)
# ---------------------------------------------------------------------------
class RunBroker:
    def __init__(self) -> None:
        self.queues: Dict[str, asyncio.Queue] = {}

    def queue_for(self, run_id: str) -> asyncio.Queue:
        q = self.queues.get(run_id)
        if q is None:
            q = asyncio.Queue()
            self.queues[run_id] = q
        return q

    def publish(self, run_id: str, event: Dict[str, Any]) -> None:
        q = self.queues.get(run_id)
        if q is not None:
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:  # pragma: no cover
                pass


broker = RunBroker()


@app.on_event("startup")
def _startup() -> None:
    logging.basicConfig(level=logging.INFO)
    try:
        ensure_runtime_dirs()
    except OSError:
        pass  # Vercel serverless: dirs outside /tmp are read-only
    try:
        init_db()
    except Exception as exc:
        # In Vercel serverless the DB may already be initialised by api/index.py
        log.warning("init_db skipped (already done?): %s", exc)
    log.info("AIReadyData backend ready.")


# ---------------------------------------------------------------------------
# Health + docs
# ---------------------------------------------------------------------------
@app.get("/api/health", tags=["meta"])
def health() -> Dict[str, Any]:
    return {"status": "ok", "version": app.version, "time": datetime.utcnow().isoformat()}


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------
@app.post("/api/sources", response_model=SourceRead, tags=["sources"])
def create_source(
    req: SourceCreate,
    bg: BackgroundTasks,
    db: Session = Depends(get_db),
) -> SourceRead:
    existing = db.query(Source).filter(Source.name == req.name).first()
    if existing:
        raise HTTPException(409, f"Source '{req.name}' already exists")

    # Validate connectivity
    try:
        conn = get_connector(req.source_type, req.name, **req.connection_kwargs)
        conn.connect()
        conn.list_schemas()
        conn.close()
    except Exception as exc:
        raise HTTPException(400, f"Cannot connect: {exc}")

    src = Source(
        name=req.name,
        source_type=req.source_type,
        connection_kwargs=req.connection_kwargs,
        created_at=datetime.utcnow(),
        status="registered",
    )
    db.add(src)
    db.commit()
    db.refresh(src)

    bg.add_task(_background_discover, src.id)
    return SourceRead(
        id=src.id,
        name=src.name,
        source_type=src.source_type,
        created_at=src.created_at,
        status="discovering",
    )


def _background_discover(source_id: int) -> None:
    from .models import SessionLocal
    db = SessionLocal()
    try:
        src = db.get(Source, source_id)
        if not src:
            return
        manifest = discover_source(
            source_type=src.source_type,
            connection_name=src.name,
            connection_kwargs=src.connection_kwargs or {},
        )
        scores = [t.ai_readiness_score for t in manifest.tables] or [0.0]
        src.ai_readiness_score = round(sum(scores) / len(scores), 2)
        src.table_count = len(manifest.tables)
        src.last_discovery = datetime.utcnow()
        src.status = "ready"
        db.commit()
    except Exception as exc:
        log.exception("Background discovery failed: %s", exc)
        src = db.get(Source, source_id)
        if src:
            src.status = "error"
            db.commit()
    finally:
        db.close()


@app.get("/api/sources", response_model=List[SourceRead], tags=["sources"])
def list_sources(db: Session = Depends(get_db)) -> List[SourceRead]:
    return [
        SourceRead(
            id=s.id,
            name=s.name,
            source_type=s.source_type,
            created_at=s.created_at,
            last_discovery=s.last_discovery,
            ai_readiness_score=s.ai_readiness_score,
            table_count=s.table_count,
            status=s.status,
        )
        for s in db.query(Source).order_by(Source.created_at.desc()).all()
    ]


@app.get("/api/sources/{source_id}/manifest", tags=["sources"])
def get_manifest(source_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    src = db.get(Source, source_id)
    if not src:
        raise HTTPException(404, "Source not found")
    path = _cfg.MANIFESTS_DIR / f"{src.name}.json"
    if not path.exists():
        raise HTTPException(404, "Manifest not yet produced — discovery still running")
    return json.loads(path.read_text())


# ---------------------------------------------------------------------------
# Pipeline runs
# ---------------------------------------------------------------------------
@app.post("/api/pipelines/run", response_model=List[RunRead], tags=["pipelines"])
def trigger_run(
    req: RunRequest,
    bg: BackgroundTasks,
    db: Session = Depends(get_db),
) -> List[RunRead]:
    src = db.get(Source, req.source_id)
    if not src:
        raise HTTPException(404, "Source not found")

    manifest_path = _cfg.MANIFESTS_DIR / f"{src.name}.json"
    if not manifest_path.exists():
        raise HTTPException(400, "Manifest missing — run discovery first")
    manifest = json.loads(manifest_path.read_text())
    tables = req.tables or [t["name"] for t in manifest["tables"]]

    results: List[RunRead] = []
    for tbl in tables:
        run_id = uuid.uuid4().hex
        row = PipelineRunRow(
            run_id=run_id,
            source_id=src.id,
            source_name=src.name,
            table=tbl,
            mode=req.mode,
            status="queued",
            started_at=datetime.utcnow(),
        )
        db.add(row)
        db.commit()
        bg.add_task(
            _background_run_pipeline,
            run_id=run_id,
            source_id=src.id,
            table=tbl,
            mode=req.mode,
        )
        results.append(RunRead(
            run_id=run_id,
            source_name=src.name,
            table=tbl,
            mode=req.mode,
            status="queued",
            started_at=row.started_at,
        ))
    return results


def _background_run_pipeline(run_id: str, source_id: int, table: str, mode: str) -> None:
    from .models import SessionLocal

    db = SessionLocal()
    try:
        src = db.get(Source, source_id)
        if not src:
            return

        manifest_path = _cfg.MANIFESTS_DIR / f"{src.name}.json"
        manifest = json.loads(manifest_path.read_text())
        table_profile = next((t for t in manifest["tables"] if t["name"] == table), None)

        conn = get_connector(src.source_type, src.name, **(src.connection_kwargs or {}))
        conn.connect()

        writer = LocalDeltaWriter(Path(settings.onelake_local_root) / "bronze")
        state = PipelineState(Path("data/state.json"))
        dlq = DeadLetterQueue(Path("data/dlq.jsonl"))

        row = db.query(PipelineRunRow).filter(PipelineRunRow.run_id == run_id).first()
        row.status = "running"
        db.commit()

        def progress(event: Dict[str, Any]) -> None:
            broker.publish(run_id, event)

        target = f"bronze_{src.name}_{table}"
        schema = table_profile.get("schema") if table_profile else "main"
        if mode == "incremental":
            pr = run_incremental(
                conn, schema, table, target,
                watermark_column="updated_at",
                writer=writer, state=state,
                pk_columns=table_profile.get("primary_key") if table_profile else None,
                progress_cb=progress,
            )
        else:
            pr = run_full_load(
                conn, schema, table, target,
                writer=writer, state=state, dlq=dlq,
                progress_cb=progress,
            )
        conn.close()

        # DQ pass on the freshly written records
        records = writer.read(target)
        rules = generate_rules_from_manifest({"tables": [table_profile]} if table_profile else manifest)
        dq = DQEngine(
            rules,
            quarantine_sink=_sql_quarantine_sink(db),
            metrics_sink=_sql_metric_sink(db),
            pass_threshold=settings.dq_pass_threshold,
        )
        result = dq.run(table, records, batch_id=run_id)

        # Reconciliation
        src_count = pr.rows_read
        recon = reconcile_layers(
            batch_id=run_id,
            table=table,
            source_count=src_count,
            bronze_count=writer.count(target),
            silver_count=writer.count(target),
            gold_count=writer.count(target),
            tolerance_pct=settings.reconciliation_tolerance_pct,
        )
        if recon.alert:
            db.add(AlertRow(
                level="error", component="reconciliation", table=table,
                message=f"Reconciliation drift {recon.discrepancy_pct:.4f}% exceeds tolerance",
                context={"recon": recon.__dict__},
            ))

        row.status = pr.status
        row.ended_at = datetime.utcnow()
        row.rows_read = pr.rows_read
        row.rows_written = pr.rows_written
        row.bytes_written = pr.bytes_written
        row.duration_seconds = pr.duration_seconds
        row.dq_score = result.score
        row.error = pr.error
        db.commit()

        broker.publish(run_id, {"stage": "done", "dq_score": result.score, "run_id": run_id})
    except Exception as exc:
        log.exception("pipeline run failed")
        row = db.query(PipelineRunRow).filter(PipelineRunRow.run_id == run_id).first()
        if row:
            row.status = "failed"
            row.error = str(exc)
            row.ended_at = datetime.utcnow()
            db.commit()
        broker.publish(run_id, {"stage": "error", "error": str(exc), "run_id": run_id})
    finally:
        db.close()


def _sql_quarantine_sink(db: Session):
    def sink(table: str, record: Dict[str, Any], rules: List[str]) -> None:
        db.add(QuarantineRow(
            source_table=table,
            record_json=json.dumps(record, default=str),
            failed_rules=rules,
            failure_timestamp=datetime.utcnow(),
        ))
        db.commit()
    return sink


def _sql_metric_sink(db: Session):
    def sink(result) -> None:
        db.add(DQMetricRow(
            batch_id=result.batch_id,
            table=result.table,
            timestamp=datetime.utcnow(),
            score=result.score,
            passed=result.passed,
            failed=result.failed,
            quarantined=result.quarantined,
            breakdown=result.rule_breakdown,
        ))
        db.commit()
    return sink


@app.get("/api/pipelines/runs", response_model=List[RunRead], tags=["pipelines"])
def list_runs(limit: int = 100, db: Session = Depends(get_db)) -> List[RunRead]:
    rows = (db.query(PipelineRunRow)
              .order_by(PipelineRunRow.started_at.desc())
              .limit(limit).all())
    return [RunRead(
        run_id=r.run_id,
        source_name=r.source_name,
        table=r.table,
        mode=r.mode,
        status=r.status,
        started_at=r.started_at,
        ended_at=r.ended_at,
        rows_read=r.rows_read or 0,
        rows_written=r.rows_written or 0,
        duration_seconds=r.duration_seconds or 0.0,
        dq_score=r.dq_score,
        error=r.error,
    ) for r in rows]


@app.get("/api/pipelines/runs/{run_id}", response_model=RunRead, tags=["pipelines"])
def get_run(run_id: str, db: Session = Depends(get_db)) -> RunRead:
    r = db.query(PipelineRunRow).filter(PipelineRunRow.run_id == run_id).first()
    if not r:
        raise HTTPException(404, "Run not found")
    return RunRead(
        run_id=r.run_id,
        source_name=r.source_name,
        table=r.table,
        mode=r.mode,
        status=r.status,
        started_at=r.started_at,
        ended_at=r.ended_at,
        rows_read=r.rows_read or 0,
        rows_written=r.rows_written or 0,
        duration_seconds=r.duration_seconds or 0.0,
        dq_score=r.dq_score,
        error=r.error,
    )


# ---------------------------------------------------------------------------
# Data quality endpoints
# ---------------------------------------------------------------------------
@app.get("/api/dq/metrics", response_model=List[DQMetricSummary], tags=["dq"])
def dq_metrics(days: int = 30, db: Session = Depends(get_db)) -> List[DQMetricSummary]:
    cutoff = datetime.utcnow() - timedelta(days=days)
    rows = db.query(DQMetricRow).filter(DQMetricRow.timestamp >= cutoff).all()
    grouped: Dict[str, List[DQMetricRow]] = {}
    for r in rows:
        grouped.setdefault(r.table, []).append(r)
    out: List[DQMetricSummary] = []
    for tbl, items in grouped.items():
        items.sort(key=lambda x: x.timestamp)
        scores = [i.score for i in items]
        out.append(DQMetricSummary(
            table=tbl,
            avg_score=round(sum(scores) / len(scores), 2),
            latest_score=scores[-1],
            runs=len(items),
            trend=[{"ts": i.timestamp.isoformat(), "score": i.score} for i in items],
        ))
    return out


@app.get("/api/dq/quarantine", response_model=List[QuarantineRead], tags=["dq"])
def dq_quarantine(
    table: Optional[str] = None,
    since: Optional[datetime] = None,
    limit: int = 200,
    db: Session = Depends(get_db),
) -> List[QuarantineRead]:
    q = db.query(QuarantineRow)
    if table:
        q = q.filter(QuarantineRow.source_table == table)
    if since:
        q = q.filter(QuarantineRow.failure_timestamp >= since)
    rows = q.order_by(QuarantineRow.failure_timestamp.desc()).limit(limit).all()
    return [QuarantineRead(
        id=r.id,
        source_table=r.source_table,
        record_json=r.record_json,
        failed_rules=r.failed_rules or [],
        failure_timestamp=r.failure_timestamp,
    ) for r in rows]


# ---------------------------------------------------------------------------
# Lineage
# ---------------------------------------------------------------------------
@app.get("/api/lineage/{table}", response_model=LineageGraph, tags=["governance"])
def lineage(table: str) -> LineageGraph:
    """Return a simple bronze→silver→gold→platinum lineage for a table."""
    layers = ["bronze", "silver", "gold", "platinum"]
    nodes = [LineageNode(id=f"{l}_{table}", label=f"{l}.{table}", layer=l) for l in layers]
    edges = [
        LineageEdgeRead(
            source=f"{layers[i]}_{table}",
            target=f"{layers[i + 1]}_{table}",
            transform=f"{layers[i]}_to_{layers[i + 1]}",
        )
        for i in range(len(layers) - 1)
    ]
    # Also add column-level edges if a manifest is available
    for m in _cfg.MANIFESTS_DIR.glob("*.json"):
        try:
            data = json.loads(m.read_text())
            for t in data.get("tables", []):
                if t["name"] != table:
                    continue
                for c in t["columns"]:
                    edges.append(LineageEdgeRead(
                        source=f"col.source.{table}.{c['name']}",
                        target=f"col.silver.{table}.{c['name']}",
                        transform="type_cast+cleanse",
                        column_mapping=[{"from": c["name"], "to": c["name"]}],
                    ))
        except Exception:
            continue
    return LineageGraph(nodes=nodes, edges=edges)


# ---------------------------------------------------------------------------
# ROI
# ---------------------------------------------------------------------------
@app.get("/api/roi", response_model=ROIResponse, tags=["roi"])
def roi(
    scale_factor: float = 1.0,
    manual_hours_per_table: float = 40.0,
    hourly_rate_usd: float = 120.0,
    db: Session = Depends(get_db),
) -> ROIResponse:
    runs = db.query(PipelineRunRow).filter(PipelineRunRow.status == "success").all()
    tables_processed = len({r.table for r in runs})
    actual_seconds = sum(r.duration_seconds or 0.0 for r in runs)
    actual_hours = (actual_seconds / 3600.0) * scale_factor
    baseline_hours = tables_processed * manual_hours_per_table * scale_factor
    hours_saved = max(0.0, baseline_hours - actual_hours)
    dollars = hours_saved * hourly_rate_usd
    pct = (hours_saved / baseline_hours * 100.0) if baseline_hours else 0.0
    return ROIResponse(
        manual_hours_baseline=round(baseline_hours, 2),
        automated_hours_actual=round(actual_hours, 4),
        hours_saved=round(hours_saved, 2),
        dollar_savings=round(dollars, 2),
        pct_reduction=round(pct, 2),
        tables_processed=tables_processed,
    )


# ---------------------------------------------------------------------------
# WebSocket — live pipeline run progress
# ---------------------------------------------------------------------------
@app.websocket("/ws/pipeline/{run_id}")
async def ws_pipeline(websocket: WebSocket, run_id: str) -> None:
    await websocket.accept()
    q = broker.queue_for(run_id)
    try:
        while True:
            try:
                event = await asyncio.wait_for(q.get(), timeout=30.0)
            except asyncio.TimeoutError:
                await websocket.send_json({"type": "heartbeat", "ts": datetime.utcnow().isoformat()})
                continue
            await websocket.send_json({"type": "progress", **event})
            if event.get("stage") in ("done", "error"):
                break
    except WebSocketDisconnect:
        pass
