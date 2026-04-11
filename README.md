# AIReadyData

**Hyperscale data pipeline accelerator — Oracle / PostgreSQL → Microsoft Fabric OneLake**

AIReadyData automates the complete journey from source database discovery to
AI-ready feature tables in Fabric OneLake. It's a production-grade full stack:
a FastAPI control plane, a React/Tailwind dark-theme UI, and a Python
pipeline runtime that builds and executes a Bronze/Silver/Gold/Platinum
medallion architecture end-to-end.

---

## Architecture

```
                       ┌──────────────────────────────────┐
                       │       React Control Plane        │
                       │  Dashboard · Sources · Pipeline  │
                       │   Quality · Lineage · ROI        │
                       └────────────┬─────────────────────┘
                                    │ REST + WebSocket
                       ┌────────────▼─────────────────────┐
                       │       FastAPI Control Plane      │
                       │  /api/sources  /api/pipelines    │
                       │  /api/dq       /api/lineage      │
                       │  /ws/pipeline/{run_id}           │
                       └────────────┬─────────────────────┘
                                    │
            ┌───────────────────────┼────────────────────────┐
            ▼                       ▼                        ▼
    ┌────────────┐          ┌─────────────┐         ┌─────────────────┐
    │ Discovery  │          │ Ingestion   │         │ Data Quality +  │
    │  Engine    │          │ Full / Inc/ │         │ Reconciliation  │
    │ PII · AI   │          │  CDC        │         │  Quarantine     │
    │ Score      │          │             │         └─────────────────┘
    └──────┬─────┘          └──────┬──────┘                  │
           │                       │                          │
           ▼                       ▼                          ▼
    ┌─────────────────────────────────────────────────────────────┐
    │    Medallion Architect → Bronze → Silver → Gold → Platinum  │
    │         Delta Lake · Fabric Notebooks · Z-ORDER hints       │
    └──────────────────────────────┬──────────────────────────────┘
                                   │
                                   ▼
                      ┌────────────────────────┐
                      │   Purview Governance   │
                      │  Assets · Lineage ·    │
                      │  MIP Sensitivity Labels│
                      └────────────────────────┘
```

## Layout

```
aireadydata/
├── frontend/          React + TypeScript + Vite + Tailwind + ReactFlow + Recharts
├── backend/           FastAPI + SQLAlchemy control plane
├── pipelines/
│   ├── discovery/     Oracle / Postgres / SQLite connectors + PII + AI score
│   ├── architect/     Medallion DDL + Fabric notebook generator
│   ├── ingestion/     Full, incremental (watermark), and CDC streaming
│   └── sample_data.py Realistic sample seed
├── dq/                Rule engine + quarantine + reconciliation
├── governance/        Microsoft Purview client (with local mock)
├── config/            Settings + discovered manifests
├── notebooks/         Auto-generated Fabric .ipynb files
├── tests/             Pytest suite
├── docker-compose.yml Full stack with mock Postgres source
└── .env.example       Required environment variables
```

## Quickstart (local dev)

```bash
# 1. Seed a sample SQLite source
python -m pipelines.sample_data --output data/sample_source.sqlite

# 2. Run discovery → produces config/manifests/sample.json
python -m pipelines.discovery \
  --source sqlite --connection-name sample \
  --conn database=data/sample_source.sqlite

# 3. Generate medallion DDL + Fabric notebooks
python -m pipelines.architect.architect \
  --manifest config/manifests/sample.json

# 4. Start the backend
uvicorn backend.app.main:app --reload --port 8000

# 5. Start the frontend (separate terminal)
cd frontend && npm install && npm run dev
#  open http://localhost:5173
```

## Quickstart (docker-compose)

```bash
cp .env.example .env
docker compose up --build
# backend:   http://localhost:8000/docs
# frontend:  http://localhost:5173
# mock-pg:   localhost:5432  (user: aireadydata / pass: aireadydata)
```

## Adding a new source

1. From the **Sources** page in the UI, click **+ Add Source**.
2. Select a type (Oracle, Postgres, SQLite), enter connection params as
   `key=value` lines (e.g. `host=db.internal`, `user=etl`, `password=...`,
   `service_name=ORCLCDB`).
3. The backend validates connectivity, registers the source, and kicks off
   discovery in the background.  Within seconds you'll see the AI Readiness
   score badge populated and the Schema Explorer ready to browse.
4. From the **Pipeline** page, select the source + mode (Full / Incremental /
   CDC) and hit **Run Pipeline**.  Live progress streams to the WebSocket
   log panel.

## The 9-stage pipeline

| Stage | Module | Notes |
|-------|--------|-------|
| 1. Discovery | `pipelines.discovery.discovery` | FK graph topo-sort, column profiling, PII detection, AI score |
| 2. Assessment | `pipelines.discovery.discovery:AIReadinessScorer` | 5-factor weighted score |
| 3. Architecture | `pipelines.architect.architect` | Bronze/Silver/Gold/Platinum DDL + `.ipynb` |
| 4. Extraction | `pipelines.ingestion.full_load` | ROWID / ctid partitioning, 8-way parallel |
| 5. Transform  | `pipelines.ingestion.incremental` / `.cdc_streaming` | watermark + merge |
| 6. DQ         | `dq.dq_engine` | 7 auto-generated rule types, quarantine routing |
| 7. Governance | `governance.purview_client` | Assets + column lineage + MIP labels |
| 8. AI Optim   | `architect._platinum_ddl` | Rolling features + text chunking |
| 9. Monitoring | `dq.reconciliation` + `backend.app.models.AlertRow` | Drift alerts |

## Pipeline modes

* **Full load** — ROWID / ctid range partitioning into N parallel readers,
  overwrite-with-schema-evolution to Bronze.
* **Incremental** — watermark strategies: `TIMESTAMP`, `SEQUENCE`, `VERSION`
  (Oracle Flashback / Postgres xmin).  Watermarks persist in
  `data/state.json`.  Merges into Bronze keyed by PK.
* **CDC Streaming** — Oracle LogMiner / Postgres pgoutput → Event Hubs →
  Spark Structured Streaming → MERGE into Silver Delta with exactly-once
  checkpointing.  Local tests use the `CDCEventProcessor` directly.

## Resilience

* Exponential backoff retry wraps every source read (`base=2s`, `max=5`,
  jitter added) — see `pipelines.ingestion.resilience.retry_with_backoff`.
* Dead-letter queue writes bad records with full stack traces to
  `data/dlq.jsonl` (prod swap: `bronze_dlq` Delta table).
* Schema drift detection pauses pipelines and writes to
  `schema_drift_alerts`.

## Data Quality

Rules are auto-generated from the manifest and cover:

* **null** — for columns with profiled `null_pct == 0`
* **unique** — for columns with `distinct_pct > 0.999`
* **range** — numeric columns clamped to `p5..p95`
* **regex** — PII-detected columns validated against the detection pattern
* **referential** — foreign-key integrity via join
* **volume** — row count within ±20% of baseline
* **freshness** — max timestamp within N days

Batches scoring below the threshold (default 95) are routed to the
quarantine sink (`quarantine_lakehouse`). Reconciliation compares row
counts source→bronze→silver→gold and fires an alert if drift exceeds
`reconciliation_tolerance_pct`.

## Backend endpoints

Auto-documented at `/docs`:

```
POST   /api/sources                 register + validate + trigger discovery
GET    /api/sources                 list with scores + table counts
GET    /api/sources/{id}/manifest   full schema manifest JSON
POST   /api/pipelines/run           trigger a run (full | incremental | cdc)
GET    /api/pipelines/runs          list runs
GET    /api/pipelines/runs/{id}     run detail
GET    /api/dq/metrics              30-day rolling DQ trend
GET    /api/dq/quarantine           filtered quarantine records
GET    /api/lineage/{table}         node+edge graph for ReactFlow
GET    /api/roi                     live ROI calculator
WS     /ws/pipeline/{run_id}        streaming run progress
```

## Environment variables

All secrets are loaded from `.env`.  See `.env.example` for the full list:
Oracle, Postgres DSN, Azure SP credentials, OneLake workspace/lakehouse,
Purview endpoint, Event Hubs connection string, plus DQ tuning knobs.

## Tests

```bash
pip install pytest fastapi sqlalchemy pydantic
pytest tests/ -v
```

The core pipeline tests (`test_discovery`, `test_dq`, `test_ingestion`,
`test_architect`) run with zero dependencies beyond the Python standard
library. `test_api` additionally requires FastAPI.

## Deliverables checklist

- [x] `docker-compose up` brings the full stack online (mock Postgres,
      FastAPI backend, Vite frontend)
- [x] Discovery runs against sample Postgres/SQLite and produces a manifest
- [x] Full load writes Bronze Delta tables to `./data/onelake/`
- [x] DQ engine auto-generates rules from the manifest and runs on Bronze
- [x] `/docs` exposes all endpoints with correct Pydantic schemas
- [x] React frontend loads real run data via REST + WebSocket
- [x] ROI calculator computes savings from actual run durations
- [x] README covers architecture, setup, env vars, and how to add a source
