# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

AIReadyData is a data pipeline accelerator: it discovers source databases (Oracle/Postgres/SQLite), scores their AI readiness, generates a Bronze/Silver/Gold/Platinum medallion architecture, ingests data (full / incremental / CDC), runs data quality checks, and registers governance metadata. It ships as a FastAPI control plane + React UI + pure-Python pipeline runtime.

## Commands

```bash
# Tests — data/ must exist first (SQLAlchemy engine binds to data/state.db at import time)
mkdir -p data
pip install pytest fastapi sqlalchemy pydantic pydantic-settings httpx
pytest tests/ -v
pytest tests/test_dq.py -v                         # single file
pytest tests/test_dq.py::test_name -v              # single test

# Backend (from repo root — imports are rooted at the repo)
uvicorn backend.app.main:app --reload --port 8000  # docs at /docs

# Frontend
cd frontend && npm install && npm run dev          # http://localhost:5173
npm run build                                      # tsc -b && vite build
npm run lint                                       # eslint src --ext .ts,.tsx

# Full stack via Docker (includes mock Postgres source seeded from pipelines/sample_data.sql)
cp .env.example .env && docker compose up --build

# CLI pipeline steps (each is runnable standalone)
python -m pipelines.sample_data --output data/sample_source.sqlite
python -m pipelines.discovery --source sqlite --connection-name sample --conn database=data/sample_source.sqlite
python -m pipelines.architect.architect --manifest config/manifests/sample.json
```

Core pipeline tests (`test_discovery`, `test_dq`, `test_ingestion`, `test_architect`) need only the standard library; only `test_api` needs FastAPI/SQLAlchemy. There is no Python linter or formatter configured.

## Architecture

The flow is: **Discovery → manifest JSON → everything else**. `pipelines/discovery/` connects to a source, profiles columns, detects PII, computes an AI-readiness score, and writes a manifest to `config/manifests/{name}.json`. That manifest is the contract consumed by the architect (DDL + Fabric notebook generation), the DQ engine (auto-generated rules), and ingestion.

- **`backend/app/`** — FastAPI control plane. `main.py` wires all pipeline modules together and holds the `RunBroker`, an in-process asyncio queue that streams run progress to `/ws/pipeline/{run_id}`. `models.py` is SQLAlchemy state (sources, runs, DQ metrics, quarantine, alerts) in `data/state.db`; `schemas.py` is the Pydantic API layer. Pipeline runs execute in FastAPI background tasks, not a job queue.
- **`pipelines/discovery/`** — `connectors.py` defines the `Connector` ABC plus Oracle/Postgres/SQLite implementations (drivers are lazily imported so missing `oracledb`/`psycopg2` doesn't break local dev). `discovery.py` builds an FK graph (topo-sorted via networkx), profiles, and scores. `pii.py` is regex-based PII detection.
- **`pipelines/architect/`** — generates medallion DDL for all four layers plus Fabric `.ipynb` notebooks (`notebook_writer.py`) into `notebooks/`.
- **`pipelines/ingestion/`** — `full_load.py` (partitioned parallel read), `incremental.py` (watermarks persisted via `state.py`), `cdc_streaming.py`. `delta_writer.py` is the key abstraction: `SparkDeltaWriter` for real Fabric/Databricks vs `LocalDeltaWriter`, which simulates Delta tables as JSONL under `data/onelake/{layer}/{table}/` with append/overwrite/merge semantics. `resilience.py` provides `retry_with_backoff` and the dead-letter queue (`data/dlq.jsonl`).
- **`dq/`** — `dq_engine.py` generates 7 rule types (null, unique, range, regex, referential, volume, freshness) from the manifest and routes failing records to a quarantine sink; `reconciliation.py` compares row counts across layers.
- **`governance/`** — Purview Atlas client that falls back to a filesystem mock under `data/purview/` when `PURVIEW_ENDPOINT` is unset.
- **`frontend/src/`** — React 18 + TypeScript + Vite + Tailwind. React Query for data fetching (`api.ts` holds all API types mirroring `backend/app/schemas.py`), ReactFlow for the lineage graph, Recharts for charts, zustand for state. Vite dev server proxies `/api` and `/ws` to `localhost:8000`.

### Local-vs-cloud pattern

Everything degrades gracefully without Azure: `config/settings.py` (`get_settings()`, cached) defaults to `local_mode=True`, OneLake writes go to `data/onelake/`, Purview is mocked to disk, and `settings.py` even has a hand-rolled `BaseSettings` fallback if `pydantic-settings` isn't installed. Keep this property when adding features — nothing should hard-require cloud credentials or heavy drivers.

### Vercel deployment

`api/index.py` is the serverless entry point: it redirects all writable paths to `/tmp`, monkey-patches `config.settings` module globals, rebinds the SQLAlchemy engine, and seeds sample data on cold start before importing `backend.app.main.app`. If you change how paths/engines are initialized in `config/settings.py` or `backend/app/models.py`, update `api/index.py` to match. The root `requirements.txt` is deliberately lean (Vercel bundle limit) — heavy deps (DB drivers, etc.) belong in `backend/requirements.txt` only. `vercel.json` routes `/api/*`, `/docs`, and `/openapi.json` to the function and everything else to the static frontend build.

## Conventions

- All Python imports are rooted at the repo root (`from pipelines.ingestion...`, `from dq...`); run commands from the repo root. `tests/conftest.py` inserts the repo root into `sys.path`.
- Configuration flows exclusively through `config.settings.get_settings()` (env vars / `.env`, see `.env.example`). Don't read `os.environ` directly in pipeline code.
- Pipeline data structures are plain `dataclasses` (manifest, rules, results); Pydantic is used only at the API boundary in `backend/app/schemas.py`.
- Frontend API types in `frontend/src/api.ts` must be kept in sync with `backend/app/schemas.py` when endpoints change.
- Runtime artifacts (`data/`, `config/manifests/`, `notebooks/`) are generated — don't hand-edit them.
