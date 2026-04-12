"""Vercel serverless entry point.

Vercel routes ``/api/*`` to this file. The ``app`` variable (FastAPI ASGI app)
is detected automatically by the Vercel Python runtime.

Adaptations for serverless:
  - SQLite state DB lives under ``/tmp`` (ephemeral but survives warm starts)
  - ``data/`` artefacts (manifests, onelake) also land in ``/tmp``
  - Sample data is seeded on first cold start so the UI always has something
    to show
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Patch paths so imports resolve from the repo root (Vercel unpacks here)
# ---------------------------------------------------------------------------
_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO))

# ---------------------------------------------------------------------------
# Point all runtime dirs at /tmp (the only writable path on Vercel)
# ---------------------------------------------------------------------------
_TMP = Path("/tmp/aireadydata")
_TMP.mkdir(parents=True, exist_ok=True)

os.environ.setdefault("STATE_DB_URL", f"sqlite:///{_TMP / 'state.db'}")
os.environ.setdefault("ONELAKE_LOCAL_ROOT", str(_TMP / "onelake"))
os.environ.setdefault("LOCAL_MODE", "true")
os.environ.setdefault("CORS_ORIGINS", "*")

# Also ensure the config/manifests dir points somewhere writable
_MANIFESTS = _TMP / "manifests"
_MANIFESTS.mkdir(parents=True, exist_ok=True)

# Monkey-patch the config module so MANIFESTS_DIR resolves to /tmp
import config.settings as _cfg
_cfg.MANIFESTS_DIR = _MANIFESTS
_cfg.ONELAKE_LOCAL = _TMP / "onelake"
_cfg.DATA_ROOT = _TMP

# Clear the lru_cache so get_settings() picks up the env overrides
_cfg.get_settings.cache_clear()

# ---------------------------------------------------------------------------
# Seed sample data on cold start (so the demo is never empty)
# ---------------------------------------------------------------------------
_SAMPLE_DB = _TMP / "sample_source.sqlite"
if not _SAMPLE_DB.exists():
    from pipelines.sample_data import seed_sqlite
    seed_sqlite(_SAMPLE_DB, n_customers=200, n_products=50, n_orders=500, n_transactions=1000)

_MANIFEST_FILE = _MANIFESTS / "sample.json"
if not _MANIFEST_FILE.exists():
    from pipelines.discovery.discovery import discover_source
    discover_source(
        source_type="sqlite",
        connection_name="sample",
        connection_kwargs={"database": str(_SAMPLE_DB)},
        output_dir=_MANIFESTS,
        sample_limit=500,
    )

# ---------------------------------------------------------------------------
# Now import the real FastAPI app — all config overrides are already in place
# ---------------------------------------------------------------------------
# Re-init the SQLAlchemy engine with the /tmp DB path
from backend.app import models as _models
_models.engine.dispose()
from sqlalchemy import create_engine
_models.engine = create_engine(
    os.environ["STATE_DB_URL"],
    connect_args={"check_same_thread": False},
)
_models.SessionLocal.configure(bind=_models.engine)
_models.Base.metadata.create_all(bind=_models.engine)

# Pre-register the sample source if db is fresh
from sqlalchemy.orm import Session as _Session
_db = _models.SessionLocal()
if not _db.query(_models.Source).first():
    from datetime import datetime
    _db.add(_models.Source(
        name="sample",
        source_type="sqlite",
        connection_kwargs={"database": str(_SAMPLE_DB)},
        created_at=datetime.utcnow(),
        last_discovery=datetime.utcnow(),
        ai_readiness_score=80.3,
        table_count=4,
        status="ready",
    ))
    _db.commit()
_db.close()

from backend.app.main import app  # noqa: E402 — this is the Vercel handler

# Vercel detects `app` as an ASGI application automatically.
