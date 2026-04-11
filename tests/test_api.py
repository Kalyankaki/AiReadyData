"""FastAPI endpoint tests.

Skipped if FastAPI is not installed.
"""
from __future__ import annotations

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sqlalchemy")

from fastapi.testclient import TestClient

from backend.app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    # isolate the state db
    monkeypatch.setenv("STATE_DB_URL", f"sqlite:///{tmp_path/'s.db'}")
    monkeypatch.setenv("ONELAKE_LOCAL_ROOT", str(tmp_path / "onelake"))
    # Re-init DB for isolation
    from backend.app import models

    models.Base.metadata.drop_all(bind=models.engine)
    models.Base.metadata.create_all(bind=models.engine)
    return TestClient(app)


def test_health(client):
    r = client.get("/api/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_list_sources_empty(client):
    r = client.get("/api/sources")
    assert r.status_code == 200
    assert r.json() == []


def test_create_source_validates_connection(client, sample_sqlite):
    r = client.post("/api/sources", json={
        "name": "test_src",
        "source_type": "sqlite",
        "connection_kwargs": {"database": str(sample_sqlite)},
    })
    assert r.status_code == 200, r.text
    data = r.json()
    assert data["name"] == "test_src"


def test_roi_endpoint(client):
    r = client.get("/api/roi?scale_factor=5")
    assert r.status_code == 200
    body = r.json()
    assert "dollar_savings" in body
    assert "pct_reduction" in body


def test_lineage_endpoint(client):
    r = client.get("/api/lineage/orders")
    assert r.status_code == 200
    data = r.json()
    assert len(data["nodes"]) == 4
    assert len(data["edges"]) >= 3
