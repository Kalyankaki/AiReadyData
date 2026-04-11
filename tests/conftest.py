"""Shared pytest fixtures."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))


@pytest.fixture(scope="session")
def sample_sqlite(tmp_path_factory):
    """Seed a small SQLite source and return its path."""
    from pipelines.sample_data import seed_sqlite

    path = tmp_path_factory.mktemp("src") / "sample.sqlite"
    seed_sqlite(path, n_customers=50, n_products=20, n_orders=100, n_transactions=300)
    return path


@pytest.fixture
def tmp_onelake(tmp_path):
    root = tmp_path / "onelake"
    root.mkdir()
    return root
