"""Tests for the discovery engine."""
from __future__ import annotations

from pipelines.discovery.discovery import discover_source
from pipelines.discovery.pii import detect_pii


def test_discover_produces_manifest(sample_sqlite, tmp_path):
    manifest = discover_source(
        source_type="sqlite",
        connection_name="test_src",
        connection_kwargs={"database": str(sample_sqlite)},
        output_dir=tmp_path,
        sample_limit=200,
    )
    assert len(manifest.tables) == 4
    names = {t.name for t in manifest.tables}
    assert {"customers", "products", "orders", "transactions"} <= names

    # Dep order: customers/products before orders before transactions
    order = manifest.dependency_order
    cust_idx = order.index("main.customers")
    prod_idx = order.index("main.products")
    ord_idx = order.index("main.orders")
    tx_idx = order.index("main.transactions")
    assert cust_idx < ord_idx < tx_idx
    assert prod_idx < ord_idx

    # AI readiness should be computed
    for t in manifest.tables:
        assert 0.0 <= t.ai_readiness_score <= 100.0
        assert set(t.ai_readiness_breakdown) == {
            "completeness", "uniqueness", "freshness", "cardinality", "referential",
        }


def test_pii_detection_catches_ssn_email_phone(sample_sqlite, tmp_path):
    manifest = discover_source(
        source_type="sqlite",
        connection_name="test_pii",
        connection_kwargs={"database": str(sample_sqlite)},
        output_dir=tmp_path,
    )
    customers = next(t for t in manifest.tables if t.name == "customers")
    pii_cols = {c.name: c.pii["category"] for c in customers.columns if c.pii}
    assert pii_cols.get("email") == "EMAIL"
    assert pii_cols.get("ssn") == "SSN"
    assert "phone" in pii_cols  # category may be PHONE
    # Address detected via name heuristic
    assert pii_cols.get("address") in {"ADDRESS"}


def test_detect_pii_regex_only():
    hit = detect_pii("random_col", ["jane.doe@example.com"] * 10)
    assert hit is not None and hit.category == "EMAIL"

    hit = detect_pii("anything", ["123-45-6789"] * 10)
    assert hit is not None and hit.category == "SSN"


def test_detect_pii_none_when_clean():
    assert detect_pii("rating", [1, 2, 3, 4, 5]) is None
