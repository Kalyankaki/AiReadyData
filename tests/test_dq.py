"""Tests for the DQ framework."""
from __future__ import annotations

from dq.dq_engine import (DQEngine, DQRule, MetricsSink, QuarantineSink,
                          generate_rules_from_manifest)
from dq.reconciliation import reconcile_layers


def _sample_manifest():
    return {
        "tables": [{
            "name": "customers",
            "row_count": 100,
            "primary_key": ["id"],
            "foreign_keys": [],
            "unique_keys": [],
            "columns": [
                {"name": "id", "data_type": "INTEGER", "null_pct": 0.0,
                 "distinct_pct": 1.0, "percentiles": {}},
                {"name": "email", "data_type": "TEXT", "null_pct": 0.0,
                 "distinct_pct": 1.0, "pii": {"category": "EMAIL"}},
                {"name": "age", "data_type": "INTEGER", "null_pct": 0.0,
                 "distinct_pct": 0.5,
                 "percentiles": {"p5": 18, "p25": 25, "p50": 35, "p75": 55, "p95": 80, "p99": 95}},
            ],
        }]
    }


def test_rules_generated_from_manifest():
    rules = generate_rules_from_manifest(_sample_manifest())
    types = {r.rule_type for r in rules}
    assert {"null", "unique", "range", "regex", "volume"} <= types


def test_quarantine_routing(tmp_path):
    rules = generate_rules_from_manifest(_sample_manifest())
    q = QuarantineSink(tmp_path / "q.jsonl")
    m = MetricsSink(tmp_path / "metrics.jsonl")
    engine = DQEngine(rules, quarantine_sink=q, metrics_sink=m, pass_threshold=95.0)

    records = [
        {"id": 1, "email": "good@x.com", "age": 30},
        {"id": 2, "email": "not-an-email", "age": 200},  # fails regex + range
        {"id": None, "email": "ok@x.com", "age": 25},    # fails null
        {"id": 1, "email": "dup@x.com", "age": 25},      # fails unique on id
    ]
    result = engine.run("customers", records)
    assert result.quarantined >= 2
    rec_file = tmp_path / "q.jsonl"
    assert rec_file.exists() and rec_file.read_text().strip()


def test_reconciliation_alerts_on_drift():
    r = reconcile_layers("b1", "t1", 1000, 1000, 990, 1000, tolerance_pct=0.01)
    assert r.alert is True
    assert r.discrepancy_pct > 0.01


def test_reconciliation_passes_when_matching():
    r = reconcile_layers("b2", "t2", 1000, 1000, 1000, 1000, tolerance_pct=0.01)
    assert r.alert is False
    assert r.discrepancy_pct == 0.0
