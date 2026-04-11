"""Cross-layer row count reconciliation (source → bronze → silver → gold)."""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional

log = logging.getLogger(__name__)


@dataclass
class ReconciliationReport:
    batch_id: str
    table: str
    source_count: int
    bronze_count: int
    silver_count: int
    gold_count: int
    timestamp: str
    discrepancy_pct: float = 0.0
    alert: bool = False
    details: Dict[str, Any] = field(default_factory=dict)


def reconcile_layers(
    batch_id: str,
    table: str,
    source_count: int,
    bronze_count: int,
    silver_count: int,
    gold_count: int,
    tolerance_pct: float = 0.01,
    alert_sink: Optional[Callable[[ReconciliationReport], None]] = None,
) -> ReconciliationReport:
    """Compare counts across layers and emit an alert if drift > tolerance.

    ``discrepancy_pct`` is computed as ``max(|deltas|)/source_count`` so a
    single missing row in 1M is ~0.0001%.
    """
    if source_count == 0:
        disc = 0.0 if all(c == 0 for c in (bronze_count, silver_count, gold_count)) else 1.0
    else:
        deltas = [abs(source_count - c) for c in (bronze_count, silver_count, gold_count) if c is not None]
        disc = (max(deltas) / source_count) * 100.0 if deltas else 0.0

    report = ReconciliationReport(
        batch_id=batch_id,
        table=table,
        source_count=source_count,
        bronze_count=bronze_count,
        silver_count=silver_count,
        gold_count=gold_count,
        timestamp=datetime.now(timezone.utc).isoformat(),
        discrepancy_pct=round(disc, 4),
        alert=(disc > tolerance_pct),
    )
    if report.alert:
        log.error(
            "RECON ALERT %s: src=%d br=%d ag=%d go=%d discrepancy=%.4f%%",
            table, source_count, bronze_count, silver_count, gold_count, disc,
        )
        if alert_sink:
            alert_sink(report)
    return report
