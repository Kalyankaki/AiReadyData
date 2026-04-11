"""CDC streaming support.

In production AIReadyData connects to Oracle LogMiner or Postgres pgoutput
logical replication and forwards the CDC events to an Azure Event Hub.  A
Spark Structured Streaming consumer then merges events into Silver Delta
tables.

For local development + tests the :class:`CDCEventProcessor` accepts a plain
Python iterable of events so the MERGE semantics can be exercised without
external infrastructure.
"""
from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from .delta_writer import DeltaWriter, get_writer

log = logging.getLogger(__name__)


@dataclass
class CDCEvent:
    op: str                 # I | U | D
    schema: str
    table: str
    before: Optional[Dict[str, Any]] = None
    after: Optional[Dict[str, Any]] = None
    lsn: Optional[str] = None
    ts: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @classmethod
    def from_pgoutput(cls, raw: Dict[str, Any]) -> "CDCEvent":
        return cls(
            op={"insert": "I", "update": "U", "delete": "D"}.get(raw["action"], "I"),
            schema=raw["schema"],
            table=raw["table"],
            before=raw.get("identity"),
            after=raw.get("columns"),
            lsn=raw.get("lsn"),
        )

    @classmethod
    def from_oracle_logminer(cls, raw: Dict[str, Any]) -> "CDCEvent":
        return cls(
            op={"INSERT": "I", "UPDATE": "U", "DELETE": "D"}.get(raw.get("OPERATION"), "I"),
            schema=raw.get("SEG_OWNER", ""),
            table=raw.get("TABLE_NAME", ""),
            before=raw.get("before"),
            after=raw.get("after"),
            lsn=str(raw.get("SCN")),
        )


class CDCEventProcessor:
    """Apply CDC events to Silver Delta tables via merge semantics.

    Checkpoints (last processed LSN per table) are written to a JSON file so
    reprocessing is idempotent.
    """

    def __init__(
        self,
        writer: Optional[DeltaWriter] = None,
        checkpoint_path: Optional[Path] = None,
        pk_map: Optional[Dict[str, Sequence[str]]] = None,
    ):
        self.writer = writer or get_writer()
        self.checkpoint_path = Path(checkpoint_path or "data/cdc_checkpoints.json")
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        if not self.checkpoint_path.exists():
            self.checkpoint_path.write_text("{}")
        self.pk_map = pk_map or {}

    # Checkpoints -------------------------------------------------------------
    def _read_checkpoints(self) -> Dict[str, str]:
        return json.loads(self.checkpoint_path.read_text())

    def _write_checkpoint(self, table: str, lsn: str) -> None:
        cps = self._read_checkpoints()
        cps[table] = lsn
        self.checkpoint_path.write_text(json.dumps(cps, indent=2))

    def last_lsn(self, table: str) -> Optional[str]:
        return self._read_checkpoints().get(table)

    # Event processing --------------------------------------------------------
    def process(
        self,
        events: Iterable[CDCEvent],
        target_prefix: str = "silver_",
        progress_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, int]:
        """Group events by table and merge into the target Silver Delta tables."""
        buckets: Dict[str, List[CDCEvent]] = {}
        for ev in events:
            key = f"{target_prefix}{ev.schema}_{ev.table}"
            buckets.setdefault(key, []).append(ev)

        stats: Dict[str, int] = {}
        for target, evs in buckets.items():
            rows = []
            for ev in evs:
                payload = ev.after if ev.op != "D" else (ev.before or {})
                payload = dict(payload or {})
                payload["_operation"] = ev.op
                payload["_cdc_ts"] = ev.ts
                payload["_cdc_lsn"] = ev.lsn
                rows.append(payload)

            pks = list(self.pk_map.get(target) or self.pk_map.get(evs[0].table) or ["id"])
            applied = self.writer.merge(target, rows, pks)
            stats[target] = applied

            # Checkpoint max LSN
            lsns = [e.lsn for e in evs if e.lsn]
            if lsns:
                self._write_checkpoint(target, max(lsns))

            if progress_cb:
                progress_cb({
                    "target": target,
                    "events_applied": applied,
                    "operations": {
                        "I": sum(1 for e in evs if e.op == "I"),
                        "U": sum(1 for e in evs if e.op == "U"),
                        "D": sum(1 for e in evs if e.op == "D"),
                    },
                })
        return stats
