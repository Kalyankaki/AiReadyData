"""Pipeline state management (watermarks, run history, alerts)."""
from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

log = logging.getLogger(__name__)


@dataclass
class WatermarkRecord:
    source: str
    table: str
    watermark_column: str
    last_watermark: Optional[str]
    strategy: str = "TIMESTAMP"  # TIMESTAMP | SEQUENCE | VERSION


@dataclass
class PipelineRun:
    run_id: str
    source: str
    table: str
    mode: str
    status: str
    started_at: str
    ended_at: Optional[str] = None
    rows_read: int = 0
    rows_written: int = 0
    bytes_written: int = 0
    duration_seconds: float = 0.0
    dq_score: Optional[float] = None
    error: Optional[str] = None


class PipelineState:
    """File-backed pipeline state (watermarks + run history)."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._write({"watermarks": {}, "runs": []})

    def _read(self) -> Dict[str, Any]:
        return json.loads(self.path.read_text())

    def _write(self, data: Dict[str, Any]) -> None:
        self.path.write_text(json.dumps(data, indent=2, default=str))

    # Watermarks --------------------------------------------------------------
    def get_watermark(self, source: str, table: str) -> Optional[WatermarkRecord]:
        data = self._read()
        key = f"{source}.{table}"
        rec = data["watermarks"].get(key)
        return WatermarkRecord(**rec) if rec else None

    def set_watermark(self, wm: WatermarkRecord) -> None:
        data = self._read()
        data["watermarks"][f"{wm.source}.{wm.table}"] = asdict(wm)
        self._write(data)

    # Runs --------------------------------------------------------------------
    def append_run(self, run: PipelineRun) -> None:
        data = self._read()
        data["runs"].append(asdict(run))
        self._write(data)

    def update_run(self, run_id: str, **updates: Any) -> None:
        data = self._read()
        for r in data["runs"]:
            if r["run_id"] == run_id:
                r.update(updates)
                break
        self._write(data)

    def list_runs(self, limit: int = 100) -> List[Dict[str, Any]]:
        data = self._read()
        return list(reversed(data["runs"]))[:limit]

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        data = self._read()
        return next((r for r in data["runs"] if r["run_id"] == run_id), None)
