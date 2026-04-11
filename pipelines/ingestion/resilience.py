"""Exponential backoff + dead-letter queue helpers."""
from __future__ import annotations

import json
import logging
import random
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, TypeVar

log = logging.getLogger(__name__)

T = TypeVar("T")


def retry_with_backoff(
    fn: Callable[..., T],
    *args: Any,
    max_retries: int = 5,
    base: float = 2.0,
    max_delay: float = 60.0,
    on_retry: Optional[Callable[[int, BaseException], None]] = None,
    **kwargs: Any,
) -> T:
    """Call ``fn`` with exponential backoff + jitter.

    Retries ``max_retries`` times (total attempts = max_retries + 1).  Jitter is
    added as ``random(0, base * 2^attempt)`` to avoid thundering-herd effects.
    """
    attempt = 0
    while True:
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            if attempt >= max_retries:
                log.error("retry_with_backoff: giving up after %d attempts: %s", attempt, exc)
                raise
            delay = min(max_delay, base * (2 ** attempt))
            delay += random.uniform(0, base)
            log.warning("retry %d/%d after %.2fs: %s", attempt + 1, max_retries, delay, exc)
            if on_retry:
                on_retry(attempt, exc)
            time.sleep(delay)
            attempt += 1


@dataclass
class DLQRecord:
    batch_id: str
    table: str
    record: Dict[str, Any]
    error_message: str
    stack_trace: str
    timestamp: str


class DeadLetterQueue:
    """Append-only local DLQ. Production swap: Delta ``bronze_dlq`` table."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, batch_id: str, table: str, record: Dict[str, Any], exc: BaseException) -> None:
        rec = DLQRecord(
            batch_id=batch_id,
            table=table,
            record=record,
            error_message=f"{type(exc).__name__}: {exc}",
            stack_trace="".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
            timestamp=datetime.now(timezone.utc).isoformat(),
        )
        with self.path.open("a") as f:
            f.write(json.dumps(rec.__dict__, default=str) + "\n")

    def read_all(self) -> List[DLQRecord]:
        if not self.path.exists():
            return []
        out: List[DLQRecord] = []
        for line in self.path.read_text().splitlines():
            if line.strip():
                d = json.loads(line)
                out.append(DLQRecord(**d))
        return out
