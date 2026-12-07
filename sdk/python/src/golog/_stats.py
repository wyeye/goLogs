"""SDK counters exposed by :func:`golog.stats` (docs/sdk-design.md §1.8)."""

from __future__ import annotations

import threading
from typing import Any, Dict

_COUNTERS = (
    "enqueued",
    "dropped_queue",
    "dropped_retry",
    "dropped_rejected",
    "sent_batches",
    "sent_records",
    "retry_count",
    "internal_errors",
)


class Stats:
    """Thread-safe counter set."""

    __slots__ = ("_values", "_last_error", "_lock")

    def __init__(self) -> None:
        self._values: Dict[str, int] = {name: 0 for name in _COUNTERS}
        self._last_error = ""
        self._lock = threading.Lock()

    def inc(self, name: str, amount: int = 1) -> None:
        if amount <= 0:
            return
        with self._lock:
            self._values[name] = self._values.get(name, 0) + int(amount)

    def set_last_error(self, message: str) -> None:
        with self._lock:
            self._last_error = message or ""

    def reset_after_fork(self) -> None:
        """Re-create the lock after ``fork`` (it may be inherited locked)."""
        self._lock = threading.Lock()

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            out: Dict[str, Any] = dict(self._values)
            out["last_error"] = self._last_error
            return out
