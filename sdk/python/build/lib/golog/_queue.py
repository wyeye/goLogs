"""Bounded non-blocking FIFO queue with a reserve for WARN+ records."""

from __future__ import annotations

import threading
from collections import deque
from typing import Any, Deque, List, Optional

#: Percentage of ``queue_size`` reserved for WARN and above (docs/sdk-design.md
#: §1.3).
RESERVE_PERCENT = 10


class RingQueue:
    """A bounded FIFO using ``collections.deque`` and a short critical section.

    ``push`` never blocks.  Records passed with ``allow_reserve=True`` (WARN and
    above) may use the extra ``reserve`` slots; everything else is limited to
    ``limit`` slots.
    """

    __slots__ = ("_items", "_limit", "_reserve", "_lock", "_dropped_flag")

    def __init__(self, limit: int) -> None:
        if limit < 1:
            raise ValueError("queue size must be >= 1")
        self._items: Deque[Any] = deque()
        self._limit = int(limit)
        self._reserve = max(1, (int(limit) * RESERVE_PERCENT + 99) // 100)
        self._lock = threading.Lock()

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def reserve(self) -> int:
        return self._reserve

    def push(self, item: Any, allow_reserve: bool = False) -> bool:
        """Append *item* without blocking; return ``False`` when full."""
        with self._lock:
            capacity = self._limit + (self._reserve if allow_reserve else 0)
            if len(self._items) >= capacity:
                return False
            self._items.append(item)
            return True

    def pop(self) -> Optional[Any]:
        """Remove and return the oldest item, or ``None`` when empty."""
        with self._lock:
            if not self._items:
                return None
            return self._items.popleft()

    def length(self) -> int:
        with self._lock:
            return len(self._items)

    def __len__(self) -> int:
        return self.length()

    def clear(self) -> List[Any]:
        """Remove and return every queued item (used when abandoning on close)."""
        with self._lock:
            items = list(self._items)
            self._items.clear()
            return items

    def is_empty(self) -> bool:
        return self.length() == 0
