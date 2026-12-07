"""ULID generator used for ``batch_id`` values (docs/protocol.md §5).

A ULID is 26 Crockford base32 characters encoding a 48-bit millisecond
timestamp followed by 80 random bits, so batch ids sort by creation time and
are globally unique enough for the Collector's de-duplication window.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Optional

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

_lock = threading.Lock()
_last_ms = -1
_last_random = 0


def _random80() -> int:
    return int.from_bytes(os.urandom(10), "big")


def reset_after_fork() -> None:
    """Reset inherited state in a forked child.

    The lock may be inherited locked by a parent thread, and the parent's
    ``_last_ms``/``_last_random`` would make two same-millisecond children
    generate identical ids.  Fresh randomness (plus the reset sentinel) gives
    each child its own ULID sequence.
    """
    global _lock, _last_ms, _last_random
    _lock = threading.Lock()
    _last_ms = -1
    _last_random = 0


def new_batch_id(now_ms: Optional[int] = None) -> str:
    """Return a new ULID string."""
    global _last_ms, _last_random
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    with _lock:
        if now_ms == _last_ms:
            # Monotonic within a millisecond: increment the random part.
            rand = (_last_random + 1) & ((1 << 80) - 1)
            if rand == 0:
                rand = 1
        else:
            rand = _random80()
        _last_ms = now_ms
        _last_random = rand
    return _encode((now_ms & ((1 << 48) - 1), rand))


def _encode(parts: tuple) -> str:
    ms, rand = parts
    value = (ms << 80) | (rand & ((1 << 80) - 1))
    out = []
    for shift in range(125, -1, -5):
        out.append(_CROCKFORD[(value >> shift) & 0x1F])
    return "".join(out)


def is_valid_batch_id(value: str) -> bool:
    """Return whether *value* looks like a 26 character Crockford base32 ULID."""
    if not isinstance(value, str) or len(value) != 26:
        return False
    return all(ch in _CROCKFORD for ch in value)
