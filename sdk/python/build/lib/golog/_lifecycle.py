"""Process lifecycle: atexit flushing and fork safety.

Python has no ``os.unregister_at_fork``, so one process-wide callback is
registered on first use; it walks the live clients (weakly referenced) and
re-creates their sender threads inside the child process.
"""

from __future__ import annotations

import atexit
import os
import threading
import weakref
from typing import Any, List

_clients: "weakref.WeakSet[Any]" = weakref.WeakSet()
_lock = threading.Lock()
_atexit_registered = False
_fork_registered = False
_fork_acquired: List[Any] = []


def register(client: Any) -> None:
    """Track *client* for atexit/fork handling."""
    global _atexit_registered, _fork_registered
    with _lock:
        _clients.add(client)
        if not _atexit_registered:
            atexit.register(_atexit_flush)
            _atexit_registered = True
        if not _fork_registered and hasattr(os, "register_at_fork"):
            os.register_at_fork(
                before=_before_fork,
                after_in_parent=_after_in_parent,
                after_in_child=_after_fork,
            )
            _fork_registered = True


def clients() -> List[Any]:
    """Return a stable snapshot of the live clients."""
    with _lock:
        return list(_clients)


def _atexit_flush() -> None:
    for client in clients():
        try:
            client.close(1.0)
        except Exception:  # pragma: no cover - shutdown must never raise
            pass


def _before_fork() -> None:
    """Acquire SDK locks (when free) so the child inherits consistent state.

    ``acquire(False)`` is deliberate: blocking here would deadlock if the
    forking thread (or a suspended thread) already holds one of these locks.
    The child re-creates every lock anyway, so skipping a busy lock is safe.
    """
    global _fork_acquired
    acquired: List[Any] = []
    try:
        from . import _ulid
        from ._client import _DEFAULT_LOCK

        locks: List[Any] = [_lock, _ulid._lock, _DEFAULT_LOCK]
        for client in list(_clients):
            try:
                locks.extend(client._fork_locks())
            except Exception:  # pragma: no cover - defensive
                continue
        for lock in locks:
            try:
                if lock.acquire(False):
                    acquired.append(lock)
            except Exception:  # pragma: no cover - defensive
                pass
    except Exception:  # pragma: no cover - fork handler must never raise
        pass
    _fork_acquired = acquired


def _after_in_parent() -> None:
    global _fork_acquired
    for lock in reversed(_fork_acquired):
        try:
            lock.release()
        except Exception:  # pragma: no cover - defensive
            pass
    _fork_acquired = []


def _after_fork() -> None:
    """Re-create every lock/ULID state, then restart the sender threads."""
    global _lock, _fork_acquired
    # Locks may be inherited locked by threads that do not exist in the child;
    # replace them instead of trying to release them.
    _fork_acquired = []
    _lock = threading.Lock()
    from . import _ulid

    _ulid.reset_after_fork()
    from . import _client

    _client._DEFAULT_LOCK = threading.Lock()
    for client in list(_clients):
        try:
            client._after_fork()
        except Exception:  # pragma: no cover - fork handler must never raise
            pass
