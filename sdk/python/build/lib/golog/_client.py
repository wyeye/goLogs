"""The goLogs client: configuration, queues, sender and process lifecycle."""

from __future__ import annotations

import os
import threading
from typing import Any, Dict, Mapping, Optional, Tuple

from . import _lifecycle
from ._config import Config, default_instance
from ._encode import (
    Resource,
    SDK_RESOURCE,
    encode_log,
    encode_span,
)
from ._level import canonical_numeric
from ._sender import Hooks, Sender
from ._span import USE_CURRENT, Span, start_span, traced
from ._stats import Stats
from ._transport import HttpTransport

_DEFAULT: Optional["Client"] = None
_DEFAULT_LOCK = threading.Lock()


def get_client() -> Optional["Client"]:
    """Return the process-wide default client, or ``None``."""
    return _DEFAULT


def set_client(client: Optional["Client"]) -> Optional["Client"]:
    """Install *client* as the default used by :func:`golog.start_span`."""
    global _DEFAULT
    with _DEFAULT_LOCK:
        previous, _DEFAULT = _DEFAULT, client
    return previous


class Client:
    """A goLogs client: bounded queues, one sender thread, tracing helpers.

    Instances are created by :func:`golog.init` and are safe for concurrent use.
    They never raise from logging paths.
    """

    def __init__(
        self,
        config: Config,
        hooks: Optional[Hooks] = None,
        transport: Optional[HttpTransport] = None,
    ) -> None:
        if not isinstance(config, Config):
            raise TypeError("config must be a golog.Config instance")
        config.validate()
        self._config = config
        self._resource = Resource(
            service=config.service,
            instance=config.resource_instance,
            version=config.version,
            env=config.env,
            host=config.host,
            lang=config.lang,
            sdk=config.sdk or SDK_RESOURCE,
        )
        self._stats = Stats()
        self._transport = transport or HttpTransport(
            config.endpoint, config.api_key, config.compress
        )
        self._hooks = hooks or Hooks()
        self._sender = Sender(
            config, self._resource, self._stats, self._transport, self._hooks
        )
        self._closed = False
        self._sender.start()
        _lifecycle.register(self)

    # ------------------------------------------------------------ properties
    @property
    def config(self) -> Config:
        return self._config

    @property
    def service(self) -> str:
        return self._config.service

    @property
    def instance(self) -> str:
        return self._resource.instance

    @property
    def enabled(self) -> bool:
        return bool(self._config.enabled)

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def mask_keys(self) -> Tuple[str, ...]:
        return tuple(self._config.mask_keys)

    @property
    def trace_sample_ratio(self) -> float:
        return self._config.trace_sample_ratio

    @property
    def always_report_error_spans(self) -> bool:
        return self._config.always_report_error_spans

    @property
    def min_level(self) -> int:
        return self._config.min_level_number

    @property
    def sender(self) -> Sender:
        return self._sender

    def accepting(self) -> bool:
        return not self._closed and bool(self._config.enabled) and not self._sender.is_closing()

    # --------------------------------------------------------------- ingest
    def submit(self, kind: str, level: int, data: bytes) -> bool:
        """Offer one already encoded record to the sender (non-blocking)."""
        if not self.accepting():
            return False
        return self._sender.offer(kind, level, data)

    def emit_log(
        self, record: Mapping[str, Any], mask_keys: Optional[Any] = None
    ) -> bool:
        """Normalize, encode and enqueue one log record. Never raises.

        *mask_keys* overrides the client configuration for this record (used by
        :class:`golog.Handler`); ``None`` keeps the client default.
        """
        if not self.accepting():
            return False
        try:
            level = canonical_numeric(record.get("level", "INFO"))
            if level < self.min_level:
                return False
            masks = self._config.mask_keys if mask_keys is None else mask_keys
            data = encode_log(record, masks)
            return self._sender.offer("log", level, data)
        except Exception:  # pragma: no cover - encoding must never break users
            self._stats.inc("internal_errors")
            return False

    def emit_span(self, record: Mapping[str, Any], level: int = 20) -> bool:
        """Encode and enqueue one span record. Never raises."""
        if not self.accepting():
            return False
        try:
            data = encode_span(record, self._config.mask_keys)
            return self._sender.offer("span", level, data)
        except Exception:  # pragma: no cover - encoding must never break users
            self._stats.inc("internal_errors")
            return False

    def take_dropped_marker(self) -> int:
        """Number of dropped records to attach to the next WARN+ record."""
        try:
            return self._sender.take_dropped_marker()
        except Exception:  # pragma: no cover - defensive
            return 0

    # -------------------------------------------------------------- tracing
    def start_span(
        self,
        name: str,
        kind: str = "INTERNAL",
        attributes: Optional[Mapping[str, Any]] = None,
        parent: Any = USE_CURRENT,
    ) -> Span:
        """Start a span attached to this client."""
        return start_span(name, kind=kind, attributes=attributes, client=self, parent=parent)

    def traced(self, name: Optional[str] = None, **kwargs: Any) -> Any:
        return traced(name, **kwargs)

    # ------------------------------------------------------------ lifecycle
    def flush(self, timeout: float = 2.0) -> bool:
        """Wait until everything queued has been handed to the transport."""
        if self._closed:
            return True
        return self._sender.flush(timeout)

    def close(self, timeout: Optional[float] = 1.0) -> bool:
        """Stop accepting records and drain best effort (idempotent)."""
        if self._closed:
            return True
        self._closed = True
        return self._sender.close(timeout)

    def stats(self) -> Dict[str, Any]:
        """Snapshot of the SDK counters (docs/sdk-design.md §1.8)."""
        snapshot = self._stats.snapshot()
        queued, pending_batches, pending_bytes = self._sender.state()
        snapshot.update(
            {
                "queued": queued,
                "pending_batches": pending_batches,
                "pending_bytes": pending_bytes,
                "enabled": bool(self._config.enabled),
                "closed": self._closed,
                "service": self._config.service,
                "instance": self._resource.instance,
                "sdk": self._resource.sdk,
            }
        )
        return snapshot

    # ---------------------------------------------------------------- fork
    def _fork_locks(self) -> Tuple[Any, ...]:
        """Locks to hold across ``fork`` (see ``_lifecycle._before_fork``)."""
        sender = self._sender
        return (
            sender._lock,
            sender.log_queue._lock,
            sender.span_queue._lock,
            self._stats._lock,
        )

    def _after_fork(self) -> None:
        """Re-create locks, ULID state and the sender in a forked child."""
        # ``_lifecycle._after_fork`` has already reset the process-wide locks
        # and ULID state; per-instance state is replaced here.
        self._stats.reset_after_fork()
        try:
            self._hooks.rnd.seed(os.urandom(16))
        except Exception:  # pragma: no cover - custom injected RNG
            pass
        if self._closed:
            return
        # ``instance`` defaults to hostname-pid and therefore changes in a child.
        self._resource.instance = (
            default_instance() if self._config.auto_instance else self._config.instance
        )
        # Do NOT close the inherited sender: close() takes its Condition lock,
        # which may have been held by a parent thread at fork time (deadlock).
        # Dropping it is safe; its thread does not exist in the child.
        self._sender = Sender(
            self._config, self._resource, self._stats, self._transport, self._hooks
        )
        self._sender.start()
