"""goLogs Python SDK.

A standard-library-only client for the goLogs Collector (protocol v1): a
``logging.Handler`` with a bounded batching pipeline, a contextvars based
tracing API and optional framework adapters under :mod:`golog.contrib`.

Quick start::

    import golog, logging

    golog.init(endpoint="https://logs.example.com", api_key="...", service="order-svc")
    logging.getLogger().addHandler(golog.Handler(level=logging.INFO))

    with golog.start_span("create_order"):
        logging.getLogger(__name__).error("create order failed", exc_info=True)

The SDK never blocks the caller and never raises from logging paths
(docs/sdk-design.md §1).
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from . import _lifecycle
from ._client import Client, get_client, set_client
from ._config import Config, default_instance
from ._encode import (
    LOGS_PATH,
    PROTOCOL_VERSION,
    SDK_RESOURCE,
    SPAN_KINDS,
    SPAN_STATUSES,
    SPANS_PATH,
    Resource,
    encode_logs_body,
    encode_spans_body,
)
from ._fields import (
    DEFAULT_MASK_KEYS,
    MAX_FIELDS,
    MAX_FIELDS_BYTES,
    MAX_FIELD_KEY_BYTES,
    MAX_MSG_BYTES,
    MAX_STACK_BYTES,
)
from ._handler import Handler, TraceLogFilter, install
from ._level import DEBUG, ERROR, FATAL, INFO, LEVEL_NAMES, WARN
from ._span import Span, copy_context_run, start_span, traced, wrap_executor
from ._trace import (
    TRACE_ID_HEADER,
    TRACEPARENT_HEADER,
    TRACESTATE_HEADER,
    TraceContext,
    current_context,
    extract,
    format_traceparent,
    inject,
    new_span_id,
    new_trace_id,
    parse_traceparent,
)
from ._ulid import is_valid_batch_id, new_batch_id
from ._version import __version__

VERSION = __version__

__all__ = [
    "Client",
    "LOGS_PATH",
    "Resource",
    "SPAN_KINDS",
    "SPAN_STATUSES",
    "SPANS_PATH",
    "encode_logs_body",
    "encode_spans_body",
    "Config",
    "Handler",
    "Span",
    "TraceContext",
    "TraceLogFilter",
    "VERSION",
    "DEBUG",
    "INFO",
    "WARN",
    "ERROR",
    "FATAL",
    "LEVEL_NAMES",
    "DEFAULT_MASK_KEYS",
    "MAX_FIELDS",
    "MAX_FIELDS_BYTES",
    "MAX_FIELD_KEY_BYTES",
    "MAX_MSG_BYTES",
    "MAX_STACK_BYTES",
    "PROTOCOL_VERSION",
    "SDK_RESOURCE",
    "TRACE_ID_HEADER",
    "TRACEPARENT_HEADER",
    "TRACESTATE_HEADER",
    "__version__",
    "copy_context_run",
    "current_context",
    "default_instance",
    "extract",
    "flush",
    "format_traceparent",
    "get_client",
    "init",
    "inject",
    "install",
    "is_valid_batch_id",
    "new_batch_id",
    "new_span_id",
    "new_trace_id",
    "parse_traceparent",
    "set_client",
    "shutdown",
    "start_span",
    "stats",
    "traced",
    "wrap_executor",
]


def init(
    endpoint: Optional[str] = None,
    api_key: Optional[str] = None,
    service: Optional[str] = None,
    **options: Any
) -> Client:
    """Create, install and return the process-wide client.

    ``endpoint``/``api_key``/``service`` may also come from ``GOLOG_*``
    environment variables.  Any keyword accepted by :class:`Config` can be
    passed as an option (``instance``, ``env``, ``version``, ``min_level``, ...).
    """
    overrides: Dict[str, Any] = {key: value for key, value in options.items() if value is not None}
    if endpoint is not None:
        overrides["endpoint"] = endpoint
    if api_key is not None:
        overrides["api_key"] = api_key
    if service is not None:
        overrides["service"] = service
    config = Config.from_env(**overrides)
    client = Client(config)
    previous = set_client(client)
    if previous is not None and previous is not client and not previous.closed:
        try:
            previous.close(1.0)
        except Exception:  # pragma: no cover - close never raises
            pass
    return client


def shutdown(timeout: float = 1.0) -> None:
    """Flush and close every live client (idempotent; used by ``atexit`` too)."""
    set_client(None)
    for client in _lifecycle.clients():
        try:
            client.close(timeout)
        except Exception:  # pragma: no cover - shutdown must never raise
            pass


def stats() -> Dict[str, Any]:
    """Snapshot of the default client's counters."""
    client = get_client()
    if client is None:
        return {
            "enqueued": 0,
            "dropped_queue": 0,
            "dropped_retry": 0,
            "dropped_rejected": 0,
            "sent_batches": 0,
            "sent_records": 0,
            "retry_count": 0,
            "internal_errors": 0,
            "last_error": "",
            "queued": 0,
            "pending_batches": 0,
            "pending_bytes": 0,
            "enabled": False,
            "closed": True,
            "service": "",
            "instance": "",
            "sdk": SDK_RESOURCE,
        }
    return client.stats()


def flush(timeout: float = 2.0) -> bool:
    """Flush the default client; ``True`` when everything was handed off."""
    client = get_client()
    if client is None:
        return True
    return client.flush(timeout)
