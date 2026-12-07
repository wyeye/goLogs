"""``logging`` integration: the Handler, the trace filter and ``install()``."""

from __future__ import annotations

import logging
import os
import threading
import traceback
from typing import Any, Dict, Optional, Union

from ._client import Client, get_client
from ._fields import MAX_FIELDS, build_error
from ._level import WARN, canonical_level, canonical_numeric

#: Every attribute a standard ``logging.LogRecord`` carries; anything else in
#: ``record.__dict__`` is a user supplied ``extra`` and becomes a field.
_STANDARD_ATTRS = frozenset(
    logging.LogRecord("golog", logging.INFO, "", 0, "", (), None).__dict__.keys()
) | frozenset({"message", "asctime", "taskName", "trace_id", "span_id"})


class TraceLogFilter(logging.Filter):
    """Inject the current ``trace_id``/``span_id`` into every record.

    The golog Handler installs one automatically so user formats such as
    ``"%(asctime)s %(levelname)s [%(trace_id)s] %(message)s"`` work; the filter
    can also be added to the user's own handlers.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        from ._trace import current_context

        context = current_context()
        if context is not None:
            record.trace_id = context.trace_id
            record.span_id = context.span_id
        else:
            if not isinstance(getattr(record, "trace_id", None), str):
                record.trace_id = ""
            if not isinstance(getattr(record, "span_id", None), str):
                record.span_id = ""
        return True


def _safe_message(record: logging.LogRecord) -> str:
    try:
        return record.getMessage()
    except Exception:
        try:
            return str(record.msg)
        except Exception:  # pragma: no cover - hostile __str__
            return "<unformattable log message>"


def _capture_caller(level_number: int, setting: Union[bool, str]) -> bool:
    if setting is True:
        return True
    if setting is False:
        return False
    return canonical_numeric(level_number) >= WARN


def _caller(record: logging.LogRecord) -> str:
    filename = getattr(record, "filename", "") or ""
    if not filename:
        pathname = getattr(record, "pathname", "") or ""
        filename = os.path.basename(pathname)
    if not filename:
        return ""
    return "%s:%d" % (filename, int(getattr(record, "lineno", 0) or 0))


class Handler(logging.Handler):
    """A ``logging.Handler`` that reports records to the goLogs Collector.

    The handler never blocks the caller and never raises: all failures are
    swallowed (``handleError`` is a no-op).  A :class:`TraceLogFilter` is added
    automatically so ``record.trace_id``/``record.span_id`` are available to
    user formats.
    """

    def __init__(
        self,
        level: int = logging.NOTSET,
        client: Optional[Client] = None,
        capture_caller: Optional[Union[bool, str]] = None,
        mask_keys: Optional[Any] = None,
    ) -> None:
        super().__init__(level)
        self._client = client
        self._capture_caller = capture_caller
        self._mask_keys = tuple(mask_keys) if mask_keys is not None else None
        self._lock = threading.Lock()
        self.addFilter(TraceLogFilter())

    # ------------------------------------------------------------- internals
    def _resolve_client(self) -> Optional[Client]:
        client = self._client
        if client is None:
            client = get_client()
        return client

    def _record_to_canonical(
        self, record: logging.LogRecord, client: Client
    ) -> Dict[str, Any]:
        level_number = int(record.levelno)
        canonical = {
            "ts_us": int(round(float(record.created) * 1_000_000)),
            "level": canonical_level(level_number),
            "msg": _safe_message(record),
            "logger": record.name or "",
            "thread": getattr(record, "threadName", "") or "",
        }
        caller_setting = (
            self._capture_caller
            if self._capture_caller is not None
            else getattr(client.config, "capture_caller", "auto")
        )
        if _capture_caller(level_number, caller_setting):
            caller = _caller(record)
            if caller:
                canonical["caller"] = caller

        trace_id = getattr(record, "trace_id", "")
        span_id = getattr(record, "span_id", "")
        if trace_id:
            canonical["trace_id"] = trace_id
            if span_id:
                canonical["span_id"] = span_id

        fields: Dict[str, Any] = {}
        for key, value in record.__dict__.items():
            if key in _STANDARD_ATTRS:
                continue
            fields[key] = value
        if fields:
            # Finalized exactly once, in Client.emit_log -> encode_log.
            canonical["fields"] = fields

        exc_info = getattr(record, "exc_info", None)
        if exc_info and isinstance(exc_info, tuple) and len(exc_info) == 3:
            error = build_error(exc_info[0], exc_info[1], exc_info[2], traceback)
            if error:
                canonical["error"] = error
        return canonical

    # --------------------------------------------------------------- emit
    def emit(self, record: logging.LogRecord) -> None:
        try:
            client = self._resolve_client()
            if client is None or not client.accepting():
                return
            if canonical_numeric(record.levelno) < client.min_level:
                return
            canonical = self._record_to_canonical(record, client)
            level_number = canonical_numeric(record.levelno)
            if level_number >= WARN:
                dropped = client.take_dropped_marker()
                if dropped:
                    fields = canonical.get("fields") or {}
                    # Put the marker first: if the record already has MAX_FIELDS
                    # fields, the limit must drop a user field, not the marker.
                    merged = {"dropped": int(dropped)}
                    merged.update(fields)
                    if len(merged) > MAX_FIELDS:
                        merged = dict(list(merged.items())[:MAX_FIELDS])
                    canonical["fields"] = merged
            client.emit_log(canonical, self._mask_keys)
        except Exception:
            # Logging must never break the host application.
            self.handleError(record)

    def handleError(self, record: logging.LogRecord) -> None:
        """Swallow every error (the default would print a traceback)."""

    def close(self) -> None:
        # The client is shared; the Handler itself owns no resources.
        super().close()


def install(
    logger: Optional[logging.Logger] = None,
    level: int = logging.INFO,
    **kwargs: Any
) -> Handler:
    """Attach a golog :class:`Handler` to *logger* (default: root logger).

    Any previously installed golog handlers on that logger are removed first, so
    calling ``install()`` twice does not duplicate reports.
    """
    target = logger if logger is not None else logging.getLogger()
    for existing in list(target.handlers):
        if isinstance(existing, Handler):
            target.removeHandler(existing)
            try:
                existing.close()
            except Exception:  # pragma: no cover - close never fails
                pass
    handler = Handler(level=level, **kwargs)
    target.addHandler(handler)
    return handler
