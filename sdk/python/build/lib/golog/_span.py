"""Spans, the tracing decorator and thread-pool context helpers."""

from __future__ import annotations

import contextvars
import functools
import inspect
import threading
import time
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Mapping,
    Optional,
    TypeVar,
)

from ._encode import SPAN_STATUSES, encode_span
from ._fields import MAX_STATUS_MESSAGE_BYTES, canonical_value, truncate_utf8
from ._level import ERROR as ERROR_LEVEL
from ._level import INFO as INFO_LEVEL
from ._trace import (
    TraceContext,
    attach,
    context_from_parent,
    current_context,
    detach,
    new_span_id,
    valid_trace_id,
)

_F = TypeVar("_F", bound=Callable[..., Any])

#: Sentinel meaning "use the current context as the parent" (``parent=None``
#: explicitly means "start a root span").
USE_CURRENT = object()


def _now_us() -> int:
    return int(round(time.time() * 1_000_000))


class Span:
    """An in-flight operation of a trace.

    Spans are created by :func:`golog.start_span` / :func:`golog.traced`.  Use
    the object as a context manager (``with golog.start_span(...) as span``) so
    the new context is active for nested spans and for log records.
    """

    __slots__ = (
        "_client",
        "_trace_id",
        "_span_id",
        "_parent_span_id",
        "_tracestate",
        "_name",
        "_kind",
        "_sampled",
        "_start_us",
        "_start_monotonic",
        "_attrs",
        "_status",
        "_status_message",
        "_ended",
        "_lock",
        "_token",
        "_recorded_exc",
    )

    def __init__(
        self,
        client: Any,
        name: str,
        kind: str = "INTERNAL",
        parent: Any = USE_CURRENT,
        attributes: Optional[Mapping[str, Any]] = None,
    ) -> None:
        if kind not in ("INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"):
            raise ValueError("invalid span kind %r" % (kind,))
        ratio = 1.0
        if client is not None:
            ratio = getattr(client, "trace_sample_ratio", 1.0)
        if parent is USE_CURRENT:
            parent = current_context()
        trace_id, parent_span_id, sampled = context_from_parent(parent, ratio)
        parent_valid = parent is not None and valid_trace_id(
            getattr(parent, "trace_id", None)
        )
        self._client = client
        self._trace_id = trace_id
        self._span_id = new_span_id()
        self._parent_span_id = parent_span_id
        # Only a valid parent contributes tracestate: an invalid context starts
        # a brand new trace, which must not inherit an unrelated state.
        self._tracestate = parent.tracestate if parent_valid else ""
        self._name = name or ""
        self._kind = kind
        self._sampled = sampled
        self._start_us = _now_us()
        self._start_monotonic = time.monotonic()
        self._attrs: Dict[str, Any] = {}
        self._status = "UNSET"
        self._status_message = ""
        self._ended = False
        self._lock = threading.Lock()
        self._token: Any = None
        # The last exception object passed to record_exception(); __exit__ uses
        # the identity of this object to avoid re-recording it (and thereby
        # overwriting an adapter's sanitized message).
        self._recorded_exc: Any = None
        if attributes:
            for key, value in attributes.items():
                self.set_attribute(key, value)

    # -------------------------------------------------------------- identity
    @property
    def trace_id(self) -> str:
        return self._trace_id

    @property
    def span_id(self) -> str:
        return self._span_id

    @property
    def parent_span_id(self) -> str:
        return self._parent_span_id

    @property
    def name(self) -> str:
        return self._name

    @property
    def kind(self) -> str:
        return self._kind

    @property
    def sampled(self) -> bool:
        return self._sampled

    @property
    def status(self) -> str:
        return self._status

    @property
    def ended(self) -> bool:
        return self._ended

    def context(self) -> TraceContext:
        """The :class:`TraceContext` of this span."""
        return TraceContext(
            self._trace_id, self._span_id, self._sampled, self._tracestate
        )

    # ---------------------------------------------------------------- mutate
    def set_attribute(self, key: str, value: Any) -> "Span":
        """Record one attribute (nested values become compact JSON strings)."""
        if self._ended:
            return self
        key = str(key)
        with self._lock:
            self._attrs[key] = canonical_value(value)
        return self

    def set_attributes(self, attributes: Optional[Mapping[str, Any]]) -> "Span":
        if attributes:
            for key, value in attributes.items():
                self.set_attribute(key, value)
        return self

    def has_attribute(self, key: str) -> bool:
        """Return whether *key* was recorded on this span."""
        with self._lock:
            return str(key) in self._attrs

    def update_name(self, name: str) -> "Span":
        """Replace the span name (used by adapters once routing resolved)."""
        if not self._ended:
            self._name = name or ""
        return self

    def set_status(self, status: str, message: str = "") -> "Span":
        """Set ``OK``/``ERROR``/``UNSET`` and an optional status message."""
        normalised = str(status or "UNSET").upper()
        if normalised not in SPAN_STATUSES:
            raise ValueError("invalid span status %r" % (status,))
        if self._ended:
            return self
        with self._lock:
            self._status = normalised
            if message:
                self._status_message = truncate_utf8(
                    str(message), MAX_STATUS_MESSAGE_BYTES
                )
        return self

    def record_exception(self, exc: Any, message: Optional[str] = None) -> "Span":
        """Mark the span as failed and record the exception type/message.

        *message* overrides the rendered exception text (the adapters pass a
        sanitized message for transport errors, whose default text embeds the
        request URL including the query string). The exception type is always
        derived from *exc*, so callers cannot accidentally change it.
        """
        if exc is None or self._ended:
            return self
        if message is None:
            try:
                message = str(exc)
            except Exception:  # pragma: no cover - hostile __str__
                message = repr(exc)
        else:
            message = str(message)
        self.set_status("ERROR", message)
        cls = type(exc)
        module = getattr(cls, "__module__", "")
        qualname = getattr(cls, "__qualname__", getattr(cls, "__name__", ""))
        type_name = qualname if module in ("", "builtins") else module + "." + qualname
        self.set_attribute("error.type", type_name)
        self.set_attribute("error.message", message)
        self._recorded_exc = exc
        return self

    # ------------------------------------------------------------- lifecycle
    def end(self) -> None:
        """Finish the span; the first call reports, later calls are no-ops."""
        with self._lock:
            if self._ended:
                return
            self._ended = True
            duration_us = max(0, int(round((time.monotonic() - self._start_monotonic) * 1e6)))
            attrs = dict(self._attrs)
            status = self._status
            status_message = self._status_message
        client = self._client
        if client is None:
            return
        always_error = getattr(client, "always_report_error_spans", True)
        report = self._sampled or (status == "ERROR" and always_error)
        if not report:
            return
        record = {
            "trace_id": self._trace_id,
            "span_id": self._span_id,
            "parent_span_id": self._parent_span_id,
            "name": self._name,
            "kind": self._kind,
            "start_us": self._start_us,
            "duration_us": duration_us,
            "status": status,
            "status_message": status_message,
            "attrs": attrs,
        }
        try:
            data = encode_span(record, client.mask_keys)
        except Exception:  # pragma: no cover - encoding must never break users
            return
        level = ERROR_LEVEL if status == "ERROR" else INFO_LEVEL
        try:
            client.submit("span", level, data)
        except Exception:  # pragma: no cover - defensive
            pass

    def __enter__(self) -> "Span":
        self._token = attach(self.context())
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, exc_tb: Any) -> bool:
        # The adapters record a sanitized transport error inside the block; do
        # not overwrite it with the raw (URL-bearing) exception text here. Only
        # skip the *same* exception object: a different exception escaping the
        # block must still be recorded.
        if exc_value is not None and exc_value is not self._recorded_exc:
            self.record_exception(exc_value)
        token, self._token = self._token, None
        if token is not None:
            detach(token)
        self.end()
        return False

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "<golog.Span name=%r trace_id=%s span_id=%s status=%s>" % (
            self._name,
            self._trace_id,
            self._span_id,
            self._status,
        )


def start_span(
    name: str,
    kind: str = "INTERNAL",
    attributes: Optional[Mapping[str, Any]] = None,
    client: Any = None,
    parent: Any = USE_CURRENT,
) -> Span:
    """Start a span as a child of the current (or *parent*) tracing context.

    The result works as a context manager::

        with golog.start_span("create_order", attributes={"order_id": 1}):
            log.info("creating")
    """
    if client is None:
        from ._client import get_client

        client = get_client()
    return Span(client, name, kind=kind, parent=parent, attributes=attributes)


def traced(
    name: Optional[str] = None,
    kind: str = "INTERNAL",
    attributes: Optional[Mapping[str, Any]] = None,
) -> Callable[[_F], _F]:
    """Decorator that runs the function inside a span (sync and ``async def``).

    ``@golog.traced("pay")`` or ``@golog.traced()`` (uses the function name).
    """

    def decorator(func: _F) -> _F:
        span_name = name or getattr(func, "__name__", "span")
        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                with start_span(span_name, kind=kind, attributes=attributes):
                    return await func(*args, **kwargs)

            return async_wrapper  # type: ignore[return-value]

        @functools.wraps(func)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            with start_span(span_name, kind=kind, attributes=attributes):
                return func(*args, **kwargs)

        return sync_wrapper  # type: ignore[return-value]

    return decorator


def copy_context_run(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Run *func* with a copy of the current context (for thread pools)."""
    context = contextvars.copy_context()
    return context.run(func, *args, **kwargs)


class ContextExecutor:
    """Proxy around an ``Executor`` that propagates the current context."""

    __slots__ = ("_executor",)

    def __init__(self, executor: Any) -> None:
        self._executor = executor

    def submit(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        context = contextvars.copy_context()
        return self._executor.submit(context.run, fn, *args, **kwargs)

    def map(self, fn: Callable[..., Any], *iterables: Iterable[Any], **kwargs: Any) -> Any:
        timeout = kwargs.pop("timeout", None)
        futures = [self.submit(fn, *args) for args in zip(*iterables)]

        def results() -> Any:
            for future in futures:
                yield future.result(timeout)

        return results()

    def shutdown(self, *args: Any, **kwargs: Any) -> Any:
        return self._executor.shutdown(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)

    def __enter__(self) -> "ContextExecutor":
        self._executor.__enter__()
        return self

    def __exit__(self, *exc: Any) -> Any:
        return self._executor.__exit__(*exc)


def wrap_executor(executor: Any) -> ContextExecutor:
    """Wrap an ``Executor`` so submitted work sees the caller's trace context."""
    return ContextExecutor(executor)
