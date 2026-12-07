"""W3C Trace Context handling and the current tracing context (contextvars)."""

from __future__ import annotations

import contextvars
import os
import re
from dataclasses import dataclass
from typing import Any, MutableMapping, Optional, Tuple

TRACEPARENT_HEADER = "traceparent"
TRACESTATE_HEADER = "tracestate"
TRACE_ID_HEADER = "X-Trace-Id"

_HEX_LOWER = re.compile(r"^[0-9a-f]+$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


def valid_trace_id(value: Any) -> bool:
    """Return whether *value* is a 32 character lowercase hex, non-zero trace id."""
    return (
        isinstance(value, str)
        and len(value) == 32
        and value != _ZERO_TRACE_ID
        and _HEX_LOWER.match(value) is not None
    )


def valid_span_id(value: Any) -> bool:
    """Return whether *value* is a 16 character lowercase hex, non-zero span id."""
    return (
        isinstance(value, str)
        and len(value) == 16
        and value != _ZERO_SPAN_ID
        and _HEX_LOWER.match(value) is not None
    )


def _random_hex(nbytes: int) -> str:
    while True:
        value = os.urandom(nbytes).hex()
        if value.strip("0"):
            return value


def new_trace_id() -> str:
    """Return a random, non-zero 128-bit trace id in lowercase hex."""
    return _random_hex(16)


def new_span_id() -> str:
    """Return a random, non-zero 64-bit span id in lowercase hex."""
    return _random_hex(8)


@dataclass(frozen=True)
class TraceContext:
    """The cross-process tracing context (docs/protocol.md §7)."""

    trace_id: str
    span_id: str = ""
    sampled: bool = True
    #: Raw W3C ``tracestate`` value propagated opaquely (docs/protocol.md §7).
    tracestate: str = ""

    def is_valid(self) -> bool:
        if not valid_trace_id(self.trace_id):
            return False
        return not self.span_id or valid_span_id(self.span_id)

    def traceparent(self) -> str:
        """Return the W3C ``traceparent`` value, or ``""`` when invalid."""
        return format_traceparent(self)

    def with_span(self, span_id: str) -> "TraceContext":
        """Return a copy carrying *span_id*."""
        return TraceContext(self.trace_id, span_id, self.sampled, self.tracestate)


def parse_traceparent(value: Optional[str]) -> Optional[TraceContext]:
    """Parse a W3C ``traceparent`` header value.

    ``version(2)-trace_id(32)-parent_id(16)-flags(2)``; lowercase hex only and
    neither id may be all zero. Version ``00`` is exactly 55 characters; a
    higher, known-shape version (except ``ff``) is accepted and any trailing
    fields are ignored, as W3C Trace Context requires of consumers that do not
    understand the version.
    """
    if not isinstance(value, str) or len(value) < 55:
        return None
    if value[2] != "-" or value[35] != "-" or value[52] != "-":
        return None
    version_hex = value[0:2]
    if _HEX_LOWER.match(version_hex) is None:
        return None
    version = int(version_hex, 16)
    if version == 0xFF:
        return None
    if version == 0 and len(value) != 55:
        return None
    trace_id = value[3:35]
    span_id = value[36:52]
    if not valid_trace_id(trace_id) or not valid_span_id(span_id):
        return None
    flags = value[53:55]
    if _HEX_LOWER.match(flags) is None:
        return None
    return TraceContext(trace_id, span_id, (int(flags, 16) & 0x01) == 1)


def format_traceparent(context: TraceContext) -> str:
    """Render *context* as a W3C ``traceparent`` value (``""`` when invalid)."""
    if not context.is_valid():
        return ""
    flags = "01" if context.sampled else "00"
    span_id = context.span_id or _ZERO_SPAN_ID
    if span_id == _ZERO_SPAN_ID:
        return ""
    return "00-%s-%s-%s" % (context.trace_id, span_id, flags)


#: The current tracing context; inherited by asyncio tasks and copied by
#: ``contextvars.copy_context()`` between threads.
_CURRENT: "contextvars.ContextVar[Optional[TraceContext]]" = contextvars.ContextVar(
    "golog_trace_context", default=None
)


def current_context() -> Optional[TraceContext]:
    """Return the current :class:`TraceContext`, or ``None``."""
    return _CURRENT.get()


def attach(context: Optional[TraceContext]) -> "contextvars.Token":
    """Make *context* current and return a token for :func:`detach`."""
    return _CURRENT.set(context)


def detach(token: "contextvars.Token") -> None:
    """Restore the tracing context that was current before :func:`attach`."""
    try:
        _CURRENT.reset(token)
    except (ValueError, LookupError):  # pragma: no cover - token from another context
        pass


def sampled_by_ratio(trace_id: str, ratio: float) -> bool:
    """Decide root sampling deterministically from the trace id.

    Every service that sees the same trace id makes the same decision, which is
    what head sampling requires (docs/protocol.md §7).
    """
    if ratio >= 1.0:
        return True
    if ratio <= 0.0:
        return False
    try:
        value = int(trace_id[:16], 16)
    except (TypeError, ValueError):  # pragma: no cover - ids are validated
        return True
    return (float(value) / float((1 << 64) - 1)) < ratio


def _header_value(headers: Any, name: str) -> Optional[str]:
    """Read one header from a mapping or an iterable of ``(key, value)`` pairs."""
    if headers is None:
        return None
    lowered = name.lower()
    if hasattr(headers, "get") and not isinstance(headers, (list, tuple)):
        value = headers.get(name)
        if value is None:
            value = headers.get(lowered)
        if value is None and isinstance(headers, dict):
            for key, candidate in headers.items():
                if isinstance(key, str) and key.lower() == lowered:
                    value = candidate
                    break
        if value is None:
            return None
        return value if isinstance(value, str) else str(value)
    try:
        pairs = list(headers)  # type: ignore[arg-type]
    except TypeError:
        return None
    for key, value in pairs:
        if isinstance(key, bytes):
            key = key.decode("latin-1")
        if isinstance(value, bytes):
            value = value.decode("latin-1")
        if key.lower() == lowered:
            return value
    return None


def extract(headers: Any) -> Optional[TraceContext]:
    """Extract a valid :class:`TraceContext` from ``traceparent``.

    *headers* may be a mapping (case-insensitive objects work too) or a list of
    ``(key, value)`` pairs such as an ASGI scope's raw header list.  An existing
    ``tracestate`` is carried along opaquely.
    """
    context = parse_traceparent(_header_value(headers, TRACEPARENT_HEADER))
    if context is None:
        return None
    tracestate = _header_value(headers, TRACESTATE_HEADER)
    if tracestate:
        return TraceContext(context.trace_id, context.span_id, context.sampled, tracestate)
    return context


def inject(headers: MutableMapping, context: Optional[TraceContext] = None) -> MutableMapping:
    """Write the ``traceparent`` header for *context* (default: current).

    The header mapping is mutated and returned; nothing happens when there is
    no valid current context.
    """
    if headers is None:
        return headers
    if context is None:
        context = current_context()
    if context is None:
        return headers
    value = format_traceparent(context)
    if not value:
        return headers
    try:
        headers[TRACEPARENT_HEADER] = value
        if context.tracestate:
            headers[TRACESTATE_HEADER] = context.tracestate
        else:
            # A stale tracestate belongs to another trace; sending it with this
            # traceparent would associate the new trace with unrelated state.
            try:
                del headers[TRACESTATE_HEADER]
            except (KeyError, TypeError):
                pass
    except TypeError:  # pragma: no cover - immutable mapping
        pass
    return headers


def context_from_parent(parent: Optional[TraceContext], ratio: float) -> Tuple[str, str, bool]:
    """Return ``(trace_id, parent_span_id, sampled)`` for a new span."""
    if parent is not None and valid_trace_id(parent.trace_id):
        parent_span_id = parent.span_id if valid_span_id(parent.span_id) else ""
        return parent.trace_id, parent_span_id, parent.sampled
    trace_id = new_trace_id()
    return trace_id, "", sampled_by_ratio(trace_id, ratio)
