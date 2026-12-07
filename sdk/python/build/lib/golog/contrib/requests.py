"""``requests`` instrumentation: CLIENT spans and ``traceparent`` injection.

``instrument()`` patches ``requests.Session.send`` once, so every
``requests.Session`` (and module level ``requests.get``/``post``/...) reports a
CLIENT span named ``"<METHOD> <path>"`` and propagates the current trace.
Call it once at startup (idempotent).
"""

from __future__ import annotations

from typing import Any, Optional

from .._client import get_client
from .._span import start_span
from .._trace import inject
from ._common import (
    mark_status,
    record_sanitized_exception,
    set_peer_attributes,
    target_from_url,
)

_PATCHED = False
#: Optional logical service name recorded as peer.service on every CLIENT span.
_PEER_SERVICE: Optional[str] = None


def _send(self: Any, request: Any, **kwargs: Any) -> Any:
    client = get_client()
    if client is None or not client.enabled:
        return _original_send(self, request, **kwargs)
    target = target_from_url(request.url)
    span = start_span(
        "%s %s" % ((request.method or "GET").upper(), target.split("?")[0]),
        kind="CLIENT",
        client=client,
    )
    with span:
        span.set_attribute("http.method", (request.method or "GET").upper())
        span.set_attribute("http.target", target)
        set_peer_attributes(span, request.url, _PEER_SERVICE)
        try:
            inject(request.headers)
        except Exception:  # pragma: no cover - immutable headers are unusual
            pass
        try:
            response = _original_send(self, request, **kwargs)
        except BaseException as exc:
            record_sanitized_exception(span, exc)
            raise
        mark_status(span, response.status_code)
        return response


_original_send = None


def instrument(
    session: Optional[Any] = None, peer_service: Optional[str] = None
) -> None:
    """Patch ``requests.Session.send`` (idempotent).

    *session* is accepted for symmetry with the other adapters; the patch is
    class-wide, so it applies to every session created afterwards as well.
    *peer_service* is an optional logical downstream name recorded as the
    ``peer.service`` attribute (``net.peer.name``/``net.peer.port`` are always
    recorded when the URL has a host).
    """
    global _PATCHED, _original_send, _PEER_SERVICE
    if _PATCHED:
        return
    import requests  # noqa: F401  (the ImportError is the helpful failure)

    _PEER_SERVICE = peer_service
    _original_send = requests.Session.send
    requests.Session.send = _send  # type: ignore[assignment]
    _PATCHED = True


def uninstrument() -> None:
    """Undo :func:`instrument` (mostly useful in tests)."""
    global _PATCHED, _original_send, _PEER_SERVICE
    if not _PATCHED or _original_send is None:
        return
    import requests

    requests.Session.send = _original_send  # type: ignore[assignment]
    _original_send = None
    _PEER_SERVICE = None
    _PATCHED = False
#: Optional logical service name recorded as peer.service on every CLIENT span.
_PEER_SERVICE: Optional[str] = None
