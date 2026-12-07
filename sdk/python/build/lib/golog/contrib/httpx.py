"""``httpx`` instrumentation: CLIENT spans for sync and async clients.

``instrument()`` patches ``httpx.Client.send`` and ``httpx.AsyncClient.send``
once (idempotent).  One span is reported per logical request (including the
full redirect chain), with ``traceparent`` injected into the outbound headers.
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
_original_sync_send = None
_original_async_send = None
#: Optional logical service name recorded as peer.service on every CLIENT span.
_PEER_SERVICE: Optional[str] = None


def _start_span(method: str, url: str) -> Any:
    client = get_client()
    target = target_from_url(url)
    span = start_span(
        "%s %s" % ((method or "GET").upper(), target.split("?")[0]),
        kind="CLIENT",
        client=client,
    )
    span.set_attribute("http.method", (method or "GET").upper())
    span.set_attribute("http.target", target)
    set_peer_attributes(span, url, _PEER_SERVICE)
    return span


def _sync_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
    client = get_client()
    if client is None or not client.enabled:
        return _original_sync_send(self, request, *args, **kwargs)
    span = _start_span(request.method, str(request.url))
    with span:
        try:
            inject(request.headers)
        except Exception:  # pragma: no cover - defensive
            pass
        try:
            response = _original_sync_send(self, request, *args, **kwargs)
        except BaseException as exc:
            record_sanitized_exception(span, exc)
            raise
        mark_status(span, response.status_code)
        return response


async def _async_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
    client = get_client()
    if client is None or not client.enabled:
        return await _original_async_send(self, request, *args, **kwargs)
    span = _start_span(request.method, str(request.url))
    with span:
        try:
            inject(request.headers)
        except Exception:  # pragma: no cover - defensive
            pass
        try:
            response = await _original_async_send(self, request, *args, **kwargs)
        except BaseException as exc:
            record_sanitized_exception(span, exc)
            raise
        mark_status(span, response.status_code)
        return response


def instrument(
    client: Optional[Any] = None, peer_service: Optional[str] = None
) -> None:
    """Patch ``httpx.Client.send`` / ``httpx.AsyncClient.send`` (idempotent).

    *peer_service* is an optional logical downstream name recorded as the
    ``peer.service`` attribute.
    """
    global _PATCHED, _original_sync_send, _original_async_send, _PEER_SERVICE
    if _PATCHED:
        return
    import httpx

    _PEER_SERVICE = peer_service
    _original_sync_send = httpx.Client.send
    _original_async_send = httpx.AsyncClient.send
    httpx.Client.send = _sync_send  # type: ignore[assignment]
    httpx.AsyncClient.send = _async_send  # type: ignore[assignment]
    _PATCHED = True


def uninstrument() -> None:
    """Undo :func:`instrument` (mostly useful in tests)."""
    global _PATCHED, _original_sync_send, _original_async_send, _PEER_SERVICE
    if not _PATCHED:
        return
    import httpx

    if _original_sync_send is not None:
        httpx.Client.send = _original_sync_send  # type: ignore[assignment]
    if _original_async_send is not None:
        httpx.AsyncClient.send = _original_async_send  # type: ignore[assignment]
    _original_sync_send = None
    _original_async_send = None
    _PEER_SERVICE = None
    _PATCHED = False
