"""``aiohttp`` adapter: CLIENT spans via a ``TraceConfig``.

Usage::

    from golog.contrib.aiohttp import trace_config
    session = aiohttp.ClientSession(trace_configs=[trace_config()])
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


def _span_of(trace_config_ctx: Any) -> Any:
    return getattr(trace_config_ctx, "golog_span", None)


async def _on_request_start(
    session: Any,
    trace_config_ctx: Any,
    params: Any,
    client: Optional[Any] = None,
    peer_service: Optional[str] = None,
) -> None:
    if client is None:
        client = get_client()
    if client is None or not client.enabled:
        return
    method = (params.method or "GET").upper()
    target = target_from_url(str(params.url))
    span = start_span(
        "%s %s" % (method, target.split("?")[0]), kind="CLIENT", client=client
    )
    span.set_attribute("http.method", method)
    span.set_attribute("http.target", target)
    set_peer_attributes(span, params.url, peer_service)
    try:
        trace_config_ctx.golog_span = span
    except Exception:  # pragma: no cover - exotic trace_config_ctx
        return
    inject(params.headers, span.context())


async def _on_request_end(
    session: Any, trace_config_ctx: Any, params: Any, client: Optional[Any] = None
) -> None:
    span = _span_of(trace_config_ctx)
    if span is None:
        return
    try:
        mark_status(span, params.response.status)
    except Exception:  # pragma: no cover - defensive
        pass
    span.end()


async def _on_request_exception(
    session: Any, trace_config_ctx: Any, params: Any, client: Optional[Any] = None
) -> None:
    span = _span_of(trace_config_ctx)
    if span is None:
        return
    try:
        record_sanitized_exception(span, getattr(params, "exception", None))
    except Exception:  # pragma: no cover - defensive
        pass
    span.end()


def trace_config(
    client: Optional[Any] = None, peer_service: Optional[str] = None
) -> Any:
    """Return an ``aiohttp.TraceConfig`` that reports CLIENT spans.

    *client* is resolved at request time (``golog.get_client()``) when omitted.
    *peer_service* is an optional logical downstream name recorded as the
    ``peer.service`` attribute.
    """
    import aiohttp

    async def on_request_start(session, trace_config_ctx, params):
        await _on_request_start(
            session, trace_config_ctx, params, client, peer_service
        )

    async def on_request_end(session, trace_config_ctx, params):
        await _on_request_end(session, trace_config_ctx, params, client)

    async def on_request_exception(session, trace_config_ctx, params):
        await _on_request_exception(session, trace_config_ctx, params, client)

    config = aiohttp.TraceConfig()
    config.on_request_start.append(on_request_start)
    config.on_request_end.append(on_request_end)
    config.on_request_exception.append(on_request_exception)
    return config
