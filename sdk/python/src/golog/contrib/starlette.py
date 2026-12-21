"""Starlette / FastAPI adapter: pure ASGI middleware (no ``BaseHTTPMiddleware``).

Usage::

    from golog.contrib.starlette import GologASGIMiddleware
    app = GologASGIMiddleware(app)                   # FastAPI or Starlette

    # or: app.add_middleware(GologASGIMiddleware)

The route template is read from ``scope["route"].path`` after routing, so span
names stay low cardinality (``"GET /items/{item_id}"``).
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Dict, List, Optional

from .._client import Client, get_client
from .._span import start_span
from .._trace import attach, detach, extract
from ._common import mark_status, server_span_name, target_from_path


class GologASGIMiddleware:
    """Pure ASGI middleware creating a SERVER span per HTTP request."""

    def __init__(self, app: Any, client: Optional[Client] = None) -> None:
        self.app = app
        self._client = client

    async def __call__(
        self,
        scope: Dict[str, Any],
        receive: Callable[[], Awaitable[Any]],
        send: Callable[[Any], Awaitable[None]],
    ) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        client = self._client if self._client is not None else get_client()
        if client is None or not client.enabled:
            await self.app(scope, receive, send)
            return

        method = str(scope.get("method", "GET")).upper()
        path = scope.get("path") or "/"
        query = scope.get("query_string") or b""
        target = target_from_path(
            path, query.decode("latin-1") if query else ""
        )
        parent = extract(scope.get("headers") or [])
        span = start_span(
            server_span_name(method, path), kind="SERVER", client=client, parent=parent
        )
        span.set_attribute("http.method", method)
        span.set_attribute("http.target", target)
        token = attach(span.context())
        status_holder: Dict[str, int] = {}

        async def send_wrapper(message: Any) -> None:
            if isinstance(message, dict) and message.get("type") == "http.response.start":
                try:
                    status_holder["status"] = int(message.get("status") or 0)
                    # ASGI says headers is a list of pairs, but some servers
                    # hand us an immutable tuple; rebuild instead of mutating.
                    headers: List[Any] = list(message.get("headers") or [])
                    headers.append((b"x-trace-id", span.trace_id.encode("ascii")))
                    message["headers"] = headers
                except Exception:  # pragma: no cover - defensive
                    pass
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except BaseException as exc:
            try:
                span.record_exception(exc)
            except Exception:  # pragma: no cover - defensive
                pass
            raise
        finally:
            try:
                if "status" in status_holder:
                    mark_status(span, status_holder["status"])
                route = scope.get("route")
                template = getattr(route, "path", None)
                if template:
                    span.set_attribute("http.route", template)
                    span.update_name(server_span_name(method, template))
            except Exception:  # pragma: no cover - defensive
                pass
            detach(token)
            span.end()
