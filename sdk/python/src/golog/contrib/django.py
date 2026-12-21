"""Django adapter: ``GologMiddleware`` for sync and async request handlers.

Add ``"golog.contrib.django.GologMiddleware"`` to ``settings.MIDDLEWARE``
(usually first).  The route template comes from
``request.resolver_match.route``; the span is named ``"<METHOD> <route>"``.
"""

from __future__ import annotations

import inspect
from typing import Any, Optional

from .._client import Client, get_client
from .._span import Span
from .._trace import TRACE_ID_HEADER, attach, detach
from ._common import mark_status, start_server_span, target_from_path


def _route_template(request: Any) -> str:
    match = getattr(request, "resolver_match", None)
    route = getattr(match, "route", None)
    if route:
        return route if route.startswith("/") else "/" + route
    return "<unmatched>"


def _target(request: Any) -> str:
    path = getattr(request, "path", "") or "/"
    query = getattr(request, "META", {}).get("QUERY_STRING", "") or ""
    return target_from_path(path, query)


class GologMiddleware:
    """Django middleware creating a SERVER span per request."""

    sync_capable = True
    async_capable = True

    def __init__(self, get_response: Any) -> None:
        self.get_response = get_response
        self._async_mode = inspect.iscoroutinefunction(get_response)
        if self._async_mode:
            # Django decides between sync/async middleware with
            # asgiref.sync.iscoroutinefunction(); __call__ itself stays sync
            # (it returns the coroutine from _acall), so mark the instance.
            try:
                from asgiref.sync import markcoroutinefunction
            except ImportError:  # pragma: no cover - very old Django/asgiref
                pass
            else:
                markcoroutinefunction(self)

    def __call__(self, request: Any) -> Any:
        if self._async_mode:
            return self._acall(request)
        return self._call(request)

    # ------------------------------------------------------------------ sync
    def _call(self, request: Any) -> Any:
        client = self._client()
        if client is None:
            return self.get_response(request)
        span: Optional[Span] = None
        token = None
        try:
            try:
                span = self._start(client, request)
                # Make the span current for the view (and everything it calls),
                # so log records carry trace_id/span_id.
                token = attach(span.context())
            except Exception:  # pragma: no cover - defensive
                span = None
                token = None
            try:
                response = self.get_response(request)
            except BaseException as exc:
                if span is not None:
                    try:
                        span.record_exception(exc)
                    except Exception:  # pragma: no cover - defensive
                        pass
                raise
            if span is not None:
                try:
                    mark_status(span, getattr(response, "status_code", 0))
                    response[TRACE_ID_HEADER] = span.trace_id
                except Exception:  # pragma: no cover - defensive
                    pass
            return response
        finally:
            if span is not None:
                try:
                    self._update_name(span, request)
                except Exception:  # pragma: no cover - defensive
                    pass
                try:
                    span.end()
                except Exception:  # pragma: no cover - defensive
                    pass
            self._detach(token)

    # ----------------------------------------------------------------- async
    async def _acall(self, request: Any) -> Any:
        client = self._client()
        if client is None:
            return await self.get_response(request)
        span: Optional[Span] = None
        token = None
        try:
            try:
                span = self._start(client, request)
                # The token is reset in the ASGI task that runs the view, so log
                # records of the view and of awaited coroutines see the span.
                token = attach(span.context())
            except Exception:  # pragma: no cover - defensive
                span = None
                token = None
            try:
                response = await self.get_response(request)
            except BaseException as exc:
                if span is not None:
                    try:
                        span.record_exception(exc)
                    except Exception:  # pragma: no cover - defensive
                        pass
                raise
            if span is not None:
                try:
                    mark_status(span, getattr(response, "status_code", 0))
                    response[TRACE_ID_HEADER] = span.trace_id
                except Exception:  # pragma: no cover - defensive
                    pass
            return response
        finally:
            if span is not None:
                try:
                    self._update_name(span, request)
                except Exception:  # pragma: no cover - defensive
                    pass
                try:
                    span.end()
                except Exception:  # pragma: no cover - defensive
                    pass
            self._detach(token)

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _detach(token: Any) -> None:
        if token is None:
            return
        try:
            detach(token)
        except Exception:  # pragma: no cover - defensive
            pass

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _client() -> Optional[Client]:
        client = get_client()
        if client is None or not client.enabled:
            return None
        return client

    @staticmethod
    def _start(client: Client, request: Any) -> Span:
        return start_server_span(
            client,
            getattr(request, "headers", {}),
            getattr(request, "method", "GET"),
            _route_template(request),
            _target(request),
        )

    @staticmethod
    def _update_name(span: Span, request: Any) -> None:
        """Rename the span once URL resolution has happened (in the view)."""
        route = _route_template(request)
        if not route or route == "<unmatched>":
            return
        method = str(getattr(request, "method", "GET") or "GET").upper()
        span.set_attribute("http.route", route)
        span.update_name("%s %s" % (method, route))
