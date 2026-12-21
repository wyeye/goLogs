"""Generic WSGI adapter: a SERVER span (and a current tracing context) for any
WSGI application, without depending on a framework.

Usage::

    from golog.contrib.wsgi import GologWSGIMiddleware

    application = GologWSGIMiddleware(application)          # client: golog.get()
    # or, with an explicit span route (low cardinality names):
    application = GologWSGIMiddleware(application, route_func=route)

It extracts the inbound ``traceparent``, starts a SERVER span named
``"<METHOD> <route>"`` (the route defaults to the request path; pass
``route_func`` to map a request to a template), makes it current for the
duration of the request (including the response body iteration, so the span
covers streaming responses) so ``logging`` records carry ``trace_id``/
``span_id``, sets the ``X-Trace-Id`` response header and records
``http.method``/``http.target``/``http.status_code``.

The middleware never raises on its own account: failures while tracing are
swallowed and the application's response is passed through unchanged.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from .._client import Client, get_client
from .._span import Span
from .._trace import TRACE_ID_HEADER, attach, detach
from ._common import mark_status, start_server_span, target_from_path

RouteFunc = Callable[[Dict[str, Any]], Optional[str]]


def _path(environ: Dict[str, Any]) -> str:
    script = environ.get("SCRIPT_NAME") or ""
    path = environ.get("PATH_INFO") or ""
    return (script + path) or "/"


def _headers(environ: Dict[str, Any]) -> list:
    """Return the request headers as ``(name, value)`` WSGI-style pairs."""
    pairs = []
    for key, value in environ.items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        if key.startswith("HTTP_"):
            pairs.append((key[5:].replace("_", "-").lower(), value))
    return pairs


class _Body:
    """Wraps the WSGI application iterable and finishes the span when done."""

    def __init__(self, iterable: Any, finish: Callable[..., None]) -> None:
        self._iterable = iterable
        self._finish = finish
        self._closed = False
        try:
            self._iterator = iter(iterable)
        except TypeError:  # pragma: no cover - apps always return an iterable
            self._iterator = iter(())
        except BaseException as exc:
            # iter() itself failed: no one will consume/close this body, so the
            # span/context would leak without finishing it here.
            self._closed = True
            self._finish(exc)
            raise

    def __iter__(self) -> "_Body":
        return self

    def __next__(self) -> Any:
        try:
            return next(self._iterator)
        except StopIteration:
            self._done()
            raise
        except BaseException as exc:
            self._done(exc)
            raise

    def close(self) -> None:
        try:
            close = getattr(self._iterable, "close", None)
            if callable(close):
                close()
        finally:
            self._done()

    def _done(self, exc: Optional[BaseException] = None) -> None:
        if self._closed:
            return
        self._closed = True
        self._finish(exc)


class GologWSGIMiddleware:
    """WSGI middleware creating one SERVER span per HTTP request."""

    def __init__(
        self,
        app: Any,
        client: Optional[Client] = None,
        route_func: Optional[RouteFunc] = None,
    ) -> None:
        self.app = app
        self._client = client
        self.route_func = route_func

    # ------------------------------------------------------------------ WSGI
    def __call__(self, environ: Dict[str, Any], start_response: Callable[..., Any]) -> Any:
        client = self._client if self._client is not None else get_client()
        if client is None or not client.enabled:
            return self.app(environ, start_response)

        method = str(environ.get("REQUEST_METHOD") or "GET").upper()
        path = _path(environ)
        target = target_from_path(path, environ.get("QUERY_STRING") or "")
        route = self._route(environ) or path

        span: Optional[Span] = None
        token = None
        try:
            span = start_server_span(client, _headers(environ), method, route, target)
            span.set_attribute("http.route", route)
            token = attach(span.context())
        except Exception:  # pragma: no cover - adapters must never break requests
            span = None
            token = None

        status: Dict[str, int] = {}

        def finish(exc: Optional[BaseException] = None) -> None:
            if span is not None:
                try:
                    if exc is not None:
                        span.record_exception(exc)
                    if "code" in status:
                        mark_status(span, status["code"])
                except Exception:  # pragma: no cover - defensive
                    pass
                try:
                    span.end()
                except Exception:  # pragma: no cover - defensive
                    pass
            if token is not None:
                try:
                    detach(token)
                except Exception:  # pragma: no cover - defensive
                    pass

        def start(status_line: str, headers: Any, exc_info: Any = None) -> Any:
            if span is not None:
                try:
                    status["code"] = int(str(status_line).split(" ", 1)[0])
                    headers = list(headers or [])
                    headers.append((TRACE_ID_HEADER, span.trace_id))
                except Exception:  # pragma: no cover - defensive
                    pass
            if exc_info is not None:
                return start_response(status_line, headers, exc_info)
            return start_response(status_line, headers)

        try:
            body = self.app(environ, start)
        except BaseException as exc:
            finish(exc)
            raise
        if span is None:
            return body
        return _Body(body, finish)

    def _route(self, environ: Dict[str, Any]) -> Optional[str]:
        func = self.route_func
        if func is None:
            return None
        try:
            route = func(environ)
        except Exception:  # pragma: no cover - defensive
            return None
        if route:
            return str(route)
        return None


def middleware(
    app: Any, client: Optional[Client] = None, route_func: Optional[RouteFunc] = None
) -> GologWSGIMiddleware:
    """Convenience wrapper returning :class:`GologWSGIMiddleware`."""
    return GologWSGIMiddleware(app, client=client, route_func=route_func)


__all__ = ["GologWSGIMiddleware", "RouteFunc", "middleware"]
