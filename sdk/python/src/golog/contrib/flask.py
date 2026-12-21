"""Flask adapter: SERVER spans for every request.

Usage::

    from golog.contrib.flask import GologFlask
    GologFlask(app)                 # or GologFlask().init_app(app)

    # or: init_app(app) ?

The adapter uses ``before_request``/``after_request``/``teardown_request``: the
SERVER span is attached to the :mod:`contextvars` context in
``before_request`` (so ``logging`` records emitted inside the view carry
``trace_id``/``span_id``), detached in ``teardown_request`` and ended there too
(also when the view raised).
"""

from __future__ import annotations

from typing import Any, Optional

from .._client import Client, get_client
from .._span import Span
from .._trace import TRACE_ID_HEADER, attach, detach
from ._common import mark_status, start_server_span, target_from_path

#: ``flask.g`` key of the request's SERVER span.
_KEY = "_golog_span"
#: ``flask.g`` key of the ``contextvars`` token returned by ``attach``.
_TOKEN_KEY = "_golog_span_token"


def _route_template() -> str:
    try:
        from flask import request
    except ImportError:  # pragma: no cover - flask is imported by the adapter
        return "/"
    rule = getattr(request, "url_rule", None)
    template = getattr(rule, "rule", None)
    if template:
        return template
    if getattr(request, "url_rule", None) is not None:
        return getattr(request.url_rule, "rule", "/") or "/"
    return "<unmatched>"


class GologFlask:
    """Flask extension creating a SERVER span per request."""

    def __init__(self, app: Any = None, client: Optional[Client] = None) -> None:
        self._client = client
        self.app = app
        if app is not None:
            self.init_app(app)

    def init_app(self, app: Any) -> None:
        self.app = app
        extensions = getattr(app, "extensions", None)
        if isinstance(extensions, dict):
            existing = extensions.get("golog")
            if existing is not None:
                if self._client is not None:
                    existing._client = self._client
                return
            extensions["golog"] = self
        app.before_request(self._before_request)
        app.after_request(self._after_request)
        app.teardown_request(self._teardown_request)

    def _client_for_request(self) -> Optional[Client]:
        client = self._client
        if client is None:
            client = get_client()
        if client is None or not client.enabled:
            return None
        return client

    def _before_request(self) -> None:
        from flask import g, request

        client = self._client_for_request()
        if client is None:
            return None
        try:
            route = _route_template()
            query = request.query_string.decode("latin-1") if request.query_string else ""
            target = target_from_path(request.path or "/", query)
            span = start_server_span(
                client, request.headers, request.method, route, target
            )
            if route and route != "<unmatched>":
                span.set_attribute("http.route", route)
            # Make the span current for the whole request so log records written
            # in the view (and any thread that copies the context) carry its
            # trace/span ids. The token is reset in ``teardown_request``.
            token = attach(span.context())
            setattr(g, _KEY, span)
            setattr(g, _TOKEN_KEY, token)
        except Exception:  # pragma: no cover - adapters must never break requests
            pass
        return None

    def _after_request(self, response: Any) -> Any:
        from flask import g

        span = getattr(g, _KEY, None)
        if span is not None:
            try:
                mark_status(span, getattr(response, "status_code", 0))
                response.headers[TRACE_ID_HEADER] = span.trace_id
            except Exception:  # pragma: no cover - defensive
                pass
        return response

    def _teardown_request(self, exc: Any) -> None:
        from flask import g

        span: Optional[Span] = getattr(g, _KEY, None)
        token = getattr(g, _TOKEN_KEY, None)
        setattr(g, _KEY, None)
        setattr(g, _TOKEN_KEY, None)
        try:
            if exc is not None and span is not None:
                span.record_exception(exc)
        except Exception:  # pragma: no cover - defensive
            pass
        try:
            if token is not None:
                detach(token)
        except Exception:  # pragma: no cover - defensive
            pass
        if span is None:
            return None
        try:
            span.end()
        except Exception:  # pragma: no cover - defensive
            pass
        return None


def init_app(app: Any, client: Optional[Client] = None) -> GologFlask:
    """Convenience wrapper: ``init_app(app)`` returns the extension."""
    extension = GologFlask(app=app, client=client)
    return extension
