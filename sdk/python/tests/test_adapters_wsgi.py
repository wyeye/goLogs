"""Generic WSGI adapter tests (no framework: a plain PEP-3333 app)."""

from __future__ import annotations

import contextlib
import json
import logging

import pytest

werkzeug_test = pytest.importorskip("werkzeug.test")

import golog
from golog._sender import Hooks
from golog.contrib.wsgi import GologWSGIMiddleware

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID = "00f067aa0ba902b7"


@contextlib.contextmanager
def captured(client):
    handler = golog.Handler(level=logging.INFO, client=client)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        yield handler
    finally:
        root.removeHandler(handler)
        handler.close()


def _documents(post_hook):
    return [json.loads(call["body"].decode("utf-8")) for call in post_hook.calls]


def _spans(post_hook):
    spans = []
    for document in _documents(post_hook):
        spans.extend(document.get("spans", []))
    return spans


def _logs(post_hook):
    records = []
    for document in _documents(post_hook):
        records.extend(document.get("logs", []))
    return records


LOG = logging.getLogger("golog.wsgi.test")


def plain_app(environ, start_response):
    LOG.warning("inside the wsgi app")
    body = b'{"ok": true}'
    start_response("200 OK", [("Content-Type", "application/json")])
    return [body]


@pytest.fixture
def wsgi_setup(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)
    return client, post_hook


def test_view_logs_carry_the_server_span(wsgi_setup):
    client, post_hook = wsgi_setup
    app = GologWSGIMiddleware(plain_app, client=client)
    traceparent = "00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID)
    with captured(client):
        response = werkzeug_test.Client(app).get(
            "/items/7?x=2", headers={"traceparent": traceparent}
        )
    # WSGI servers consume the response body; the span ends when the body is
    # exhausted (or closed).
    assert response.get_data() == b'{"ok": true}'
    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == TRACE_ID
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    assert span["name"] == "GET /items/7"
    assert span["kind"] == "SERVER"
    assert span["trace_id"] == TRACE_ID
    assert span["parent_span_id"] == PARENT_SPAN_ID
    assert span["attrs"] == {
        "http.method": "GET",
        "http.target": "/items/7",
        "http.route": "/items/7",
        "http.status_code": 200,
    }

    record = [r for r in _logs(post_hook) if r.get("msg") == "inside the wsgi app"][0]
    assert record["trace_id"] == TRACE_ID
    assert record["span_id"] == span["span_id"]
    assert golog.current_context() is None, "the context must be detached again"


def test_route_func_keeps_span_names_low_cardinality(wsgi_setup):
    client, post_hook = wsgi_setup
    app = GologWSGIMiddleware(
        plain_app, client=client, route_func=lambda environ: "/items/{id}"
    )
    with captured(client):
        response = werkzeug_test.Client(app).get("/items/12345")
        response.get_data()
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /items/{id}"
    assert span["attrs"]["http.target"] == "/items/12345"
    assert span["attrs"]["http.route"] == "/items/{id}"


def test_streaming_body_is_covered_by_the_span(wsgi_setup):
    client, post_hook = wsgi_setup

    def streaming_app(environ, start_response):
        def generate():
            for chunk in (b"a", b"b", b"c"):
                yield chunk

        start_response("201 Created", [("Content-Type", "text/plain")])
        return generate()

    app = GologWSGIMiddleware(streaming_app, client=client)
    with captured(client):
        response = werkzeug_test.Client(app).get("/stream")
    assert response.status_code == 201
    assert response.get_data() == b"abc"
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["attrs"]["http.status_code"] == 201
    assert span["name"] == "GET /stream"


def test_application_exception_marks_the_span_error(wsgi_setup):
    client, post_hook = wsgi_setup

    def failing_app(environ, start_response):
        raise RuntimeError("wsgi boom")

    app = GologWSGIMiddleware(failing_app, client=client)
    with pytest.raises(RuntimeError):
        werkzeug_test.Client(app).get("/boom")
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["status_message"] == "wsgi boom"
    assert golog.current_context() is None


def test_middleware_without_client_is_transparent(post_hook):
    golog.set_client(None)
    app = GologWSGIMiddleware(plain_app)
    response = werkzeug_test.Client(app).get("/items/1")
    assert response.status_code == 200
    assert response.headers.get("X-Trace-Id") is None
    assert post_hook.calls == []


def test_iter_failure_finishes_span_and_detaches(wsgi_setup):
    """M21: iter(body) raising a non-TypeError must not leak span/context."""
    client, post_hook = wsgi_setup

    class BadIterable:
        def __iter__(self):
            raise RuntimeError("iter boom")

    def app(environ, start_response):
        start_response("200 OK", [("Content-Type", "text/plain")])
        return BadIterable()

    middleware = GologWSGIMiddleware(app, client=client)
    environ = werkzeug_test.EnvironBuilder(path="/bad-iter").get_environ()
    with pytest.raises(RuntimeError):
        middleware(environ, lambda status, headers, exc_info=None: None)
    assert golog.current_context() is None
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["status_message"] == "iter boom"
