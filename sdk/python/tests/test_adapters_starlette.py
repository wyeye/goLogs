"""Starlette / FastAPI ASGI middleware tests."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging

import pytest

fastapi = pytest.importorskip("fastapi")
starlette = pytest.importorskip("starlette")

from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from starlette.applications import Starlette  # noqa: E402
from starlette.responses import PlainTextResponse  # noqa: E402
from starlette.routing import Route  # noqa: E402

import golog  # noqa: E402
from golog._sender import Hooks  # noqa: E402
from golog.contrib.starlette import GologASGIMiddleware  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID = "00f067aa0ba902b7"


@contextlib.contextmanager
def captured(client):
    """Attach a golog handler to the root logger for the duration of a test."""
    handler = golog.Handler(level=logging.INFO, client=client)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        yield handler
    finally:
        root.removeHandler(handler)
        handler.close()


def _logs(post_hook):
    records = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        records.extend(document.get("logs", []))
    return records


def _spans(post_hook):
    spans = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        spans.extend(document.get("spans", []))
    return spans


@pytest.fixture
def fastapi_setup(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)
    app = FastAPI()

    @app.get("/items/{item_id}")
    def item(item_id: int):
        logging.getLogger("golog.fastapi.test").warning("priced item")
        return {"id": item_id}

    @app.get("/boom")
    def boom():
        raise RuntimeError("boom")

    app.add_middleware(GologASGIMiddleware, client=client)
    return TestClient(app, raise_server_exceptions=False), client, post_hook


def test_route_template_span_and_propagation(fastapi_setup):
    test_client, client, post_hook = fastapi_setup
    traceparent = "00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID)
    response = test_client.get("/items/42", headers={"traceparent": traceparent})
    assert response.status_code == 200
    assert response.headers["x-trace-id"] == TRACE_ID
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /items/{item_id}"
    assert span["kind"] == "SERVER"
    assert span["trace_id"] == TRACE_ID
    assert span["parent_span_id"] == PARENT_SPAN_ID
    assert span["attrs"] == {
        "http.method": "GET",
        "http.target": "/items/42",
        "http.route": "/items/{item_id}",
        "http.status_code": 200,
    }


def test_unsampled_inbound_still_sets_trace_header(fastapi_setup):
    test_client, client, post_hook = fastapi_setup
    traceparent = "00-%s-%s-00" % (TRACE_ID, PARENT_SPAN_ID)
    response = test_client.get("/items/1", headers={"traceparent": traceparent})
    assert response.status_code == 200
    assert response.headers["x-trace-id"] == TRACE_ID
    assert client.flush(2.0)
    assert _spans(post_hook) == []


def test_server_error_marks_span_error(fastapi_setup):
    test_client, client, post_hook = fastapi_setup
    response = test_client.get("/boom")
    assert response.status_code == 500
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /boom"
    assert span["status"] == "ERROR"
    assert span["status_message"] == "boom"


def test_unmatched_route_uses_raw_path(fastapi_setup):
    test_client, client, post_hook = fastapi_setup
    response = test_client.get("/nope/123")
    assert response.status_code == 404
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /nope/123"
    assert span["attrs"]["http.status_code"] == 404


def test_starlette_app_and_lifespan_passthrough(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    async def homepage(request):
        return PlainTextResponse("home")

    app = Starlette(routes=[Route("/", homepage)])
    app = GologASGIMiddleware(app, client=client)
    # The lifespan scope must be passed through untouched.
    with TestClient(app) as test_client:
        response = test_client.get("/")
    assert response.status_code == 200
    assert response.headers["x-trace-id"]
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /"
    assert span["attrs"]["http.status_code"] == 200


def test_fastapi_endpoint_logs_carry_the_server_span(fastapi_setup):
    """Logs of a FastAPI endpoint must run inside the SERVER span context."""
    test_client, client, post_hook = fastapi_setup
    traceparent = "00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID)
    with captured(client):
        response = test_client.get("/items/7", headers={"traceparent": traceparent})
    assert response.status_code == 200
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    record = [r for r in _logs(post_hook) if r.get("msg") == "priced item"][0]
    assert record["trace_id"] == TRACE_ID
    assert record["span_id"] == span["span_id"]
    assert golog.current_context() is None


def test_plain_asgi_app_logs_carry_the_server_span(make_client, post_hook):
    """A bare Starlette (ASGI) app is instrumented the same way."""
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    async def handler(request):
        logging.getLogger("golog.asgi.test").warning("inside the asgi app")
        return PlainTextResponse("home")

    app = GologASGIMiddleware(Starlette(routes=[Route("/home", handler)]), client=client)
    with captured(client):
        response = TestClient(app).get("/home")
    assert response.status_code == 200
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    record = [r for r in _logs(post_hook) if r.get("msg") == "inside the asgi app"][0]
    assert record["span_id"] == span["span_id"]
    assert record["trace_id"] == span["trace_id"]
    assert golog.current_context() is None


def test_middleware_without_client(post_hook):
    golog.set_client(None)
    app = FastAPI()

    @app.get("/plain")
    def plain():
        return {"ok": True}

    app.add_middleware(GologASGIMiddleware)
    response = TestClient(app).get("/plain")
    assert response.status_code == 200
    assert post_hook.calls == []


def test_immutable_tuple_headers_still_get_trace_id(make_client, post_hook):
    """LOW: a tuple header list must be rebuilt, not silently skipped."""
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    async def app(scope, receive, send):
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": ((b"content-type", b"text/plain"),),
            }
        )
        await send({"type": "http.response.body", "body": b"ok"})

    middleware = GologASGIMiddleware(app, client=client)
    sent = []

    async def receive():
        return {"type": "http.request"}

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "method": "GET", "path": "/tuple", "headers": []}
    asyncio.run(middleware(scope, receive, send))
    headers = sent[0]["headers"]
    trace_headers = [
        value for name, value in headers if name.lower() == b"x-trace-id"
    ]
    assert len(trace_headers) == 1
    assert len(trace_headers[0]) == 32
    assert client.flush(2.0)
