"""Flask adapter tests."""

from __future__ import annotations

import contextlib
import logging

import pytest

import golog
from golog._sender import Hooks

flask = pytest.importorskip("flask")

from golog.contrib.flask import GologFlask, init_app


@pytest.fixture
def flask_app(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)
    app = flask.Flask("golog-flask-test")
    app.config["PROPAGATE_EXCEPTIONS"] = False

    @app.route("/items/<int:item_id>")
    def item(item_id):
        return {"id": item_id}

    @app.route("/boom")
    def boom():
        raise RuntimeError("boom")

    extension = GologFlask(app, client=client)
    return app, client, extension, post_hook


def _spans(post_hook):
    import json

    spans = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        spans.extend(document.get("spans", []))
    return spans


def test_route_template_span_and_propagation(flask_app):
    app, client, _extension, post_hook = flask_app
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    parent_span_id = "00f067aa0ba902b7"
    headers = {"traceparent": "00-%s-%s-01" % (trace_id, parent_span_id)}
    response = app.test_client().get("/items/7", headers=headers)
    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == trace_id
    assert client.flush(2.0)
    spans = _spans(post_hook)
    assert len(spans) == 1
    span = spans[0]
    assert span["name"] == "GET /items/<int:item_id>"
    assert span["kind"] == "SERVER"
    assert span["trace_id"] == trace_id
    assert span["parent_span_id"] == parent_span_id
    assert span["attrs"] == {
        "http.method": "GET",
        "http.target": "/items/7",
        "http.route": "/items/<int:item_id>",
        "http.status_code": 200,
    }
    # Adapters report spans only; they log nothing themselves.
    assert all("logs" not in call for call in post_hook.documents())


def test_generates_new_trace_without_traceparent(flask_app):
    app, client, _extension, post_hook = flask_app
    response = app.test_client().get("/items/1?x=2")
    assert response.status_code == 200
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["trace_id"] == response.headers["X-Trace-Id"]
    assert "parent_span_id" not in span
    assert span["attrs"]["http.target"] == "/items/1"


def test_unmatched_route_is_low_cardinality(flask_app):
    app, client, _extension, post_hook = flask_app
    response = app.test_client().get("/missing/12345")
    assert response.status_code == 404
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET <unmatched>"
    assert span["attrs"]["http.status_code"] == 404


def test_server_error_marks_span_error(flask_app):
    app, client, _extension, post_hook = flask_app
    response = app.test_client().get("/boom")
    assert response.status_code == 500
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /boom"
    assert span["status"] == "ERROR"
    assert span["attrs"]["http.status_code"] == 500


def test_init_app_twice_does_not_duplicate(flask_app):
    app, client, _extension, post_hook = flask_app
    init_app(app, client=client)
    init_app(app, client=client)
    app.test_client().get("/items/1")
    assert client.flush(2.0)
    assert len(_spans(post_hook)) == 1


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
    import json

    records = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        records.extend(document.get("logs", []))
    return records


def test_view_logs_carry_the_server_span(flask_app):
    """The adapter must make the SERVER span current (docs/examples.md §5)."""
    app, client, _extension, post_hook = flask_app

    @app.route("/priced/<int:item_id>")
    def priced(item_id):
        logging.getLogger("golog.flask.test").warning(
            "priced item", extra={"item_id": item_id}
        )
        return {"id": item_id}

    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    parent_span_id = "00f067aa0ba902b7"
    headers = {"traceparent": "00-%s-%s-01" % (trace_id, parent_span_id)}
    with captured(client):
        response = app.test_client().get("/priced/9", headers=headers)
    assert response.status_code == 200
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    logs = [record for record in _logs(post_hook) if record.get("msg") == "priced item"]
    assert len(logs) == 1, _logs(post_hook)
    record = logs[0]
    assert record["trace_id"] == trace_id
    assert record["span_id"] == span["span_id"]
    assert record["fields"] == {"item_id": 9}


def test_view_logs_do_not_leak_outside_the_request(flask_app):
    app, client, _extension, post_hook = flask_app

    @app.route("/quiet")
    def quiet():
        logging.getLogger("golog.flask.test").warning("inside the view")
        return "ok"

    with captured(client):
        app.test_client().get("/quiet")
        logging.getLogger("golog.flask.test").warning("outside any request")
    assert client.flush(2.0)

    by_message = {record["msg"]: record for record in _logs(post_hook)}
    span = _spans(post_hook)[0]
    assert by_message["inside the view"]["span_id"] == span["span_id"]
    assert "trace_id" not in by_message["outside any request"]
    assert "span_id" not in by_message["outside any request"]
    assert golog.current_context() is None
