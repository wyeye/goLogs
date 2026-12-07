"""Outgoing HTTP instrumentation and end-to-end propagation tests."""

from __future__ import annotations

import json
import threading
import pytest

flask = pytest.importorskip("flask")
requests = pytest.importorskip("requests")
httpx = pytest.importorskip("httpx")
aiohttp = pytest.importorskip("aiohttp")

import golog  # noqa: E402
from golog._sender import Hooks  # noqa: E402
from golog.contrib import httpx as golog_httpx  # noqa: E402
from golog.contrib import requests as golog_requests  # noqa: E402
from golog.contrib.aiohttp import trace_config as aiohttp_trace_config  # noqa: E402
from golog.contrib.flask import GologFlask  # noqa: E402



def _spans(post_hook):
    spans = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        spans.extend(document.get("spans", []))
    return spans


@pytest.fixture(autouse=True)
def restore_instrumentation():
    yield
    golog_requests.uninstrument()
    golog_httpx.uninstrument()


@pytest.fixture
def live_server(make_client, post_hook):
    from werkzeug.serving import make_server

    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    app = flask.Flask("golog-live-test")
    app.config["PROPAGATE_EXCEPTIONS"] = False

    @app.route("/items/<int:item_id>")
    def item(item_id):
        return {"id": item_id}

    GologFlask(app, client=client)
    server = make_server("127.0.0.1", 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield {
            "url": "http://127.0.0.1:%d" % server.server_port,
            "client": client,
            "post_hook": post_hook,
        }
    finally:
        server.shutdown()
        server.server_close()


def _client_and_server_spans(post_hook):
    spans = _spans(post_hook)
    client_spans = [span for span in spans if span.get("kind") == "CLIENT"]
    server_spans = [span for span in spans if span.get("kind") == "SERVER"]
    return client_spans, server_spans


def test_requests_instrumentation_and_propagation(live_server):
    golog_requests.instrument()
    golog_requests.instrument()  # idempotent
    client = live_server["client"]
    post_hook = live_server["post_hook"]

    with golog.start_span("call", client=client) as parent:
        response = requests.get(live_server["url"] + "/items/5?q=1", timeout=5)
    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == parent.trace_id
    assert client.flush(3.0)

    client_spans, server_spans = _client_and_server_spans(post_hook)
    assert len(client_spans) == 1
    assert len(server_spans) == 1
    client_span = client_spans[0]
    server_span = server_spans[0]
    assert client_span["name"] == "GET /items/5"
    assert client_span["attrs"]["http.method"] == "GET"
    assert client_span["attrs"]["http.target"] == "/items/5"
    assert client_span["attrs"]["http.status_code"] == 200
    assert client_span["parent_span_id"] == parent.span_id
    assert server_span["name"] == "GET /items/<int:item_id>"
    assert server_span["trace_id"] == parent.trace_id
    assert server_span["parent_span_id"] == client_span["span_id"]


def test_requests_error_marks_client_span(live_server):
    golog_requests.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    with pytest.raises(requests.exceptions.ConnectionError):
        requests.get("http://127.0.0.1:1/never", timeout=0.5)
    assert client.flush(2.0)
    client_spans, _ = _client_and_server_spans(post_hook)
    assert client_spans[0]["status"] == "ERROR"
    assert "ConnectionError" in client_spans[0]["attrs"]["error.type"]


def test_requests_without_client_is_untouched(live_server):
    golog_requests.instrument()
    golog.set_client(None)
    response = requests.get(live_server["url"] + "/items/1", timeout=5)
    assert response.status_code == 200
    assert live_server["post_hook"].calls == []


def test_httpx_instrumentation_and_propagation(live_server):
    golog_httpx.instrument()
    golog_httpx.instrument()  # idempotent
    client = live_server["client"]
    post_hook = live_server["post_hook"]

    with golog.start_span("call", client=client):
        with httpx.Client(timeout=5.0, trust_env=False) as http_client:
            response = http_client.get(live_server["url"] + "/items/9")
    assert response.status_code == 200
    assert client.flush(3.0)
    client_spans, server_spans = _client_and_server_spans(post_hook)
    assert len(client_spans) == 1
    assert len(server_spans) == 1
    assert client_spans[0]["attrs"]["http.status_code"] == 200
    assert server_spans[0]["parent_span_id"] == client_spans[0]["span_id"]
    assert server_spans[0]["trace_id"] == client_spans[0]["trace_id"]


@pytest.mark.asyncio
async def test_httpx_async_instrumentation(live_server):
    golog_httpx.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]

    with golog.start_span("call", client=client):
        async with httpx.AsyncClient(timeout=5.0, trust_env=False) as http_client:
            response = await http_client.get(live_server["url"] + "/items/3")
    assert response.status_code == 200
    assert client.flush(3.0)
    client_spans, server_spans = _client_and_server_spans(post_hook)
    assert len(client_spans) == 1
    assert len(server_spans) == 1
    assert server_spans[0]["parent_span_id"] == client_spans[0]["span_id"]


@pytest.mark.asyncio
async def test_aiohttp_trace_config(live_server):
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    trace_config = aiohttp_trace_config()

    with golog.start_span("call", client=client) as parent:
        async with aiohttp.ClientSession(trace_configs=[trace_config], trust_env=False) as session:
            async with session.get(live_server["url"] + "/items/11") as response:
                assert response.status == 200
    assert client.flush(3.0)
    client_spans, server_spans = _client_and_server_spans(post_hook)
    assert len(client_spans) == 1
    assert len(server_spans) == 1
    assert client_spans[0]["attrs"]["http.method"] == "GET"
    assert client_spans[0]["attrs"]["http.status_code"] == 200
    assert client_spans[0]["parent_span_id"] == parent.span_id
    assert server_spans[0]["parent_span_id"] == client_spans[0]["span_id"]
    assert server_spans[0]["trace_id"] == parent.trace_id


# ---------------------------------------------------------------- error messages
# The outbound adapters must not persist the exception text verbatim: transport
# errors embed the request URL, including ?token=... (R3-003 residual).

def _all_span_json(post_hook):
    return json.dumps(_spans(post_hook))


def test_sanitize_message_strips_url_query_fragment_and_password():
    from golog.contrib._common import sanitize_message

    message = (
        "GET http://user:hunter2@example.test:8080/p?token=SECRET#frag failed; "
        "retry /p?token=SECRET failed"
    )
    clean = sanitize_message(message)
    assert "SECRET" not in clean
    assert "hunter2" not in clean
    assert "frag" not in clean
    assert "http://user@example.test:8080/p" in clean
    assert "retry /p failed" in clean
    # Ordinary errors and non-URL slashes are untouched.
    assert sanitize_message("boom") == "boom"
    assert sanitize_message("a/b?not-a-url") == "a/b?not-a-url"


def test_requests_transport_error_message_drops_query_secret(live_server):
    golog_requests.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    secret = "SECRET_REQUESTS_TOKEN"
    with pytest.raises(requests.exceptions.ConnectionError):
        requests.get(
            "http://127.0.0.1:1/never?access_token=%s&x=1" % secret, timeout=0.5
        )
    assert client.flush(2.0)
    assert secret not in _all_span_json(post_hook)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert client_spans[0]["status"] == "ERROR"
    assert "ConnectionError" in attrs["error.type"]
    assert "/never" in attrs["error.message"]
    assert "?" not in attrs["error.message"]


def test_httpx_transport_error_message_drops_query_secret(live_server):
    class FailingTransport(httpx.BaseTransport):
        def handle_request(self, request):
            raise httpx.ConnectError("connection to %s failed" % request.url)

    golog_httpx.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    secret = "SECRET_HTTPX_TOKEN"
    with httpx.Client(transport=FailingTransport(), trust_env=False) as http_client:
        with pytest.raises(httpx.ConnectError):
            http_client.get("http://example.test/p?token=%s" % secret)
    assert client.flush(2.0)
    assert secret not in _all_span_json(post_hook)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert client_spans[0]["status"] == "ERROR"
    assert "ConnectError" in attrs["error.type"]
    assert "http://example.test/p" in attrs["error.message"]
    assert secret not in attrs["error.message"]


@pytest.mark.asyncio
async def test_aiohttp_exception_message_drops_query_secret(make_client, post_hook):
    import types

    from golog.contrib import aiohttp as golog_aiohttp

    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)
    secret = "SECRET_AIOHTTP_TOKEN"
    span = golog.start_span("GET /p", kind="CLIENT", client=client)
    ctx = types.SimpleNamespace(golog_span=span)
    params = types.SimpleNamespace(
        exception=RuntimeError("GET http://example.test/p?token=%s failed" % secret)
    )
    await golog_aiohttp._on_request_exception(None, ctx, params, client)
    assert client.flush(2.0)
    assert secret not in _all_span_json(post_hook)
    spans = _spans(post_hook)
    attrs = spans[0]["attrs"]
    assert spans[0]["status"] == "ERROR"
    assert "RuntimeError" in attrs["error.type"]
    assert "http://example.test/p" in attrs["error.message"]
    assert secret not in attrs["error.message"]


@pytest.mark.asyncio
async def test_httpx_async_transport_error_message_drops_query_secret(live_server):
    class FailingAsyncTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            raise httpx.ConnectError("connection to %s failed" % request.url)

    golog_httpx.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    secret = "SECRET_HTTPX_ASYNC_TOKEN"
    async with httpx.AsyncClient(
        transport=FailingAsyncTransport(), trust_env=False
    ) as http_client:
        with pytest.raises(httpx.ConnectError):
            await http_client.get("http://example.test/p?token=%s" % secret)
    assert client.flush(2.0)
    assert secret not in _all_span_json(post_hook)


# ------------------------------------------------------------------ peer attrs
# CLIENT spans must record WHICH downstream host was called, host-only, so the
# console can report "downstream X did not report" (docs/protocol.md §3).

def test_peer_attributes_are_host_only():
    from golog.contrib._common import peer_attributes

    attrs = peer_attributes(
        "http://user:hunter2@Downstream.TEST:8443/orders/42?access_token=SECRET#f"
    )
    assert attrs == {"net.peer.name": "downstream.test", "net.peer.port": 8443}
    assert "user" not in attrs["net.peer.name"]
    assert "hunter2" not in attrs["net.peer.name"]
    assert ":" not in attrs["net.peer.name"]
    assert "?" not in attrs["net.peer.name"]

    ipv6 = peer_attributes("http://[2001:DB8::1]:9090/x")
    assert ipv6 == {"net.peer.name": "2001:db8::1", "net.peer.port": 9090}
    assert "[" not in ipv6["net.peer.name"] and "]" not in ipv6["net.peer.name"]

    assert peer_attributes("http://downstream.test/p") == {
        "net.peer.name": "downstream.test"
    }
    assert peer_attributes("http://downstream.test/p", peer_service="orders-api") == {
        "net.peer.name": "downstream.test",
        "peer.service": "orders-api",
    }
    assert peer_attributes("/relative?token=x") == {}


def _port_of(url):
    from urllib.parse import urlsplit

    return urlsplit(url).port


def test_requests_records_peer_attributes(live_server):
    golog_requests.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    with golog.start_span("call", client=client):
        assert requests.get(live_server["url"] + "/items/2?q=1", timeout=5).status_code == 200
    assert client.flush(3.0)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert attrs["net.peer.name"] == "127.0.0.1"
    assert attrs["net.peer.port"] == _port_of(live_server["url"])
    assert "?q=1" not in attrs["net.peer.name"]


def test_httpx_records_peer_attributes(live_server):
    golog_httpx.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    with golog.start_span("call", client=client):
        with httpx.Client(timeout=5.0, trust_env=False) as http_client:
            assert http_client.get(live_server["url"] + "/items/4").status_code == 200
    assert client.flush(3.0)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert attrs["net.peer.name"] == "127.0.0.1"
    assert attrs["net.peer.port"] == _port_of(live_server["url"])


@pytest.mark.asyncio
async def test_aiohttp_records_peer_attributes(live_server):
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    trace_config = aiohttp_trace_config()
    with golog.start_span("call", client=client):
        async with aiohttp.ClientSession(
            trace_configs=[trace_config], trust_env=False
        ) as session:
            async with session.get(live_server["url"] + "/items/6") as response:
                assert response.status == 200
    assert client.flush(3.0)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert attrs["net.peer.name"] == "127.0.0.1"
    assert attrs["net.peer.port"] == _port_of(live_server["url"])


def test_peer_service_override_is_recorded(live_server):
    golog_requests.instrument(peer_service="pricing-api")
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    with golog.start_span("call", client=client):
        assert requests.get(live_server["url"] + "/items/8", timeout=5).status_code == 200
    assert client.flush(3.0)
    client_spans, _ = _client_and_server_spans(post_hook)
    attrs = client_spans[0]["attrs"]
    assert attrs["peer.service"] == "pricing-api"
    assert attrs["net.peer.name"] == "127.0.0.1"


def test_requests_replaces_an_existing_traceparent(live_server):
    golog_requests.instrument()
    client = live_server["client"]
    post_hook = live_server["post_hook"]
    stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
    with golog.start_span("call", client=client) as parent:
        requests.get(
            live_server["url"] + "/items/10",
            headers={"traceparent": stale},
            timeout=5,
        )
    assert client.flush(3.0)
    client_spans, server_spans = _client_and_server_spans(post_hook)
    assert len(client_spans) == 1 and len(server_spans) == 1
    assert server_spans[0]["trace_id"] == parent.trace_id
    assert server_spans[0]["parent_span_id"] == client_spans[0]["span_id"]
