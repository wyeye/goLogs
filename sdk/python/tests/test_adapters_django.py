"""Django middleware tests (sync + async, no database needed)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from types import SimpleNamespace

import pytest

django = pytest.importorskip("django")
from django.conf import settings

if not settings.configured:
    settings.configure(
        DEBUG=False,
        SECRET_KEY="golog-test",
        ALLOWED_HOSTS=["*"],
        INSTALLED_APPS=[],
        DATABASES={},
        USE_TZ=True,
        DEFAULT_CHARSET="utf-8",
    )

import django as _django  # noqa: E402
from django.apps import apps as _django_apps  # noqa: E402

if not _django_apps.ready:
    _django.setup()

from django.http import HttpResponse  # noqa: E402
from django.test import RequestFactory  # noqa: E402

import golog  # noqa: E402
from golog._sender import Hooks  # noqa: E402
from golog.contrib.django import GologMiddleware  # noqa: E402

rf = RequestFactory()
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID = "00f067aa0ba902b7"


def _spans(post_hook):
    spans = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        spans.extend(document.get("spans", []))
    return spans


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


def _request(path="/items/1/", query="", route="items/<int:item_id>/", traceparent=None):
    request = rf.get(path + ("?" + query if query else ""))
    if traceparent:
        request.META["HTTP_TRACEPARENT"] = traceparent
    request.resolver_match = SimpleNamespace(route=route)
    return request


@pytest.fixture
def django_setup(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)
    return client, post_hook


def test_sync_middleware_creates_server_span(django_setup):
    client, post_hook = django_setup
    middleware = GologMiddleware(lambda request: HttpResponse("ok", status=200))
    response = middleware(_request(traceparent="00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID)))
    assert response.status_code == 200
    assert response["X-Trace-Id"] == TRACE_ID
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "GET /items/<int:item_id>/"
    assert span["kind"] == "SERVER"
    assert span["trace_id"] == TRACE_ID
    assert span["parent_span_id"] == PARENT_SPAN_ID
    assert span["attrs"] == {
        "http.method": "GET",
        "http.target": "/items/1/",
        "http.route": "/items/<int:item_id>/",
        "http.status_code": 200,
    }


def test_sync_middleware_target_drops_query(django_setup):
    client, post_hook = django_setup
    middleware = GologMiddleware(lambda request: HttpResponse("ok"))
    middleware(_request(query="a=1&b=2"))
    assert client.flush(2.0)
    assert _spans(post_hook)[0]["attrs"]["http.target"] == "/items/1/"


def test_sync_middleware_marks_5xx_error(django_setup):
    client, post_hook = django_setup
    middleware = GologMiddleware(lambda request: HttpResponse("bad", status=503))
    response = middleware(_request())
    assert response.status_code == 503
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["attrs"]["http.status_code"] == 503


def test_sync_middleware_records_exception(django_setup):
    client, post_hook = django_setup

    def failing(request):
        raise ValueError("view failed")

    middleware = GologMiddleware(failing)
    with pytest.raises(ValueError):
        middleware(_request())
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["status_message"] == "view failed"
    assert span["attrs"]["error.type"] == "ValueError"


def test_async_middleware(django_setup):
    client, post_hook = django_setup

    async def view(request):
        return HttpResponse("async-ok", status=201)

    middleware = GologMiddleware(view)
    request = _request(traceparent="00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID))
    response = asyncio.run(middleware(request))
    assert response.status_code == 201
    assert response["X-Trace-Id"] == TRACE_ID
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["attrs"]["http.status_code"] == 201
    assert span["trace_id"] == TRACE_ID
    assert span["parent_span_id"] == PARENT_SPAN_ID


def test_async_middleware_exception(django_setup):
    client, post_hook = django_setup

    async def view(request):
        raise RuntimeError("async boom")

    middleware = GologMiddleware(view)
    with pytest.raises(RuntimeError):
        asyncio.run(middleware(_request()))
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["status_message"] == "async boom"


def test_middleware_without_client_is_transparent(django_setup):
    _client, post_hook = django_setup
    golog.set_client(None)
    middleware = GologMiddleware(lambda request: HttpResponse("plain"))
    response = middleware(_request())
    assert response.status_code == 200
    assert client_flush_empty(post_hook)


def client_flush_empty(post_hook):
    return post_hook.calls == []


def test_sync_view_logs_carry_the_server_span(django_setup):
    """The middleware must make the SERVER span current for the view."""
    client, post_hook = django_setup

    def view(request):
        logging.getLogger("golog.django.test").warning("inside the sync view")
        return HttpResponse("ok")

    middleware = GologMiddleware(view)
    request = _request(traceparent="00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID))
    with captured(client):
        response = middleware(request)
    assert response["X-Trace-Id"] == TRACE_ID
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    record = [r for r in _logs(post_hook) if r.get("msg") == "inside the sync view"][0]
    assert record["trace_id"] == TRACE_ID
    assert record["span_id"] == span["span_id"]
    assert golog.current_context() is None, "the context must be detached again"


def test_async_view_logs_carry_the_server_span(django_setup):
    client, post_hook = django_setup

    async def view(request):
        logging.getLogger("golog.django.test").warning("inside the async view")
        return HttpResponse("ok")

    middleware = GologMiddleware(view)
    request = _request(traceparent="00-%s-%s-01" % (TRACE_ID, PARENT_SPAN_ID))
    with captured(client):
        response = asyncio.run(middleware(request))
    assert response["X-Trace-Id"] == TRACE_ID
    assert client.flush(2.0)

    span = _spans(post_hook)[0]
    record = [r for r in _logs(post_hook) if r.get("msg") == "inside the async view"][0]
    assert record["trace_id"] == TRACE_ID
    assert record["span_id"] == span["span_id"]
    assert golog.current_context() is None


def test_context_is_detached_when_the_view_raises(django_setup):
    client, post_hook = django_setup

    def failing(request):
        raise ValueError("view failed")

    middleware = GologMiddleware(failing)
    with pytest.raises(ValueError):
        middleware(_request())
    assert client.flush(2.0)
    assert _spans(post_hook)[0]["status"] == "ERROR"
    assert golog.current_context() is None


# ------------------------------------------------------- regressions (HI-22)
def test_span_is_renamed_after_url_resolution(django_setup):
    """The route is only known after get_response() ran URL resolution."""
    client, post_hook = django_setup

    def view(request):
        request.resolver_match = SimpleNamespace(route="items/<int:item_id>/")
        return HttpResponse("ok")

    middleware = GologMiddleware(view)
    request = rf.get("/items/1/")
    assert getattr(request, "resolver_match", None) is None
    response = middleware(request)
    assert response.status_code == 200
    assert client.flush(2.0)
    assert _spans(post_hook)[0]["name"] == "GET /items/<int:item_id>/"
    assert _spans(post_hook)[0]["attrs"]["http.route"] == "/items/<int:item_id>/"


def test_async_middleware_is_marked_as_coroutine():
    from asgiref.sync import iscoroutinefunction

    async def view(request):
        return HttpResponse("ok")

    assert iscoroutinefunction(GologMiddleware(view))


def test_span_ends_and_context_detaches_when_header_assignment_fails(django_setup):
    client, post_hook = django_setup

    class ImmutableResponse(HttpResponse):
        def __setitem__(self, key, value):
            raise RuntimeError("headers are immutable")

    def view(request):
        return ImmutableResponse("ok")

    middleware = GologMiddleware(view)
    response = middleware(_request())
    assert response.status_code == 200
    assert golog.current_context() is None
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["attrs"]["http.status_code"] == 200
