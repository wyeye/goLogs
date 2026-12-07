"""Tracing API tests: spans, contextvars, sampling, propagation, executors."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

import pytest

import golog
from golog._sender import Hooks
from golog._trace import sampled_by_ratio


def _spans(post_hook):
    records = []
    for call in post_hook.calls:
        document = __import__("json").loads(call["body"].decode("utf-8"))
        records.extend(document.get("spans", []))
    return records


def test_context_manager_and_current_context(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    assert golog.current_context() is None
    with golog.start_span("outer", client=client) as span:
        context = golog.current_context()
        assert context is not None
        assert context.trace_id == span.trace_id
        assert context.span_id == span.span_id
        assert context.sampled is True
    assert golog.current_context() is None
    assert client.flush(2.0)
    spans = _spans(post_hook)
    assert len(spans) == 1
    assert spans[0]["name"] == "outer"
    assert spans[0]["kind"] == "INTERNAL"
    assert spans[0].get("status", "UNSET") in ("OK", "UNSET")


def test_nested_spans_link_parent(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    with golog.start_span("parent", client=client) as parent:
        with golog.start_span("child", client=client) as child:
            assert child.parent_span_id == parent.span_id
            assert child.trace_id == parent.trace_id
    assert client.flush(2.0)
    spans = {span["name"]: span for span in _spans(post_hook)}
    assert spans["child"]["parent_span_id"] == spans["parent"]["span_id"]
    assert spans["parent"]["trace_id"] == spans["child"]["trace_id"]


def test_exception_inside_with_marks_error_and_propagates(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    with pytest.raises(ValueError):
        with golog.start_span("failing", client=client):
            raise ValueError("boom")
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["status"] == "ERROR"
    assert span["status_message"] == "boom"
    assert span["attrs"]["error.type"] == "ValueError"
    assert span["attrs"]["error.message"] == "boom"


def test_end_is_idempotent(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    span = golog.start_span("once", client=client)
    span.end()
    span.end()
    assert client.flush(2.0)
    assert len(_spans(post_hook)) == 1


def test_status_and_attributes(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    span = golog.start_span(
        "attrs",
        kind="CLIENT",
        attributes={"http.method": "GET", "data": {"a": [1, 2]}},
        client=client,
    )
    span.set_attribute("password", "secret")
    span.set_attribute("nested", {"b": True})
    span.set_status("OK", "fine")
    span.end()
    assert client.flush(2.0)
    record = _spans(post_hook)[0]
    assert record["kind"] == "CLIENT"
    assert record["status"] == "OK"
    assert record["status_message"] == "fine"
    assert record["attrs"]["http.method"] == "GET"
    assert record["attrs"]["data"] == '{"a":[1,2]}'
    assert record["attrs"]["nested"] == '{"b":true}'
    assert record["attrs"]["password"] == "***"
    with pytest.raises(ValueError):
        span.set_status("BOGUS")


def test_span_attr_limits(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    span = golog.start_span("limits", client=client)
    for index in range(100):
        span.set_attribute("k%03d" % index, index)
    span.set_attribute("x" * 100, "long key")
    span.end()
    assert client.flush(2.0)
    attrs = _spans(post_hook)[0]["attrs"]
    assert len(attrs) <= golog.MAX_FIELDS
    assert ("x" * 100) not in attrs


def test_span_name_truncated(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    with golog.start_span("n" * 400, client=client):
        pass
    assert client.flush(2.0)
    name = _spans(post_hook)[0]["name"]
    assert len(name.encode("utf-8")) <= 255


def test_decorator_sync(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    @golog.traced("decorated")
    def add(a, b):
        assert golog.current_context() is not None
        return a + b

    assert add(2, 3) == 5
    assert golog.current_context() is None
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "decorated"
    assert span.get("status", "UNSET") in ("OK", "UNSET")


@pytest.mark.asyncio
async def test_decorator_async(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    @golog.traced("async-op", kind="CLIENT")
    async def work():
        await asyncio.sleep(0)
        return golog.current_context()

    context = await work()
    assert context is not None
    assert client.flush(2.0)
    span = _spans(post_hook)[0]
    assert span["name"] == "async-op"
    assert span["kind"] == "CLIENT"


def test_decorator_default_name(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    golog.set_client(client)

    @golog.traced()
    def my_function():
        return 1

    my_function()
    assert client.flush(2.0)
    assert _spans(post_hook)[0]["name"] == "my_function"


def test_context_propagation_to_asyncio_tasks(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))

    async def main():
        with golog.start_span("outer", client=client) as span:
            captured = []

            async def child():
                await asyncio.sleep(0)
                captured.append(golog.current_context())

            await asyncio.gather(child())
            return span, captured

    span, captured = asyncio.run(main())
    assert captured[0] is not None
    assert captured[0].trace_id == span.trace_id


def test_sampling_zero_skips_spans(make_client, post_hook):
    client = make_client(trace_sample_ratio=0.0, always_report_error_spans=False, hooks=Hooks(post=post_hook))
    with golog.start_span("not-sampled", client=client) as span:
        assert span.sampled is False
    with pytest.raises(RuntimeError):
        with golog.start_span("sampled-error", client=client):
            raise RuntimeError("x")
    assert client.flush(2.0)
    assert _spans(post_hook) == []


def test_error_span_reported_even_when_not_sampled(make_client, post_hook):
    client = make_client(
        trace_sample_ratio=0.0,
        always_report_error_spans=True,
        hooks=Hooks(post=post_hook),
    )
    with pytest.raises(ValueError):
        with golog.start_span("error-span", client=client):
            raise ValueError("reported")
    assert client.flush(2.0)
    spans = _spans(post_hook)
    assert len(spans) == 1
    assert spans[0]["status"] == "ERROR"


def test_sampling_is_deterministic_by_trace_id():
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    assert sampled_by_ratio(trace_id, 1.0) is True
    assert sampled_by_ratio(trace_id, 0.0) is False
    first = sampled_by_ratio(trace_id, 0.5)
    assert all(sampled_by_ratio(trace_id, 0.5) == first for _ in range(10))


def test_inject_and_extract_roundtrip():
    with golog.start_span("propagation") as span:
        headers = {}
        golog.inject(headers)
        assert headers["traceparent"] == "00-%s-%s-01" % (span.trace_id, span.span_id)
        extracted = golog.extract(headers)
        assert extracted is not None
        assert extracted.trace_id == span.trace_id
        assert extracted.span_id == span.span_id
        assert extracted.sampled is True
        # ASGI raw header list with bytes.
        asgi = [(b"traceparent", headers["traceparent"].encode("ascii"))]
        extracted_asgi = golog.extract(asgi)
        assert extracted_asgi is not None
        assert extracted_asgi.trace_id == span.trace_id


def test_tracestate_is_propagated_opaquely():
    headers = {
        "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "tracestate": "congo=t61rcWkgMzE",
    }
    context = golog.extract(headers)
    assert context.tracestate == "congo=t61rcWkgMzE"
    with golog.start_span("child", parent=context) as span:
        assert span.context().tracestate == "congo=t61rcWkgMzE"
        outbound = {}
        golog.inject(outbound)
        assert outbound["tracestate"] == "congo=t61rcWkgMzE"
        assert outbound["traceparent"] == "00-%s-%s-01" % (span.trace_id, span.span_id)


def test_inject_without_context_is_noop():
    headers = {}
    assert golog.inject(headers) == {}
    assert golog.extract({"traceparent": "garbage"}) is None


def test_span_without_client_still_propagates():
    with golog.start_span("no-client") as span:
        assert len(span.trace_id) == 32
        assert golog.current_context().span_id == span.span_id


def test_parent_from_extracted_context(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    parent = golog.parse_traceparent(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    )
    span = golog.start_span("server", kind="SERVER", parent=parent, client=client)
    span.end()
    assert client.flush(2.0)
    record = _spans(post_hook)[0]
    assert record["trace_id"] == parent.trace_id
    assert record["parent_span_id"] == parent.span_id


def test_wrap_executor_propagates_context(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    with ThreadPoolExecutor(max_workers=2) as pool:
        executor = golog.wrap_executor(pool)
        with golog.start_span("outer", client=client) as outer:
            future = executor.submit(lambda: golog.current_context())
            context = future.result(timeout=5)
            assert context is not None
            assert context.trace_id == outer.trace_id
            assert context.span_id == outer.span_id
            mapped = list(executor.map(lambda value: golog.current_context(), [1, 2]))
            assert all(item is not None and item.trace_id == outer.trace_id for item in mapped)


def test_copy_context_run(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    with golog.start_span("outer", client=client) as outer:
        results = []

        def worker():
            results.append(golog.current_context())
            # Changes inside the copied context do not leak to the caller.
            golog._trace.attach(None)

        golog.copy_context_run(worker)
        assert results[0] is not None
        assert results[0].trace_id == outer.trace_id
        assert golog.current_context() is not None


def test_traceparent_future_version_and_trailing_fields_are_tolerated():
    from golog._trace import parse_traceparent

    base = "-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7"
    for header, sampled in (
        ("00" + base + "-01", True),
        ("00" + base + "-00", False),
        ("01" + base + "-01", True),
        ("0a" + base + "-00", False),
        ("01" + base + "-01-future-field", True),
        ("01" + base + "-01-whatever-the-future-looks-like", True),
    ):
        context = parse_traceparent(header)
        assert context is not None, header
        assert context.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert context.span_id == "00f067aa0ba902b7"
        assert context.sampled is sampled
    for header in (
        "00" + base + "-01-extra",  # version 00 is exactly 55 characters
        "ff" + base + "-01",
        "FF" + base + "-01",
        "01" + base + "-0G",
        "01" + base,
    ):
        assert parse_traceparent(header) is None, header


def test_invalid_parent_does_not_leak_tracestate_into_a_new_trace():
    from golog._trace import TraceContext

    # A trace id of all zero is invalid: the span starts a new root trace and
    # must not inherit the unrelated tracestate of the rejected context.
    invalid = TraceContext("0" * 32, "00f067aa0ba902b7", True, "congo=stale")
    with golog.start_span("root", parent=invalid) as span:
        assert span.parent_span_id == ""
        assert span.context().tracestate == ""
        outbound = {}
        golog.inject(outbound)
        assert "tracestate" not in outbound


def test_unsampled_parent_keeps_trace_and_parent_and_propagates_flags(
    make_client, post_hook
):
    client = make_client(hooks=Hooks(post=post_hook))
    parent = golog.parse_traceparent(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
    )
    assert parent is not None
    with golog.start_span("server", kind="SERVER", parent=parent, client=client) as span:
        assert span.sampled is False
        assert span.trace_id == parent.trace_id
        assert span.parent_span_id == parent.span_id
        outbound = {}
        golog.inject(outbound)
        assert outbound["traceparent"] == "00-%s-%s-00" % (parent.trace_id, span.span_id)
    # Unsampled successful spans are not reported; logs still carry the ids.
    assert client.flush(2.0)
    assert _spans(post_hook) == []


def test_inject_drops_a_stale_tracestate_without_one_in_the_context():
    headers = {"tracestate": "congo=stale", "other": "kept"}
    with golog.start_span("fresh"):
        golog.inject(headers)
    assert "tracestate" not in headers
    assert headers["other"] == "kept"
