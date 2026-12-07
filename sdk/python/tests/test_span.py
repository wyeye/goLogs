"""Span error recording: exception identity and sanitized transport messages."""

from __future__ import annotations

import json

import pytest

import golog
from golog._sender import Hooks
from golog.contrib._common import record_sanitized_exception


def _spans(post_hook):
    records = []
    for call in post_hook.calls:
        document = json.loads(call["body"].decode("utf-8"))
        records.extend(document.get("spans", []))
    return records


def test_different_exception_escaping_after_recorded_one_is_recorded(
    make_client, post_hook
):
    """A handled exception must not mask the exception that actually escapes."""
    client = make_client(hooks=Hooks(post=post_hook))
    with pytest.raises(KeyError):
        with golog.start_span("t", client=client) as span:
            span.record_exception(ValueError("inner handled error"))
            raise KeyError("the real failure")
    assert client.flush(2.0)

    spans = _spans(post_hook)
    assert len(spans) == 1
    recorded = spans[0]
    assert recorded["status"] == "ERROR"
    assert recorded["attrs"]["error.type"] == "KeyError"
    assert recorded["attrs"]["error.message"] == "'the real failure'"
    assert recorded["status_message"] == "'the real failure'"


def test_same_exception_recorded_sanitized_then_raised_keeps_sanitized_message(
    make_client, post_hook
):
    """Adapters record a sanitized message and re-raise the same exception."""
    client = make_client(hooks=Hooks(post=post_hook))
    exc = RuntimeError("GET https://downstream.test/p?token=SECRET failed")
    with pytest.raises(RuntimeError) as info:
        with golog.start_span("t", client=client) as span:
            record_sanitized_exception(span, exc)
            raise exc
    assert info.value is exc
    assert client.flush(2.0)

    spans = _spans(post_hook)
    assert len(spans) == 1
    recorded = spans[0]
    assert recorded["status"] == "ERROR"
    assert recorded["attrs"]["error.type"] == "RuntimeError"
    assert recorded["attrs"]["error.message"] == "GET https://downstream.test/p failed"
    assert recorded["status_message"] == "GET https://downstream.test/p failed"
    assert "SECRET" not in json.dumps(recorded)
