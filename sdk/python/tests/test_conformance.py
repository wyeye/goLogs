"""Cross-language protocol conformance (sdk/testdata/protocol/serialization.json)."""

from __future__ import annotations

import json

import pytest

from golog._encode import (
    LOGS_PATH,
    PROTOCOL_VERSION,
    Resource,
    encode_logs_body,
    encode_spans_body,
)
from golog._level import canonical_level
from golog._trace import format_traceparent, parse_traceparent

from conftest import load_vectors

VECTORS = load_vectors()
CASES = VECTORS["cases"]


def _resource(case):
    raw = case["resource"]
    return Resource(
        service=raw.get("service", ""),
        instance=raw.get("instance", ""),
        version=raw.get("version", ""),
        env=raw.get("env", ""),
        host=raw.get("host", ""),
        lang=raw.get("lang", ""),
        sdk=raw.get("sdk", ""),
    )


def _normalize(document):
    """Apply the tolerant comparison rules of the vectors' omission_rules."""
    for span in document.get("spans", []):
        span.setdefault("status", "UNSET")
        span.setdefault("kind", "INTERNAL")
    return document


@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
def test_vector_case(case):
    resource = _resource(case)
    if case["kind"] == "logs":
        body = encode_logs_body(case["records"], case["batch_id"], resource)
    else:
        body = encode_spans_body(case["records"], case["batch_id"], resource)
    actual = _normalize(json.loads(body.decode("utf-8")))
    expected = _normalize(json.loads(json.dumps(case["expected_body"])))
    assert actual == expected

    assert actual["v"] == PROTOCOL_VERSION
    assert actual["batch_id"] == case["batch_id"]
    assert LOGS_PATH == "/api/v1/ingest/logs"


def test_vectors_are_found():
    assert CASES, "conformance vectors not found at sdk/testdata/protocol"


def test_omission_rules_for_logs():
    resource = Resource(service="s", instance="i", lang="", sdk="")
    document = json.loads(
        encode_logs_body(
            [{"ts_us": 1, "level": "INFO", "msg": ""}], "b", resource
        ).decode("utf-8")
    )
    log = document["logs"][0]
    assert log == {"ts_us": 1, "level": "INFO", "msg": ""}
    # Empty optional resource strings are omitted.
    assert document["resource"] == {"service": "s", "instance": "i"}


def test_omission_rules_for_spans():
    resource = Resource(service="s", instance="i", lang="", sdk="")
    document = json.loads(
        encode_spans_body(
            [
                {
                    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
                    "span_id": "00f067aa0ba902b7",
                    "name": "root",
                    "kind": "INTERNAL",
                    "start_us": 1,
                    "duration_us": 2,
                }
            ],
            "b",
            resource,
        ).decode("utf-8")
    )
    span = document["spans"][0]
    assert "status" not in span
    assert "status_message" not in span
    assert "attrs" not in span
    assert "parent_span_id" not in span
    assert span["kind"] == "INTERNAL"


def test_nested_field_values_are_compact_json_strings():
    resource = Resource(service="s", instance="i", lang="", sdk="")
    document = json.loads(
        encode_logs_body(
            [
                {
                    "ts_us": 1,
                    "level": "WARN",
                    "msg": "m",
                    "fields": {"obj": {"a": [1, 2]}, "arr": [{"x": 1}]},
                }
            ],
            "b",
            resource,
        ).decode("utf-8")
    )
    fields = document["logs"][0]["fields"]
    assert fields["obj"] == '{"a":[1,2]}'
    assert fields["arr"] == '[{"x":1}]'


def test_special_floats_become_strings():
    from golog._fields import canonical_value

    assert canonical_value(float("nan")) == "NaN"
    assert canonical_value(float("inf")) == "+Inf"
    assert canonical_value(float("-inf")) == "-Inf"
    # NaN inside a nested structure is sanitised before JSON encoding.
    assert canonical_value({"a": float("nan")}) == '{"a":"NaN"}'


@pytest.mark.parametrize("case", VECTORS["traceparent"]["valid"])
def test_traceparent_valid(case):
    context = parse_traceparent(case["header"])
    assert context is not None
    assert context.trace_id == case["trace_id"]
    assert context.span_id == case["span_id"]
    assert context.sampled is case["sampled"]
    assert format_traceparent(context) == case["header"]


@pytest.mark.parametrize("header", VECTORS["traceparent"]["invalid"])
def test_traceparent_invalid(header):
    assert parse_traceparent(header) is None


@pytest.mark.parametrize(
    "numeric,expected", VECTORS["level_mapping"]["python_logging_numeric"].items()
)
def test_level_mapping_vectors(numeric, expected):
    assert canonical_level(int(numeric)) == expected


@pytest.mark.parametrize(
    "numeric,expected",
    [
        (5, "DEBUG"),
        (11, "DEBUG"),
        (15, "DEBUG"),
        (19, "DEBUG"),
        (21, "INFO"),
        (25, "INFO"),
        (29, "INFO"),
        (31, "WARN"),
        (35, "WARN"),
        (41, "ERROR"),
        (45, "ERROR"),
        (49, "ERROR"),
        (50, "FATAL"),
        (60, "FATAL"),
    ],
)
def test_level_mapping_between_levels(numeric, expected):
    assert canonical_level(numeric) == expected


@pytest.mark.parametrize(
    "text,expected",
    [
        ("debug", "DEBUG"),
        ("TRACE", "DEBUG"),
        ("INFO", "INFO"),
        ("warning", "WARN"),
        ("WARN", "WARN"),
        ("error", "ERROR"),
        ("critical", "FATAL"),
        ("FATAL", "FATAL"),
        ("20", "INFO"),
        ("35", "WARN"),
    ],
)
def test_level_mapping_strings(text, expected):
    assert canonical_level(text) == expected
