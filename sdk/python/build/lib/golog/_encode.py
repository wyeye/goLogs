"""Canonical record encoding for protocol v1 request bodies.

The encoder implements docs/protocol.md §2/§3 and the omission rules of the
cross-language vectors (sdk/testdata/protocol/serialization.json):

* empty optional strings are omitted (``trace_id``, ``span_id``,
  ``parent_span_id``, ``logger``, ``thread``, ``caller``, ``status_message``,
  ``resource.version/env/host/lang/sdk``);
* empty ``fields``/``attrs`` are omitted;
* ``msg`` is always present; ``status`` is omitted when ``UNSET``; ``kind`` is
  always sent explicitly (``INTERNAL`` included).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Sequence

from ._fields import (
    MAX_CALLER_BYTES,
    MAX_LOGGER_BYTES,
    MAX_MSG_BYTES,
    MAX_NAME_BYTES,
    MAX_STACK_BYTES,
    MAX_STATUS_MESSAGE_BYTES,
    MAX_THREAD_BYTES,
    finalize_fields,
    json_bytes,
    truncate_middle,
    truncate_utf8,
)
from ._level import canonical_level
from ._trace import valid_span_id, valid_trace_id
from ._version import __version__

PROTOCOL_VERSION = 1
SDK_NAME = "golog-python"
SDK_RESOURCE = SDK_NAME + "/" + __version__
LANG = "python"

LOGS_PATH = "/api/v1/ingest/logs"
SPANS_PATH = "/api/v1/ingest/spans"

SPAN_KINDS = ("INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER")
SPAN_STATUSES = ("UNSET", "OK", "ERROR")


@dataclass
class Resource:
    """The per-batch ``resource`` block (docs/protocol.md §2.1)."""

    service: str
    instance: str
    version: str = ""
    env: str = ""
    host: str = ""
    lang: str = LANG
    sdk: str = SDK_RESOURCE

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {"service": self.service, "instance": self.instance}
        for key in ("version", "env", "host", "lang", "sdk"):
            value = getattr(self, key)
            if value:
                out[key] = value
        return out


def _optional_str(record: Mapping[str, Any], key: str, max_bytes: int) -> str:
    value = record.get(key)
    if value is None:
        return ""
    if not isinstance(value, str):
        value = str(value)
    if max_bytes > 0:
        value = truncate_utf8(value, max_bytes)
    return value


def normalize_log(record: Mapping[str, Any], mask_keys: Iterable[str]) -> Dict[str, Any]:
    """Return the canonical wire form of one log record."""
    message = record.get("msg")
    if message is None:
        message = ""
    elif not isinstance(message, str):
        message = str(message)
    out: Dict[str, Any] = {
        "ts_us": int(record.get("ts_us", 0)),
        "level": canonical_level(record.get("level", "INFO")),
        "msg": truncate_utf8(message, MAX_MSG_BYTES),
    }

    trace_id = _optional_str(record, "trace_id", 32)
    span_id = _optional_str(record, "span_id", 16)
    if trace_id and valid_trace_id(trace_id):
        out["trace_id"] = trace_id
        if span_id and valid_span_id(span_id):
            out["span_id"] = span_id
    for key, max_bytes in (
        ("logger", MAX_LOGGER_BYTES),
        ("thread", MAX_THREAD_BYTES),
        ("caller", MAX_CALLER_BYTES),
    ):
        value = _optional_str(record, key, max_bytes)
        if value:
            out[key] = value

    fields = record.get("fields")
    if fields:
        cleaned = finalize_fields(fields, mask_keys)
        if cleaned:
            out["fields"] = cleaned

    error = record.get("error")
    if error:
        cleaned_error: Dict[str, str] = {}
        limits = {"type": MAX_NAME_BYTES, "message": MAX_MSG_BYTES}
        for key in ("type", "message", "stack"):
            value = error.get(key) if isinstance(error, Mapping) else None
            if not value:
                continue
            text = str(value)
            if key == "stack":
                cleaned_error[key] = truncate_middle(text, MAX_STACK_BYTES)
            else:
                cleaned_error[key] = truncate_utf8(text, limits[key])
        if cleaned_error:
            out["error"] = cleaned_error
    return out


def normalize_span(record: Mapping[str, Any], mask_keys: Iterable[str]) -> Dict[str, Any]:
    """Return the canonical wire form of one span record."""
    trace_id = _optional_str(record, "trace_id", 32)
    span_id = _optional_str(record, "span_id", 16)
    if not (valid_trace_id(trace_id) and valid_span_id(span_id)):
        raise ValueError("span needs a valid trace_id and span_id")
    status = str(record.get("status") or "UNSET").upper()
    if status not in SPAN_STATUSES:
        status = "UNSET"
    kind = str(record.get("kind") or "INTERNAL").upper()
    if kind not in SPAN_KINDS:
        kind = "INTERNAL"
    duration = record.get("duration_us", 0)
    name = record.get("name")
    if name is None:
        name = ""
    elif not isinstance(name, str):
        name = str(name)
    out: Dict[str, Any] = {
        "trace_id": trace_id,
        "span_id": span_id,
        "name": truncate_utf8(name, MAX_NAME_BYTES),
        "kind": kind,
        "start_us": int(record.get("start_us", 0)),
        "duration_us": max(0, int(duration)),
    }
    parent = _optional_str(record, "parent_span_id", 16)
    if parent and valid_span_id(parent):
        out["parent_span_id"] = parent
    if status != "UNSET":
        out["status"] = status
    status_message = _optional_str(record, "status_message", MAX_STATUS_MESSAGE_BYTES)
    if status_message:
        out["status_message"] = status_message
    attrs = record.get("attrs")
    if attrs:
        cleaned = finalize_fields(attrs, mask_keys)
        if cleaned:
            out["attrs"] = cleaned
    return out


def encode_log(record: Mapping[str, Any], mask_keys: Iterable[str]) -> bytes:
    """Encode one canonical log record as JSON bytes."""
    return json_bytes(normalize_log(record, mask_keys))


def encode_span(record: Mapping[str, Any], mask_keys: Iterable[str]) -> bytes:
    """Encode one canonical span record as JSON bytes."""
    return json_bytes(normalize_span(record, mask_keys))


def build_body(
    kind: str,
    batch_id: str,
    resource: Resource,
    encoded_items: Sequence[bytes],
) -> bytes:
    """Assemble a request body from already encoded items."""
    if kind == "span":
        items_key = "spans"
    elif kind == "log":
        items_key = "logs"
    else:  # pragma: no cover - internal misuse
        raise ValueError("invalid batch kind %r" % (kind,))
    prefix = (
        '{"v":' + str(PROTOCOL_VERSION)
        + ',"batch_id":' + json.dumps(batch_id, ensure_ascii=False)
        + ',"resource":' + json_bytes(resource.to_dict()).decode("utf-8")
        + ',"' + items_key + '":['
    ).encode("utf-8")
    return prefix + b",".join(encoded_items) + b"]}"


def encode_body_from_records(
    kind: str,
    records: Sequence[Mapping[str, Any]],
    batch_id: str,
    resource: Resource,
    mask_keys: Iterable[str] = (),
) -> bytes:
    """Normalize *records* and encode a complete request body.

    This is the entry point used by the protocol conformance tests: feeding the
    vectors' ``records`` must reproduce their ``expected_body``.
    """
    encoder = encode_span if kind == "span" else encode_log
    items = [encoder(record, mask_keys) for record in records]
    return build_body(kind, batch_id, resource, items)


def encode_logs_body(
    records: Sequence[Mapping[str, Any]],
    batch_id: str,
    resource: Resource,
    mask_keys: Iterable[str] = (),
) -> bytes:
    """Convenience wrapper of :func:`encode_body_from_records` for logs."""
    return encode_body_from_records("log", records, batch_id, resource, mask_keys)


def encode_spans_body(
    records: Sequence[Mapping[str, Any]],
    batch_id: str,
    resource: Resource,
    mask_keys: Iterable[str] = (),
) -> bytes:
    """Convenience wrapper of :func:`encode_body_from_records` for spans."""
    return encode_body_from_records("span", records, batch_id, resource, mask_keys)
