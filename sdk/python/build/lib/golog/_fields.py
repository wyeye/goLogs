"""Canonical field values, masking and protocol limits.

Implements docs/protocol.md §1.1 (``msg``/``error.stack``/``fields`` limits)
and docs/sdk-design.md §1.2/§1.7 (``mask_keys``).
"""

from __future__ import annotations

import datetime
import decimal
import json
import math
import re
import uuid
from typing import Any, Dict, Iterable, Mapping, Optional, Tuple

# Protocol limits (docs/protocol.md §1.1).
MAX_MSG_BYTES = 32 * 1024
MAX_STACK_BYTES = 32 * 1024
MAX_FIELDS = 64
MAX_FIELD_KEY_BYTES = 64
MAX_FIELDS_BYTES = 16 * 1024
MAX_NAME_BYTES = 255
MAX_STATUS_MESSAGE_BYTES = 512
MAX_CALLER_BYTES = 255
MAX_LOGGER_BYTES = 255
MAX_THREAD_BYTES = 128

MASKED_VALUE = "***"

DEFAULT_MASK_KEYS: Tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "card",
)

_JSON_SEPARATORS = (",", ":")
_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")


def sanitize_surrogates(value: str) -> str:
    """Replace lone/paired surrogate code points with U+FFFD.

    Python strings can carry surrogates (for example from
    ``os.fsdecode(..., "surrogateescape")``); they cannot be encoded as UTF-8
    and would otherwise make the whole record unencodable.  Go replaces invalid
    UTF-8 with U+FFFD when marshalling JSON, so do the same here.
    """
    if not value:
        return value
    return _SURROGATE_RE.sub("\ufffd", value)


def truncate_utf8(value: str, max_bytes: int) -> str:
    """Cut *value* to at most *max_bytes* without splitting a UTF-8 rune."""
    if max_bytes <= 0:
        return ""
    value = sanitize_surrogates(value)
    data = value.encode("utf-8")
    if len(data) <= max_bytes:
        return value
    cut = max_bytes
    while cut > 0 and (data[cut] & 0xC0) == 0x80:
        cut -= 1
    return data[:cut].decode("utf-8", "ignore")


def truncate_middle(value: str, max_bytes: int) -> str:
    """Cut *value* to *max_bytes*, keeping the head and the tail.

    Used for stack traces where the interesting frames are at both ends (the
    exception line at the top and the application frames at the bottom).
    """
    value = sanitize_surrogates(value)
    data = value.encode("utf-8")
    if len(data) <= max_bytes:
        return value
    marker = b"\n... (truncated) ...\n"
    head_budget = int((max_bytes - len(marker)) * 0.7)
    tail_budget = max_bytes - len(marker) - head_budget
    if head_budget <= 0 or tail_budget <= 0:
        return truncate_utf8(value, max_bytes)
    head = data[:head_budget]
    while head and (head[-1] & 0xC0) == 0x80:
        head = head[:-1]
    head = head.decode("utf-8", "ignore")
    tail = data[-tail_budget:]
    while tail and (tail[0] & 0xC0) == 0x80:
        tail = tail[1:]
    tail = tail.decode("utf-8", "ignore")
    return (head + marker.decode("ascii") + tail)[:max_bytes] or head


def _sanitize(value: Any) -> Any:
    """Make *value* JSON-safe: NaN/Infinity become strings (valid JSON)."""
    if isinstance(value, str):
        return sanitize_surrogates(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "+Inf" if value > 0 else "-Inf"
        return value
    if isinstance(value, dict):
        return {
            sanitize_surrogates(str(k)): _sanitize(v)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize(v) for v in value]
    return value


def _json_default(value: Any) -> str:
    return sanitize_surrogates(str(value))


def compact_json(value: Any) -> str:
    """Serialize *value* as compact JSON without spaces or ASCII escaping."""
    try:
        return json.dumps(
            _sanitize(value),
            separators=_JSON_SEPARATORS,
            ensure_ascii=False,
            default=_json_default,
            sort_keys=False,
        )
    except (TypeError, ValueError):
        return str(value)


def canonical_value(value: Any) -> Any:
    """Convert an arbitrary attribute value into a canonical field value.

    Scalars (``str``/``int``/``float``/``bool``/``None``) keep their JSON type;
    nested objects/arrays are serialized to a compact JSON string; anything
    else is rendered with ``str()`` (docs/protocol.md §2.2).
    """
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return sanitize_surrogates(value)
    if isinstance(value, int):
        # Python ints are unbounded; JSON allows any number of digits.
        return int(value)
    if isinstance(value, float):
        return _sanitize(value)
    if isinstance(value, dict):
        return compact_json(value)
    if isinstance(value, (list, tuple, set, frozenset)):
        if isinstance(value, (set, frozenset)):
            value = sorted(value, key=lambda item: repr(item))
        return compact_json(list(value))
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return bytes(value).decode("utf-8", "replace")
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, BaseException):
        return str(value)
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        try:
            return str(value)
        except Exception:  # pragma: no cover - hostile __str__
            return repr(value)


def _is_masked(key: str, mask_keys: Iterable[str]) -> bool:
    """Case-insensitive exact or dotted-suffix match of a mask key."""
    lowered = key.lower()
    for mask in mask_keys:
        mask = mask.strip().lower()
        if not mask:
            continue
        if lowered == mask or lowered.endswith("." + mask):
            return True
    return False


def _encoded_size(key: str, value: Any) -> int:
    try:
        return (
            len(json.dumps(key, ensure_ascii=False).encode("utf-8"))
            + 1
            + len(json.dumps(value, ensure_ascii=False).encode("utf-8"))
        )
    except (TypeError, ValueError):  # pragma: no cover - values are canonical
        return len(key) + 16


def finalize_fields(
    fields: Optional[Mapping[str, Any]],
    mask_keys: Iterable[str] = DEFAULT_MASK_KEYS,
) -> Dict[str, Any]:
    """Apply masking and the ``fields`` limits, preserving insertion order.

    * keys longer than 64 bytes are dropped;
    * keys matching ``mask_keys`` (case-insensitive exact or dotted suffix) get
      the value ``***``;
    * at most 64 fields and 16 KiB of serialized key/value bytes are kept.
    """
    if not fields:
        return {}
    masked_keys = tuple(mask_keys or ())
    out: Dict[str, Any] = {}
    total = 0
    for key, value in fields.items():
        if key is None:
            continue
        key = sanitize_surrogates(str(key))
        if len(key.encode("utf-8")) > MAX_FIELD_KEY_BYTES:
            continue
        value = MASKED_VALUE if _is_masked(key, masked_keys) else canonical_value(value)
        size = _encoded_size(key, value)
        if len(out) >= MAX_FIELDS or total + size > MAX_FIELDS_BYTES:
            continue
        out[key] = value
        total += size
    return out


def field_pairs_to_dict(pairs: Iterable[Tuple[str, Any]]) -> Dict[str, Any]:
    """Turn ``(key, value)`` pairs into a dict, last value winning."""
    out: Dict[str, Any] = {}
    for key, value in pairs:
        out[sanitize_surrogates(str(key))] = value
    return out


def json_bytes(value: Any) -> bytes:
    """Encode a canonical JSON document as UTF-8 bytes.

    The separators and ``ensure_ascii`` settings match the cross-language
    conformance vectors (sdk/testdata/protocol/serialization.json).
    """
    return json.dumps(
        _sanitize(value),
        separators=_JSON_SEPARATORS,
        ensure_ascii=False,
        default=_json_default,
    ).encode("utf-8")


def build_error(
    exc_type: Any,
    exc_value: Any,
    exc_tb: Any,
    traceback_module: Any = None,
) -> Optional[Dict[str, str]]:
    """Build a protocol ``error`` object from an exception triple.

    The type is the qualified class name (``module.QualName``; the ``builtins``
    prefix is dropped).  The stack is ``traceback.format_exception`` output and
    includes the ``__cause__``/``__context__`` chain.
    """
    if exc_value is None and exc_type is None:
        return None
    error: Dict[str, str] = {}
    cls = exc_type if isinstance(exc_type, type) else type(exc_value)
    if cls is not None and isinstance(cls, type):
        module = getattr(cls, "__module__", "")
        qualname = getattr(cls, "__qualname__", getattr(cls, "__name__", ""))
        type_name = qualname if module in ("", "builtins") else module + "." + qualname
        error["type"] = truncate_utf8(type_name, MAX_NAME_BYTES)
    try:
        message = str(exc_value)
    except Exception:  # pragma: no cover - hostile __str__
        message = repr(exc_value)
    if message:
        error["message"] = truncate_utf8(message, MAX_MSG_BYTES)
    stack = ""
    if traceback_module is not None:
        try:
            stack = "".join(traceback_module.format_exception(exc_type, exc_value, exc_tb))
        except Exception:  # pragma: no cover - malformed exception
            stack = ""
    if stack:
        error["stack"] = truncate_middle(stack, MAX_STACK_BYTES)
    if not error:
        return None
    return error
