"""SDK configuration (docs/sdk-design.md §1.2)."""

from __future__ import annotations

import os
import re
import socket
from dataclasses import dataclass, field, replace
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple, Union

from ._fields import DEFAULT_MASK_KEYS
from ._level import canonical_numeric, level_number
from ._version import __version__

ENV_PREFIX = "GOLOG_"

_SERVICE_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

_CAPTURE_CALLER_VALUES = (True, False, "auto")


def _parse_bool(value: Any, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    return default


def _parse_list(value: Any) -> Tuple[str, ...]:
    if value is None:
        return DEFAULT_MASK_KEYS
    if isinstance(value, str):
        items = [part.strip() for part in value.split(",")]
    else:
        items = [str(part).strip() for part in value]
    return tuple(item for item in items if item)


def _parse_capture_caller(value: Any) -> Union[bool, str]:
    if value is None:
        return "auto"
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("auto", "", "default"):
        return "auto"
    if text in ("1", "true", "yes", "on", "always", "all"):
        return True
    if text in ("0", "false", "no", "off", "never", "none"):
        return False
    return "auto"


@dataclass
class Config:
    """Configuration of a goLogs client.

    All fields map 1:1 to the ``GOLOG_*`` environment variables documented in
    docs/sdk-design.md §1.2; :meth:`from_env` reads them.
    """

    endpoint: str = ""
    api_key: str = ""
    service: str = ""
    instance: str = ""
    env: str = ""
    version: str = ""
    min_level: Union[int, str] = "INFO"
    batch_max_records: int = 500
    batch_max_bytes: int = 1 << 20
    flush_interval: float = 1.0
    queue_size: int = 10000
    compress: str = "gzip"
    timeout: float = 5.0
    max_retries: int = 5
    max_retry_age: float = 120.0
    trace_sample_ratio: float = 1.0
    always_report_error_spans: bool = True
    mask_keys: Sequence[str] = field(default_factory=lambda: DEFAULT_MASK_KEYS)
    enabled: bool = True
    capture_caller: Union[bool, str] = "auto"
    host: str = ""
    lang: str = "python"
    sdk: str = "golog-python/" + __version__
    #: True when ``instance`` was left empty and defaulted to ``host-pid``
    #: (recomputed after ``fork``).
    auto_instance: bool = field(default=False, repr=False)

    # ------------------------------------------------------------------ init
    def __post_init__(self) -> None:
        self.endpoint = str(self.endpoint or "").strip()
        self.api_key = str(self.api_key or "").strip()
        self.service = str(self.service or "").strip()
        self.instance = str(self.instance or "").strip()
        self.env = str(self.env or "").strip()
        self.version = str(self.version or "").strip()
        self.host = str(self.host or "").strip() or _hostname()
        self.lang = str(self.lang or "python").strip() or "python"
        self.sdk = str(self.sdk or ("golog-python/" + __version__)).strip()
        self.min_level = level_number(self.min_level)
        self.batch_max_records = max(1, int(self.batch_max_records))
        self.batch_max_bytes = max(1, int(self.batch_max_bytes))
        self.flush_interval = max(0.001, float(self.flush_interval))
        self.queue_size = max(1, int(self.queue_size))
        self.compress = self._normalize_compress(self.compress)
        self.timeout = max(0.001, float(self.timeout))
        self.max_retries = max(0, int(self.max_retries))
        self.max_retry_age = max(0.0, float(self.max_retry_age))
        self.trace_sample_ratio = _clamp_ratio(self.trace_sample_ratio)
        self.always_report_error_spans = _parse_bool(self.always_report_error_spans, True)
        self.mask_keys = _parse_list(self.mask_keys)
        self.enabled = _parse_bool(self.enabled, True)
        self.capture_caller = _parse_capture_caller(self.capture_caller)

    @staticmethod
    def _normalize_compress(value: Any) -> str:
        text = str(value or "gzip").strip().lower()
        if text in ("none", "off", "no", "false", "identity"):
            return "none"
        return "gzip"

    # -------------------------------------------------------------- factories
    @classmethod
    def from_env(
        cls,
        environ: Optional[Mapping[str, str]] = None,
        prefix: str = ENV_PREFIX,
        **overrides: Any
    ) -> "Config":
        """Build a configuration from the ``GOLOG_*`` environment variables.

        Explicit *overrides* win over the environment (useful for tests and for
        ``golog.init``).
        """
        env = os.environ if environ is None else environ

        def get(name: str) -> Optional[str]:
            return env.get(prefix + name)

        values: Dict[str, Any] = {}
        mapping = {
            "endpoint": "ENDPOINT",
            "api_key": "API_KEY",
            "service": "SERVICE",
            "instance": "INSTANCE",
            "env": "ENV",
            "version": "VERSION",
            "min_level": "MIN_LEVEL",
            "host": "HOST",
        }
        for attr, name in mapping.items():
            value = get(name)
            if value is not None and value.strip() != "":
                values[attr] = value
        numeric_int = {
            "batch_max_records": "BATCH_MAX_RECORDS",
            "batch_max_bytes": "BATCH_MAX_BYTES",
            "queue_size": "QUEUE_SIZE",
            "max_retries": "MAX_RETRIES",
        }
        for attr, name in numeric_int.items():
            value = get(name)
            if value is not None and value.strip() != "":
                try:
                    values[attr] = int(float(value))
                except ValueError:
                    pass
        numeric_float = {
            "flush_interval": "FLUSH_INTERVAL",
            "timeout": "TIMEOUT",
            "max_retry_age": "MAX_RETRY_AGE",
            "trace_sample_ratio": "TRACE_SAMPLE_RATIO",
        }
        for attr, name in numeric_float.items():
            value = get(name)
            if value is not None and value.strip() != "":
                try:
                    values[attr] = float(value)
                except ValueError:
                    pass
        compress = get("COMPRESS")
        if compress is not None:
            values["compress"] = compress
        mask_keys = get("MASK_KEYS")
        if mask_keys is not None:
            values["mask_keys"] = mask_keys
        enabled = get("ENABLED")
        if enabled is not None:
            values["enabled"] = enabled
        always_report = get("ALWAYS_REPORT_ERROR_SPANS")
        if always_report is not None:
            values["always_report_error_spans"] = always_report
        capture_caller = get("CAPTURE_CALLER")
        if capture_caller is not None:
            values["capture_caller"] = capture_caller
        values.update(overrides)
        values = {key: value for key, value in values.items() if value is not None}
        return cls(**values)

    # ------------------------------------------------------------- validation
    def validate(self) -> None:
        """Raise :class:`ValueError` for an unusable configuration."""
        if not self.endpoint:
            raise ValueError("golog: endpoint is required (GOLOG_ENDPOINT)")
        if not (self.endpoint.startswith("http://") or self.endpoint.startswith("https://")):
            raise ValueError("golog: endpoint must start with http:// or https://")
        if not self.api_key:
            raise ValueError("golog: api_key is required (GOLOG_API_KEY)")
        if "\r" in self.api_key or "\n" in self.api_key:
            raise ValueError("golog: api_key must not contain CR/LF")
        if not self.service:
            raise ValueError("golog: service is required (GOLOG_SERVICE)")
        if self.service in (".", ".."):
            raise ValueError("golog: service must not be '.' or '..'")
        if not _SERVICE_RE.match(self.service):
            raise ValueError(
                "golog: service must be 1..128 characters of [A-Za-z0-9._-], got %r"
                % (self.service,)
            )
        if not self.instance:
            self.instance = _default_instance()
            self.auto_instance = True
        if len(self.instance) > 128:
            raise ValueError("golog: instance must be at most 128 characters")

    # --------------------------------------------------------------- helpers
    @property
    def min_level_number(self) -> int:
        """Canonical numeric minimum level (10/20/30/40/50)."""
        return canonical_numeric(self.min_level)

    @property
    def resource_instance(self) -> str:
        return self.instance or _default_instance()

    def copy(self, **changes: Any) -> "Config":
        """Return a copy with *changes* applied (re-normalized)."""
        return replace(self, **changes)

    def with_instance(self, instance: str) -> "Config":
        return self.copy(instance=instance)


def _hostname() -> str:
    try:
        return socket.gethostname() or "unknown"
    except OSError:  # pragma: no cover - exotic environments
        return "unknown"


def _default_instance() -> str:
    return "%s-%d" % (_hostname(), os.getpid())


def _clamp_ratio(value: Any) -> float:
    try:
        ratio = float(value)
    except (TypeError, ValueError):
        return 1.0
    if ratio < 0.0:
        return 0.0
    if ratio > 1.0:
        return 1.0
    return ratio


def default_instance() -> str:
    """The default ``instance``: ``<hostname>-<pid>`` (``docs/sdk-design.md`` §4)."""
    return _default_instance()
