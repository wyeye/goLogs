"""Canonical log levels of the goLogs protocol (docs/protocol.md §2.3)."""

from __future__ import annotations

from typing import Union

DEBUG = 10
INFO = 20
WARN = 30
ERROR = 40
FATAL = 50

#: Canonical level names, in ascending order.
LEVEL_NAMES = ("DEBUG", "INFO", "WARN", "ERROR", "FATAL")

#: Identifier (lower case) -> canonical level name.
_ALIASES = {
    "trace": "DEBUG",
    "debug": "DEBUG",
    "verbose": "DEBUG",
    "info": "INFO",
    "information": "INFO",
    "notice": "INFO",
    "warn": "WARN",
    "warning": "WARN",
    "error": "ERROR",
    "err": "ERROR",
    "fatal": "FATAL",
    "critical": "FATAL",
    "panic": "FATAL",
}

_NUMERIC_NAMES = {
    DEBUG: "DEBUG",
    INFO: "INFO",
    WARN: "WARN",
    ERROR: "ERROR",
    FATAL: "FATAL",
}

_NAME_NUMBERS = {
    "DEBUG": DEBUG,
    "INFO": INFO,
    "WARN": WARN,
    "ERROR": ERROR,
    "FATAL": FATAL,
}


def canonical_level(value: Union[int, float, str]) -> str:
    """Map any framework level onto a canonical protocol level name.

    Numeric levels (``logging`` levels by default) map to the *next lower*
    canonical level: ``<=10`` -> ``DEBUG`` (including the custom ``5``),
    ``11..20`` -> ``INFO``, ..., ``>=50`` -> ``FATAL``.  Strings accept the
    canonical names plus the usual aliases (``TRACE``, ``WARNING``,
    ``CRITICAL``, ...).
    """
    return _NUMERIC_NAMES[canonical_numeric(value)]


def canonical_numeric(value: Union[int, float, str]) -> int:
    """Return the canonical numeric level (10/20/30/40/50) of *value*."""
    if isinstance(value, bool):
        raise ValueError("invalid level %r" % (value,))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("invalid level %r (empty)" % (value,))
        name = _ALIASES.get(text.lower())
        if name is not None:
            return _NAME_NUMBERS[name]
        try:
            number = float(text)
        except ValueError:
            raise ValueError(
                "invalid level %r (want DEBUG, INFO, WARN, ERROR, FATAL or a number)" % (value,)
            ) from None
        return _number_to_numeric(number)
    if isinstance(value, (int, float)):
        return _number_to_numeric(float(value))
    raise ValueError("invalid level %r" % (value,))


def _number_to_numeric(number: float) -> int:
    if number < INFO:
        return DEBUG
    if number < WARN:
        return INFO
    if number < ERROR:
        return WARN
    if number < FATAL:
        return ERROR
    return FATAL


def level_number(value: Union[int, float, str]) -> int:
    """Return the raw numeric level for a canonical name or number.

    ``"WARN"`` becomes ``30``; numbers are returned unchanged (as ``int``).
    This is used for the ``min_level`` configuration, which is compared after
    canonicalisation so that e.g. ``logging.DEBUG`` (10) and a custom level 5
    behave alike.
    """
    if isinstance(value, str):
        text = value.strip()
        name = _ALIASES.get(text.lower())
        if name is not None:
            return _NAME_NUMBERS[name]
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return canonical_numeric(value)


