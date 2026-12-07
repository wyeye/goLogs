"""Shared helpers for the framework adapters."""

from __future__ import annotations

import re
from typing import Any, Optional
from urllib.parse import urlsplit, urlunsplit

from .._client import Client
from .._span import Span, start_span
from .._trace import TraceContext, extract


# Absolute URLs (scheme://...) and path-only forms that start with a single "/".
# The path-only alternative refuses a match embedded in a longer word or after
# another "/" (so "a/b" and "http://" are not treated as path-only URLs).
# The scheme alternative is anchored on a non-scheme-character lookbehind so
# the engine cannot attempt (and backtrack over) a scheme match at every offset
# inside a long run of word characters, which made the scan quadratic.
_URL_RE = re.compile(
    r"(?<![A-Za-z0-9+.\-])[A-Za-z][A-Za-z0-9+.\-]*://[^\s'\"<>]+"
    r"|(?<![\w:/])/[^\s'\"<>]*"
)

#: Upper bound on the text handed to :data:`_URL_RE`. Transport messages are
#: bounded anyway (``status_message`` allows 512 bytes, ``error.message`` 32
#: KiB), and the scan must stay linear in the input length for hostile or
#: pathological exceptions. Everything past the bound is dropped, which cannot
#: leak a credential either.
MAX_SANITIZE_CHARS = 8192


def _strip_url_secrets(raw: str) -> str:
    """Return *raw* without query, fragment and userinfo password."""
    try:
        parts = urlsplit(raw)
    except ValueError:
        return raw.split("?", 1)[0].split("#", 1)[0]
    if not parts.scheme:
        # Path-only form ("/p?token=..."): no scheme/host to preserve.
        return raw.split("?", 1)[0].split("#", 1)[0]
    netloc = parts.netloc
    userinfo, at, host = netloc.rpartition("@")
    if at:
        user, _sep, _password = userinfo.partition(":")
        netloc = user + "@" + host
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def sanitize_message(message: str) -> str:
    """Remove URL query strings/fragments from a (transport) error message.

    Transport errors routinely embed the request URL
    (``Max retries exceeded with url: /p?token=SECRET``); recording that
    verbatim in ``error.message`` would leak the credential even though
    ``http.target`` is path-only. Both absolute URLs and path-only forms starting
    with ``/`` are sanitized; userinfo passwords are dropped as well.
    """
    if not message:
        return message
    if len(message) > MAX_SANITIZE_CHARS:
        message = message[:MAX_SANITIZE_CHARS]

    def replace(match: "re.Match[str]") -> str:
        return _strip_url_secrets(match.group(0))

    return _URL_RE.sub(replace, message)


def record_sanitized_exception(span: Span, exc: Any) -> Span:
    """Record *exc* on *span* with a message that cannot leak a URL query."""
    if exc is None or span is None:
        return span
    try:
        message = str(exc)
    except Exception:  # pragma: no cover - hostile __str__
        message = repr(exc)
    return span.record_exception(exc, message=sanitize_message(message))


def peer_attributes(
    url: Any, peer_service: Optional[str] = None
) -> dict:
    """Return the downstream peer attributes for *url*.

    ``net.peer.name`` is the host only: lowercase, no userinfo, port, path or
    query; an IPv6 literal without brackets. ``net.peer.port`` (int) is present
    only when the URL names an explicit port. ``peer.service`` is the optional
    explicit logical override; without it the caller can still set that
    attribute on its own span (it is never overwritten here).
    """
    attributes: dict = {}
    try:
        parts = urlsplit(str(url))
    except (TypeError, ValueError):
        return attributes
    host = parts.hostname
    try:
        port = parts.port
    except ValueError:
        # A malformed port must not hide the useful host name.
        port = None
    if host:
        attributes["net.peer.name"] = host.lower()
        if port:
            attributes["net.peer.port"] = int(port)
    if peer_service:
        attributes["peer.service"] = str(peer_service)
    return attributes


def set_peer_attributes(
    span: Span, url: Any, peer_service: Optional[str] = None
) -> None:
    """Record the downstream peer attributes on a CLIENT span."""
    attributes = peer_attributes(url, peer_service)
    if not attributes or span is None:
        return
    if "peer.service" in attributes and span.has_attribute("peer.service"):
        # The caller already set the override on this span: leave it untouched.
        del attributes["peer.service"]
    if attributes:
        span.set_attributes(attributes)


def target_from_path(path: str, query: Optional[str] = None) -> str:
    """Return the ``http.target`` value: the request path only.

    The query string is deliberately dropped: it routinely carries credentials
    (``access_token``, ``api_key``, ``password``) and personal data, and the
    value is persisted with the span.  ``query`` is accepted for backwards
    compatibility and ignored.
    """
    return path or "/"


def target_from_url(url: str) -> str:
    parts = urlsplit(url)
    return target_from_path(parts.path or "/", parts.query)


def server_span_name(method: str, route: str) -> str:
    return "%s %s" % ((method or "GET").upper(), route or "/")


def start_server_span(
    client: Client,
    headers: Any,
    method: str,
    route: str,
    target: str,
    parent: Optional[TraceContext] = None,
) -> Span:
    """Create and annotate a SERVER span for an inbound HTTP request."""
    if parent is None:
        parent = extract(headers)
    span = start_span(
        server_span_name(method, route),
        kind="SERVER",
        client=client,
        parent=parent,
    )
    span.set_attribute("http.method", (method or "GET").upper())
    span.set_attribute("http.target", target)
    return span


def mark_status(span: Span, status_code: Any) -> None:
    """Record the response status; 5xx marks the span as ERROR."""
    try:
        code = int(status_code)
    except (TypeError, ValueError):
        return
    span.set_attribute("http.status_code", code)
    if code >= 500:
        span.set_status("ERROR", "HTTP %d" % code)


def trace_id_header(span: Span) -> dict:
    """Return the response headers carrying ``X-Trace-Id``."""
    return {"X-Trace-Id": span.trace_id}
