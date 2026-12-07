"""HTTP transport for protocol v1 ingestion requests (docs/protocol.md §1, §4).

Only the standard library is used (``http.client`` + ``gzip``), as required by
docs/sdk-design.md §4.
"""

from __future__ import annotations

import gzip
import http.client
import io
import json
import email.utils
import time
from dataclasses import dataclass
from datetime import timezone
from typing import Optional
from urllib.parse import urlsplit

from ._encode import SDK_RESOURCE

#: Read at most this much of a response body (error messages are tiny).
MAX_RESPONSE_BYTES = 64 * 1024


@dataclass
class Result:
    """Outcome of one HTTP delivery attempt."""

    status: int = 0
    ok: bool = False
    retry_after: float = 0.0
    reason: str = ""
    rejected: int = 0
    error: Optional[str] = None

    def describe(self) -> str:
        if self.error:
            return self.error
        if self.reason:
            return "HTTP %d: %s" % (self.status, self.reason)
        return "HTTP %d" % (self.status,)


def gzip_bytes(data: bytes, level: int = 6) -> bytes:
    """Gzip *data* deterministically (``mtime=0``)."""
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", compresslevel=level, mtime=0) as gz:
        gz.write(data)
    return buffer.getvalue()


def parse_retry_after(value: Optional[str]) -> float:
    """Parse ``Retry-After`` as seconds or an HTTP date; ``0`` when unusable."""
    if not value:
        return 0.0
    text = value.strip()
    if not text:
        return 0.0
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        return max(0.0, seconds)
    try:
        parsed = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return 0.0
    if parsed is None:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return max(0.0, parsed.timestamp() - time.time())


class HttpTransport:
    """Sends one batch per HTTP request using a fresh connection."""

    def __init__(self, endpoint: str, api_key: str, compress: str = "gzip") -> None:
        parts = urlsplit(endpoint)
        self._scheme = parts.scheme.lower()
        self._host = parts.hostname or "localhost"
        self._port = parts.port
        self._base_path = (parts.path or "").rstrip("/")
        self._api_key = api_key
        self._compress = compress == "gzip"
        self._user_agent = SDK_RESOURCE

    def _connection(self, timeout: float) -> "http.client.HTTPConnection":
        if self._scheme == "https":
            return http.client.HTTPSConnection(self._host, self._port, timeout=timeout)
        return http.client.HTTPConnection(self._host, self._port, timeout=timeout)

    def post(self, path: str, body: bytes, batch_id: str, timeout: float) -> Result:
        """POST *body* to *path* and interpret the response (never raises)."""
        payload = gzip_bytes(body) if self._compress else body
        headers = {
            "Authorization": "Bearer " + self._api_key,
            "Content-Type": "application/json; charset=utf-8",
            "X-Golog-Batch-Id": batch_id,
            "User-Agent": self._user_agent,
            "Accept": "application/json",
        }
        if self._compress:
            headers["Content-Encoding"] = "gzip"
        connection = None
        try:
            connection = self._connection(timeout)
            connection.request("POST", self._base_path + path, body=payload, headers=headers)
            response = connection.getresponse()
            raw = response.read(MAX_RESPONSE_BYTES)
            status = int(response.status)
            reason = response.getheader("X-Golog-Reason") or ""
            retry_after = 0.0
            if status == 429:
                retry_after = parse_retry_after(response.getheader("Retry-After"))
            result = Result(status=status, reason=reason, retry_after=retry_after)
            if 200 <= status < 300:
                result.ok = True
                result.rejected = _count_rejected(raw)
                return result
            if not result.reason and raw:
                result.reason = _error_reason(raw)
            return result
        except (OSError, http.client.HTTPException, ValueError) as exc:
            return Result(error="%s: %s" % (type(exc).__name__, exc))
        finally:
            if connection is not None:
                try:
                    connection.close()
                except Exception:  # pragma: no cover - close never fails
                    pass


def _count_rejected(raw: bytes) -> int:
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return 0
    if not isinstance(document, dict):
        return 0
    rejected = document.get("rejected")
    return len(rejected) if isinstance(rejected, list) else 0


def _error_reason(raw: bytes) -> str:
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return ""
    if not isinstance(document, dict):
        return ""
    error = document.get("error")
    if not isinstance(error, dict):
        return ""
    code = str(error.get("code") or "").strip()
    message = str(error.get("message") or "").strip()
    return (code + " " + message).strip()
