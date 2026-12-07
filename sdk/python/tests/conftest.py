"""Shared test fixtures: conformance vectors, a fake collector and clients."""

from __future__ import annotations

import gzip
import json
import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List

import pytest

import golog
from golog._client import Client
from golog._config import Config

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
VECTORS_PATH = os.path.join(REPO_ROOT, "sdk", "testdata", "protocol", "serialization.json")


def load_vectors() -> Dict[str, Any]:
    with open(VECTORS_PATH, "r", encoding="utf-8") as handle:
        return json.load(handle)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Request:
    def __init__(self, path: str, headers: Dict[str, str], body: bytes) -> None:
        self.path = path
        self.headers = headers
        self.raw_body = body

    @property
    def body(self) -> bytes:
        if self.headers.get("Content-Encoding") == "gzip":
            return gzip.decompress(self.raw_body)
        return self.raw_body

    @property
    def document(self) -> Dict[str, Any]:
        return json.loads(self.body.decode("utf-8"))


class FakeCollector:
    """A ``ThreadingHTTPServer`` recording ingestion requests."""

    def __init__(self) -> None:
        self.requests: List[Request] = []
        self.lock = threading.Lock()
        self.responses: List[Any] = []
        self.default_response = (202, {}, b'{"accepted": 1, "dropped": 0}')
        self.block = threading.Event()
        self.block.set()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _CollectorHandler)
        self._server.daemon_threads = True
        self._server.collector = self  # type: ignore[attr-defined]
        self._thread = threading.Thread(
            target=lambda: self._server.serve_forever(poll_interval=0.02),
            name="fake-collector",
            daemon=True,
        )
        self._thread.start()

    @property
    def endpoint(self) -> str:
        host, port = self._server.server_address[:2]
        return "http://%s:%d" % (host, port)

    def script(self, *responses: Any) -> None:
        with self.lock:
            self.responses.extend(responses)

    def next_response(self) -> Any:
        self.block.wait(10.0)
        with self.lock:
            if self.responses:
                response = self.responses.pop(0)
            else:
                response = self.default_response
        if callable(response):
            return response()
        return response

    def requests_copy(self) -> List[Request]:
        with self.lock:
            return list(self.requests)

    def wait_requests(self, count: int, timeout: float = 5.0) -> List[Request]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            requests = self.requests_copy()
            if len(requests) >= count:
                return requests
            time.sleep(0.005)
        return self.requests_copy()

    def document_at(self, index: int = 0) -> Dict[str, Any]:
        return self.requests_copy()[index].document

    def close(self) -> None:
        self.block.set()
        self._server.shutdown()
        self._server.server_close()


class _CollectorHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        headers = {key: value for key, value in self.headers.items()}
        request = Request(self.path, headers, body)
        collector = self.server.collector  # type: ignore[attr-defined]
        with collector.lock:
            collector.requests.append(request)
        status, extra_headers, response_body = collector.next_response()
        self.send_response(status)
        self.send_header("Content-Length", str(len(response_body)))
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(response_body)

    def log_message(self, *args: Any) -> None:
        pass


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


@pytest.fixture
def collector():
    server = FakeCollector()
    try:
        yield server
    finally:
        server.close()


@pytest.fixture
def make_client(collector):
    clients: List[Client] = []

    def factory(**overrides: Any) -> Client:
        options: Dict[str, Any] = {
            "endpoint": collector.endpoint,
            "api_key": "gl_test_key",
            "service": "test-svc",
            "instance": "test-1",
            "flush_interval": 0.01,
            "timeout": 2.0,
            "queue_size": 200,
            "compress": "none",
        }
        hooks = overrides.pop("hooks", None)
        options.update(overrides)
        client = Client(Config(**options), hooks=hooks)
        clients.append(client)
        return client

    yield factory
    for client in clients:
        try:
            client.close(0.5)
        except Exception:
            pass


@pytest.fixture(autouse=True)
def reset_default_client():
    yield
    golog.set_client(None)


@pytest.fixture
def post_hook():
    """A ``Hooks.post`` replacement collecting ``(path, body, batch_id)``."""

    class PostHook:
        def __init__(self) -> None:
            self.calls: List[Dict[str, Any]] = []
            self.responses: List[Any] = []
            self.default = (202, {}, b'{"accepted": 1}')

        def __call__(self, path: str, body: bytes, batch_id: str):
            from golog._transport import Result, _error_reason, parse_retry_after

            self.calls.append({"path": path, "body": body, "batch_id": batch_id})
            status, headers, raw = self.responses.pop(0) if self.responses else self.default
            reason = headers.get("X-Golog-Reason", "")
            if not reason and status >= 400 and raw:
                reason = _error_reason(raw)
            return Result(
                status=status,
                ok=200 <= status < 300,
                retry_after=parse_retry_after(headers.get("Retry-After")),
                reason=reason,
            )

        def documents(self) -> List[Dict[str, Any]]:
            return [json.loads(call["body"].decode("utf-8")) for call in self.calls]

    return PostHook()


@pytest.fixture
def fake_clock():
    return FakeClock()


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.005) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())
