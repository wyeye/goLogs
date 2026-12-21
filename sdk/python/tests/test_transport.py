"""Transport / batching / retry / lifecycle tests."""

from __future__ import annotations

import gzip
import os
import subprocess
import sys
import threading
import time

import pytest

import golog
from golog._config import Config
from golog._encode import SDK_RESOURCE, Resource
from golog._level import INFO, WARN
from golog._sender import Batch, Hooks, Sender
from golog._stats import Stats
from golog._transport import Result, gzip_bytes, parse_retry_after
from golog._ulid import is_valid_batch_id, new_batch_id

from conftest import wait_until


def _log(client, message="hello", level="INFO"):
    return client.emit_log({"ts_us": int(time.time() * 1e6), "level": level, "msg": message})


def _sender(cfg=None, hooks=None, stats=None, resource=None):
    options = dict(endpoint="http://127.0.0.1:1", api_key="k", service="s", instance="i")
    if cfg:
        options.update(cfg)
    config = Config(**options)
    config.validate()
    sender = Sender(
        config,
        resource or Resource(config.service, config.instance),
        stats or Stats(),
        transport=None,
        hooks=hooks or Hooks(),
    )
    return sender


# --------------------------------------------------------------------- units
def test_batch_id_is_ulid():
    value = new_batch_id()
    assert is_valid_batch_id(value)
    assert len(value) == 26
    ids = {new_batch_id() for _ in range(500)}
    assert len(ids) == 500
    assert not is_valid_batch_id("nope")


def test_parse_retry_after():
    assert parse_retry_after("3") == 3.0
    assert parse_retry_after("0") == 0.0
    assert parse_retry_after(None) == 0.0
    assert parse_retry_after("garbage") == 0.0
    assert parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") == 0.0


def test_gzip_roundtrip_and_determinism():
    payload = b'{"hello":"world"}'
    compressed = gzip_bytes(payload)
    assert gzip.decompress(compressed) == payload
    assert gzip_bytes(payload) == compressed  # mtime=0 -> deterministic


def test_backoff_growth_jitter_and_cap(fake_clock):
    hooks = Hooks(clock=fake_clock, backoff_base=0.2, max_backoff=30.0)
    sender = _sender(hooks=hooks)
    first = sender.backoff(1)
    assert 0.16 <= first <= 0.24
    assert sender.backoff(5) <= 30.0
    assert sender.backoff(100) == 30.0


def test_400_drops_without_retry(fake_clock):
    stats = Stats()
    sender = _sender(hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=400))), stats=stats)
    sender._dispatch(_batch(2), forced=False)
    snapshot = stats.snapshot()
    assert snapshot["dropped_rejected"] == 2
    assert snapshot["retry_count"] == 0
    assert sender._pending == []
    assert "400" in snapshot["last_error"]


def test_401_drops_and_pauses(fake_clock):
    stats = Stats()
    hooks = Hooks(clock=fake_clock, auth_pause=30.0, post=_post_result(Result(status=401)))
    sender = _sender(hooks=hooks, stats=stats)
    sender._dispatch(_batch(1), forced=False)
    snapshot = stats.snapshot()
    assert snapshot["dropped_rejected"] == 1
    assert sender._paused_until == fake_clock.now + 30.0
    assert sender._pending == []


def test_403_pauses_too(fake_clock):
    sender = _sender(hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=403))))
    sender._dispatch(_batch(1), forced=False)
    assert sender._paused_until == fake_clock.now + 30.0


def test_413_splits_in_half(fake_clock):
    stats = Stats()
    sender = _sender(hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=413))), stats=stats)
    batch = _batch(4)
    sender._dispatch(batch, forced=False)
    assert len(sender._pending) == 2
    assert sorted(len(part.items) for part in sender._pending) == [2, 2]
    assert all(part.kind == "log" for part in sender._pending)
    assert stats.snapshot()["retry_count"] == 2
    assert len({part.id for part in sender._pending}) == 2


def test_413_single_record_is_dropped(fake_clock):
    stats = Stats()
    sender = _sender(hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=413))), stats=stats)
    sender._dispatch(_batch(1), forced=False)
    assert stats.snapshot()["dropped_rejected"] == 1
    assert sender._pending == []


def test_429_uses_retry_after(fake_clock):
    stats = Stats()
    result = Result(status=429, retry_after=7.0, reason="rate")
    sender = _sender(hooks=Hooks(clock=fake_clock, post=_post_result(result)), stats=stats)
    batch = _batch(1)
    sender._dispatch(batch, forced=False)
    assert len(sender._pending) == 1
    assert sender._pending[0].next_at == fake_clock.now + 7.0
    assert stats.snapshot()["retry_count"] == 1


def test_max_retries_drops_batch(fake_clock):
    stats = Stats()
    sender = _sender(
        cfg={"max_retries": 3},
        hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=500))),
        stats=stats,
    )
    batch = _batch(2)
    for _ in range(4):
        sender._dispatch(batch, forced=False)
    snapshot = stats.snapshot()
    assert snapshot["retry_count"] == 3
    assert snapshot["dropped_retry"] == 2
    assert "retries" in snapshot["last_error"]


def test_max_retry_age_drops_batch(fake_clock):
    stats = Stats()
    sender = _sender(
        cfg={"max_retry_age": 60.0},
        hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=503))),
        stats=stats,
    )
    batch = _batch(1)
    fake_clock.advance(61.0)
    sender._dispatch(batch, forced=False)
    assert stats.snapshot()["dropped_retry"] == 1
    assert sender._pending == []


def test_retry_memory_budget_drops_oldest(fake_clock):
    stats = Stats()
    sender = _sender(
        cfg={"queue_size": 2, "batch_max_bytes": 100},
        hooks=Hooks(clock=fake_clock),
        stats=stats,
    )
    for _ in range(20):
        sender._push_pending(_batch(1, payload_size=200))
    assert stats.snapshot()["dropped_retry"] > 0
    budget = max(int(2 * 2 * sender._avg_rec_bytes), 100)
    assert sender._pending_bytes <= budget
    assert len(sender._pending) < 20


def test_queue_reserve_for_warn(fake_clock):
    stats = Stats()
    sender = _sender(cfg={"queue_size": 10}, hooks=Hooks(clock=fake_clock), stats=stats)
    for index in range(10):
        assert sender.offer("log", INFO, b"x%d" % index)
    assert not sender.offer("log", INFO, b"over")
    # WARN+ may use the 10% reserve (at least one slot).
    assert sender.offer("log", WARN, b"warn-1")
    assert not sender.offer("log", WARN, b"warn-2")
    snapshot = stats.snapshot()
    assert snapshot["enqueued"] == 11
    assert snapshot["dropped_queue"] == 2


# ------------------------------------------------------------------- batching
def test_batching_by_count(make_client, collector):
    client = make_client(batch_max_records=3, flush_interval=30.0)
    for index in range(7):
        _log(client, "msg-%d" % index)
    assert client.flush(3.0)
    assert wait_until(lambda: len(collector.requests_copy()) >= 3, 3.0)
    documents = [request.document for request in collector.requests_copy()]
    sizes = [len(document["logs"]) for document in documents]
    assert sizes == [3, 3, 1]
    messages = [log["msg"] for document in documents for log in document["logs"]]
    assert messages == ["msg-%d" % index for index in range(7)]
    assert all(is_valid_batch_id(document["batch_id"]) for document in documents)


def test_batching_by_bytes(make_client, collector):
    client = make_client(batch_max_records=100, batch_max_bytes=600, flush_interval=30.0)
    for _ in range(3):
        _log(client, "x" * 200)
    assert client.flush(3.0)
    assert wait_until(lambda: len(collector.requests_copy()) >= 2, 3.0)
    sizes = [len(request.document["logs"]) for request in collector.requests_copy()]
    assert sizes == [2, 1]


def test_batching_by_interval(make_client, collector):
    client = make_client(flush_interval=0.05)
    _log(client, "periodic")
    requests = collector.wait_requests(1, timeout=3.0)
    assert requests, "the interval flush did not fire"
    assert requests[0].document["logs"][0]["msg"] == "periodic"


def test_gzip_and_headers(make_client, collector):
    client = make_client(compress="gzip")
    _log(client, "compressed")
    assert client.flush(2.0)
    request = collector.wait_requests(1, timeout=3.0)[0]
    assert request.headers.get("Content-Encoding") == "gzip"
    assert request.headers.get("Authorization") == "Bearer gl_test_key"
    assert request.headers.get("Content-Type") == "application/json; charset=utf-8"
    assert request.headers.get("User-Agent") == SDK_RESOURCE
    document = request.document
    assert request.headers.get("X-Golog-Batch-Id") == document["batch_id"]
    assert document["v"] == 1
    assert document["resource"]["lang"] == "python"
    assert document["resource"]["sdk"] == SDK_RESOURCE
    assert document["logs"][0]["msg"] == "compressed"


def test_compress_none_has_no_encoding_header(make_client, collector):
    client = make_client(compress="none")
    _log(client, "plain")
    assert client.flush(2.0)
    request = collector.wait_requests(1, timeout=3.0)[0]
    assert "Content-Encoding" not in request.headers
    assert request.raw_body == request.body


def test_span_batches_use_span_endpoint(make_client, collector):
    client = make_client()
    with golog.start_span("op", client=client):
        pass
    assert client.flush(2.0)
    request = collector.wait_requests(1, timeout=3.0)[0]
    assert request.path == "/api/v1/ingest/spans"
    span = request.document["spans"][0]
    assert span["name"] == "op"
    assert span["kind"] == "INTERNAL"


# --------------------------------------------------------------------- retry
def test_retry_after_500(make_client, post_hook):
    post_hook.responses = [(500, {}, b"")]
    client = make_client(hooks=Hooks(post=post_hook, backoff_base=0.01))
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: len(post_hook.calls) >= 2, 5.0)
    assert client.flush(2.0)
    stats = client.stats()
    assert stats["retry_count"] == 1
    assert stats["sent_records"] == 1
    assert stats["dropped_retry"] == 0


def test_retry_honours_retry_after_header(make_client, post_hook):
    post_hook.responses = [(429, {"Retry-After": "0.12"}, b"")]
    client = make_client(hooks=Hooks(post=post_hook, retry_after_default=5.0, backoff_base=0.01))
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: len(post_hook.calls) == 1, 2.0)
    time.sleep(0.04)
    assert len(post_hook.calls) == 1, "Retry-After was not honoured"
    assert wait_until(lambda: len(post_hook.calls) >= 2, 5.0)
    assert client.flush(2.0)
    assert client.stats()["sent_records"] == 1


def test_retry_401_drops_and_pauses(make_client, post_hook):
    post_hook.responses = [(401, {}, b'{"error":{"code":"INVALID_KEY"}}')]
    client = make_client(hooks=Hooks(post=post_hook, auth_pause=30.0))
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: len(post_hook.calls) == 1, 2.0)
    time.sleep(0.05)
    assert len(post_hook.calls) == 1
    stats = client.stats()
    assert stats["dropped_rejected"] == 1
    assert "401" in stats["last_error"]
    # The sender is paused: new records are queued but not sent.
    _log(client, "during-pause")
    time.sleep(0.1)
    assert len(post_hook.calls) == 1
    assert client.close(0.5) is True


def test_retry_400_drops(make_client, post_hook):
    post_hook.responses = [(400, {}, b'{"error":{"code":"INVALID_JSON"}}')]
    client = make_client(hooks=Hooks(post=post_hook))
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: len(post_hook.calls) == 1, 2.0)
    time.sleep(0.05)
    assert len(post_hook.calls) == 1
    stats = client.stats()
    assert stats["dropped_rejected"] == 1
    assert "INVALID_JSON" in stats["last_error"]


def test_retry_413_splits(make_client, collector):
    collector.script(
        (413, {}, b""),
        (202, {}, b'{"accepted": 2}'),
        (202, {}, b'{"accepted": 2}'),
    )
    client = make_client(batch_max_records=4, flush_interval=30.0)
    for index in range(4):
        _log(client, "m%d" % index)
    assert client.flush(3.0)
    requests = collector.wait_requests(3, timeout=5.0)
    assert len(requests) >= 3
    sizes = [len(request.document["logs"]) for request in requests[:3]]
    assert sizes == [4, 2, 2]
    assert len({request.document["batch_id"] for request in requests[:3]}) == 3


def test_retry_exhaustion_drops(make_client, post_hook):
    post_hook.default = (500, {}, b"")
    client = make_client(hooks=Hooks(post=post_hook, backoff_base=0.001), max_retries=2)
    _log(client)
    assert wait_until(lambda: client.stats()["dropped_retry"] == 1, 5.0)
    assert len(post_hook.calls) == 3  # initial attempt + 2 retries
    assert client.stats()["sent_records"] == 0


def test_network_error_retries(make_client, post_hook):
    def boom(path, body, batch_id):
        raise OSError("connection refused")

    hooks = Hooks(post=boom, backoff_base=0.001)
    client = make_client(hooks=hooks, max_retries=1)
    _log(client)
    assert wait_until(lambda: client.stats()["dropped_retry"] == 1, 5.0)
    assert "connection" in client.stats()["last_error"].lower()


def test_transport_parses_error_reason(make_client, collector):
    collector.script((400, {}, b'{"error":{"code":"INVALID_JSON","message":"bad"}}'))
    client = make_client()
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: "INVALID_JSON" in client.stats()["last_error"], 3.0)
    assert client.stats()["dropped_rejected"] == 1


def test_transport_reports_rejected_records(make_client, collector):
    collector.script(
        (
            202,
            {},
            b'{"accepted":2,"dropped":0,"rejected":[{"index":1,"reason":"invalid_level"}]}',
        )
    )
    client = make_client()
    _log(client, "one")
    _log(client, "two")
    assert client.flush(2.0)
    assert wait_until(lambda: client.stats()["sent_records"] == 2, 3.0)
    assert client.stats()["dropped_rejected"] == 1
    assert "rejected" in client.stats()["last_error"]


def test_transport_honours_retry_after_header(make_client, collector):
    collector.script(
        (429, {"Retry-After": "0.05", "X-Golog-Reason": "rate"}, b""),
        (202, {}, b'{"accepted":1}'),
    )
    client = make_client()
    _log(client)
    assert client.flush(2.0)
    assert wait_until(lambda: len(collector.requests_copy()) == 1, 2.0)
    time.sleep(0.02)
    assert len(collector.requests_copy()) == 1
    assert wait_until(lambda: len(collector.requests_copy()) >= 2, 3.0)
    assert client.flush(2.0)
    assert client.stats()["sent_records"] == 1


# ------------------------------------------------------------------ lifecycle
def test_close_drains_queue(make_client, collector):
    client = make_client(flush_interval=30.0)
    for index in range(5):
        _log(client, "drain-%d" % index)
    assert client.close(3.0) is True
    requests = collector.wait_requests(1, timeout=3.0)
    assert len(requests) == 1
    assert len(requests[0].document["logs"]) == 5
    assert client.closed is True
    # The client no longer accepts records.
    assert _log(client, "after-close") is False


def test_close_abandons_when_collector_fails(make_client, post_hook):
    post_hook.default = (500, {}, b"")
    client = make_client(hooks=Hooks(post=post_hook, backoff_base=5.0))
    _log(client)
    assert client.close(0.2) is True
    assert client.stats()["dropped_retry"] >= 1


def test_flush_timeout_returns_false(make_client, collector):
    collector.block.clear()
    client = make_client(flush_interval=30.0, batch_max_records=1)
    _log(client, "first")
    assert wait_until(lambda: len(collector.requests_copy()) == 1, 3.0)
    _log(client, "second")
    time.sleep(0.02)
    assert client.flush(0.05) is False
    collector.block.set()
    assert client.flush(3.0) is True


def test_never_blocks_with_hanging_collector(make_client, collector):
    collector.block.clear()
    client = make_client(queue_size=10)
    start = time.monotonic()
    for index in range(500):
        _log(client, "blocked-%d" % index)
    elapsed = time.monotonic() - start
    assert elapsed < 1.0
    stats = client.stats()
    assert stats["dropped_queue"] > 0
    assert stats["queued"] <= 11
    collector.block.set()
    assert client.close(2.0) is True


def test_thread_safety_stress(make_client, collector):
    client = make_client(queue_size=5000, batch_max_records=100, flush_interval=0.005)
    errors = []

    def worker(worker_id):
        try:
            for index in range(50):
                _log(client, "w%d-%d" % (worker_id, index))
        except Exception as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    assert client.flush(5.0)
    assert wait_until(lambda: client.stats()["sent_records"] == 800, 10.0)
    stats = client.stats()
    assert stats["enqueued"] == 800
    assert stats["sent_records"] == 800
    assert stats["dropped_queue"] == 0
    received = 0
    for request in collector.requests_copy():
        received += len(request.document["logs"])
    assert received == 800


def test_close_is_idempotent(make_client):
    client = make_client()
    assert client.close(1.0) is True
    assert client.close(1.0) is True
    assert client.flush(0.1) is True


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_recreates_sender_and_instance(make_client, collector):
    client = make_client(flush_interval=0.01, instance="")
    _log(client, "parent")
    assert client.flush(2.0)
    assert wait_until(lambda: len(collector.requests_copy()) == 1, 3.0)

    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child process
        try:
            for index in range(2):
                _log(client, "child-%d" % index)
            ok = client.flush(3.0)
            os._exit(0 if ok else 3)
        except BaseException:
            os._exit(4)
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0

    requests = collector.wait_requests(2, timeout=5.0)
    assert len(requests) >= 2
    child_document = None
    for request in requests:
        document = request.document
        instance = document["resource"]["instance"]
        if instance.endswith("-%d" % pid):
            child_document = document
    assert child_document is not None, [r.document["resource"] for r in requests]
    assert {log["msg"] for log in child_document["logs"]} == {"child-0", "child-1"}


def test_atexit_flushes(tmp_path, collector):
    code = """
import logging
import golog

client = golog.init(%r, "key", "atexit-svc", instance="atexit-1", flush_interval=30.0)
logger = logging.getLogger("atexit-test")
logger.setLevel(logging.INFO)
logger.propagate = False
logger.addHandler(golog.Handler(level=logging.INFO, client=client))
logger.warning("atexit-message")
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [os.path.join(os.path.dirname(__file__), "..", "src"), env.get("PYTHONPATH", "")]
    )
    process = subprocess.run(
        [sys.executable, "-c", code % collector.endpoint],
        env=env,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert process.returncode == 0, process.stderr.decode()
    requests = collector.wait_requests(1, timeout=5.0)
    assert requests, "atexit did not flush the queue"
    messages = [log["msg"] for request in requests for log in request.document["logs"]]
    assert "atexit-message" in messages


def _batch(count, payload_size=40):
    item = b'{"ts_us":1,"level":"INFO","msg":"' + b"x" * payload_size + b'"}'
    items = [item] * count
    return Batch("log", new_batch_id(), items, sum(len(entry) for entry in items), 1000.0)


def _post_result(result):
    def post(path, body, batch_id):
        return result

    return post


# ------------------------------------------------------- regressions (CR-08/C3)
def test_flush_timeout_removes_waiter(fake_clock):
    """C3: a timed-out flush must not keep forcing retries forever."""
    sender = _sender(hooks=Hooks(clock=fake_clock))
    assert sender.flush(0.01) is False
    assert sender._flush_waiters == []


def test_flush_timeout_does_not_bypass_retry_backoff(make_client):
    """C3: one flush(0.05) must not turn a 503 into a retry storm."""
    entered = threading.Event()
    release = threading.Event()
    calls = []

    def post(path, body, batch_id):
        calls.append(batch_id)
        if len(calls) == 1:
            entered.set()
            release.wait(5.0)
        return Result(status=503)

    client = make_client(
        hooks=Hooks(post=post, backoff_base=5.0, max_backoff=30.0),
        batch_max_records=1,
        flush_interval=30.0,
        max_retries=5,
    )
    for index in range(45):
        _log(client, "outage-%d" % index)
    assert entered.wait(3.0)
    assert client.flush(0.05) is False
    release.set()
    # The fresh backlog drains, but retries must wait for the 5s backoff.
    assert wait_until(lambda: client.stats()["queued"] == 0, 3.0)
    time.sleep(0.2)
    stats = client.stats()
    assert stats["dropped_retry"] == 0, stats
    assert len(calls) == 45, len(calls)
    assert client.close(0.5) is True


def test_forced_round_attempts_each_pending_batch_once(fake_clock):
    """Flush/Close forced rounds use a snapshot, so a 503/413 retry is not
    dispatched again in the same round."""
    from golog._sender import _FlushWaiter

    stats = Stats()
    calls = []

    def post(path, body, batch_id):
        calls.append(batch_id)
        return Result(status=413)

    sender = _sender(
        cfg={"max_retries": 10},
        hooks=Hooks(clock=fake_clock, post=post),
        stats=stats,
    )
    batch = Batch("log", new_batch_id(), [b"a", b"b"], 2, fake_clock.now)
    sender._push_pending(batch)
    waiter = _FlushWaiter()
    sender._flush_waiters.append(waiter)
    sender._tick()
    # One attempt split the batch into two pending halves; neither half may be
    # retried inside the same forced round.
    assert len(calls) == 1
    assert len(sender._pending) == 2
    assert stats.snapshot()["dropped_retry"] == 0
    assert waiter.force is False


def test_tick_reports_more_ready_work(fake_clock):
    """HI-23: _tick() tells the run loop to continue without sleeping."""
    sender = _sender(
        cfg={"batch_max_records": 1},
        hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=202, ok=True))),
    )
    sender.offer("log", INFO, b"one")
    sender.offer("log", INFO, b"two")
    assert sender._tick() is True
    assert sender._tick() is False


def test_sender_drains_backlog_without_throttling(make_client, post_hook):
    """HI-23: a ready backlog drains in one tight loop, not one batch/tick."""
    client = make_client(
        batch_max_records=1,
        flush_interval=30.0,
        hooks=Hooks(post=post_hook),
    )
    start = time.monotonic()
    for index in range(30):
        _log(client, "drain-%d" % index)
    assert wait_until(lambda: client.stats()["sent_records"] == 30, 2.0)
    assert time.monotonic() - start < 0.5


@pytest.mark.parametrize("status", [404, 405, 415, 422])
def test_non_retryable_4xx_is_rejected(fake_clock, status):
    stats = Stats()
    sender = _sender(
        hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=status))),
        stats=stats,
    )
    sender._dispatch(_batch(2), forced=False)
    snapshot = stats.snapshot()
    assert snapshot["dropped_rejected"] == 2
    assert snapshot["retry_count"] == 0
    assert sender._pending == []


def test_408_is_retried(fake_clock):
    stats = Stats()
    sender = _sender(
        hooks=Hooks(clock=fake_clock, post=_post_result(Result(status=408))),
        stats=stats,
    )
    sender._dispatch(_batch(1), forced=False)
    assert len(sender._pending) == 1
    assert stats.snapshot()["retry_count"] == 1


def test_retry_after_is_capped_at_max_backoff(fake_clock):
    stats = Stats()
    sender = _sender(
        hooks=Hooks(
            clock=fake_clock,
            max_backoff=30.0,
            post=_post_result(Result(status=429, retry_after=3600.0)),
        ),
        stats=stats,
    )
    sender._dispatch(_batch(1), forced=False)
    assert len(sender._pending) == 1
    assert sender._pending[0].next_at <= fake_clock.now + 30.0


def test_retry_after_beyond_max_retry_age_drops_batch(fake_clock):
    stats = Stats()
    sender = _sender(
        cfg={"max_retry_age": 60.0},
        hooks=Hooks(
            clock=fake_clock,
            max_backoff=100.0,
            post=_post_result(Result(status=429, retry_after=50.0)),
        ),
        stats=stats,
    )
    batch = _batch(1)
    fake_clock.advance(20.0)  # 20s old + 50s delay > 60s max age
    sender._dispatch(batch, forced=False)
    assert stats.snapshot()["dropped_retry"] == 1
    assert sender._pending == []


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_with_sender_lock_held_does_not_deadlock(make_client):
    """CR-08: the child must not call close() on an inherited locked sender."""
    client = make_client(flush_interval=0.01)
    _log(client, "parent")
    assert client.flush(2.0)

    entered = threading.Event()
    release = threading.Event()

    def hold_sender_lock():
        with client._sender._cv:
            entered.set()
            release.wait(5.0)

    holder = threading.Thread(target=hold_sender_lock, daemon=True)
    holder.start()
    assert entered.wait(2.0)

    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child process
        try:
            _log(client, "child")
            ok = client.flush(3.0)
            os._exit(0 if ok else 3)
        except BaseException:
            os._exit(4)

    release.set()
    holder.join(2.0)
    deadline = time.monotonic() + 5.0
    status = None
    while time.monotonic() < deadline:
        waited, child_status = os.waitpid(pid, os.WNOHANG)
        if waited == pid:
            status = child_status
            break
        time.sleep(0.01)
    if status is None:
        os.kill(pid, 9)
        os.waitpid(pid, 0)
        pytest.fail("forked child deadlocked on the inherited sender lock")
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_resets_ulid_state(make_client):
    """CR-08: two same-millisecond children get distinct batch ids."""
    _client = make_client()
    fixed_ms = int(time.time() * 1000)
    parent_id = new_batch_id(fixed_ms)

    import warnings

    readers = []
    pids = []
    for _ in range(2):
        read_fd, write_fd = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # pragma: no cover - runs in the child process
            os.close(read_fd)
            try:
                value = new_batch_id(fixed_ms).encode("ascii")
                os.write(write_fd, value)
            except BaseException:
                os._exit(4)
            finally:
                os._exit(0)
        os.close(write_fd)
        readers.append(read_fd)
        pids.append(pid)

    ids = []
    for read_fd in readers:
        data = b""
        while len(data) < 26:
            chunk = os.read(read_fd, 26 - len(data))
            if not chunk:
                break
            data += chunk
        os.close(read_fd)
        ids.append(data.decode("ascii"))
    for pid in pids:
        _, status = os.waitpid(pid, 0)
        assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
    assert all(is_valid_batch_id(value) for value in ids), ids
    assert ids[0] != ids[1], ids
    assert parent_id not in ids
