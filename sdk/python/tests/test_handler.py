"""Handler / record mapping tests."""

from __future__ import annotations

import inspect
import logging
import time

import pytest

import golog
from golog._handler import Handler, TraceLogFilter
from golog._sender import Hooks


class ModuleLevelError(Exception):
    pass


@pytest.fixture
def logger():
    name = "golog-test-%d" % id(object())
    log = logging.getLogger(name)
    log.setLevel(1)  # accept custom levels below DEBUG in these tests
    log.propagate = False
    yield log
    for handler in list(log.handlers):
        log.removeHandler(handler)
        handler.close()


def _handler_for(logger, client, level=logging.NOTSET, **kwargs):
    handler = Handler(level=level, client=client, **kwargs)
    logger.addHandler(handler)
    return handler


def _logs(post_hook):
    records = []
    for document in post_hook.documents():
        records.extend(document.get("logs", []))
    return records


def test_level_mapping_through_handler(logger, make_client, post_hook):
    client = make_client(min_level="DEBUG", hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    for level in (5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 60):
        logger.log(level, "level-%d" % level)
    assert client.flush(2.0)
    logs = _logs(post_hook)
    levels = [log["level"] for log in logs]
    assert levels == [
        "DEBUG",
        "DEBUG",
        "DEBUG",
        "INFO",
        "INFO",
        "WARN",
        "WARN",
        "ERROR",
        "ERROR",
        "FATAL",
        "FATAL",
    ]
    assert all(isinstance(log["ts_us"], int) for log in logs)
    assert abs(logs[0]["ts_us"] - int(time.time() * 1e6)) < 10_000_000


def test_record_basics_and_extra_fields(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.info("hello %s", "world", extra={"order_id": 7, "user": {"id": 1, "tags": ["a"]}})
    assert client.flush(2.0)
    log = _logs(post_hook)[0]
    assert log["msg"] == "hello world"
    assert log["logger"] == logger.name
    assert log["thread"] == "MainThread"
    assert log["fields"] == {"order_id": 7, "user": '{"id":1,"tags":["a"]}'}
    # Standard LogRecord attributes never leak into fields.
    for key in ("args", "levelno", "pathname", "process", "module", "exc_info"):
        assert key not in log["fields"]


def test_exception_chain(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)

    try:
        try:
            raise ValueError("inner")
        except ValueError:
            raise ModuleLevelError("outer") from ValueError("cause")
    except ModuleLevelError:
        logger.exception("failed")

    assert client.flush(2.0)
    error = _logs(post_hook)[0]["error"]
    assert error["type"] == "test_handler.ModuleLevelError"
    assert error["message"] == "outer"
    assert "ValueError: cause" in error["stack"]
    assert "ModuleLevelError: outer" in error["stack"]
    assert "ValueError: cause" in error["stack"]
    assert "The above exception was the direct cause" in error["stack"]


def test_context_exception_chain(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    try:
        try:
            raise KeyError("first")
        except KeyError:
            raise RuntimeError("second")
    except RuntimeError:
        logger.error("boom", exc_info=True)
    assert client.flush(2.0)
    stack = _logs(post_hook)[0]["error"]["stack"]
    assert "During handling of the above exception" in stack
    assert "KeyError: 'first'" in stack


def test_caller_auto_only_warn_and_above(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.info("no caller")
    warning_line = inspect.currentframe().f_lineno + 1
    logger.warning("with caller")
    assert client.flush(2.0)
    info_log, warn_log = _logs(post_hook)
    assert "caller" not in info_log
    assert warn_log["caller"] == "test_handler.py:%d" % warning_line


def test_capture_caller_true(logger, make_client, post_hook):
    client = make_client(capture_caller=True, hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    line = inspect.currentframe().f_lineno + 1
    logger.info("info with caller")
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["caller"] == "test_handler.py:%d" % line


def test_capture_caller_false(logger, make_client, post_hook):
    client = make_client(capture_caller=False, hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.error("no caller configured")
    assert client.flush(2.0)
    assert "caller" not in _logs(post_hook)[0]


def test_caller_setting_on_handler_wins(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client, capture_caller=False)
    logger.error("still no caller")
    assert client.flush(2.0)
    assert "caller" not in _logs(post_hook)[0]


def test_masking_case_insensitive(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.warning(
        "secrets",
        extra={
            "password": "p",
            "Authorization": "Bearer abc",
            "db.Token": "t",
            "PASSWD": "x",
            "card": "4111",
            "cardType": "visa",
            "note": "ok",
        },
    )
    assert client.flush(2.0)
    fields = _logs(post_hook)[0]["fields"]
    assert fields["password"] == "***"
    assert fields["Authorization"] == "***"
    assert fields["db.Token"] == "***"
    assert fields["PASSWD"] == "***"
    assert fields["card"] == "***"
    assert fields["cardType"] == "visa"
    assert fields["note"] == "ok"


def test_field_limits(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    long_key = "k" * 65
    extra = {("key-%03d" % index): index for index in range(100)}
    extra[long_key] = "dropped"
    extra["big-1"] = "v" * 8000
    extra["big-2"] = "v" * 8000
    extra["big-3"] = "v" * 8000
    logger.warning("many fields", extra=extra)
    assert client.flush(2.0)
    fields = _logs(post_hook)[0]["fields"]
    assert len(fields) <= golog.MAX_FIELDS
    assert long_key not in fields
    total = sum(len(key) + len(str(value)) for key, value in fields.items())
    assert total <= golog.MAX_FIELDS_BYTES
    assert len(fields) < 100


def test_message_truncation_keeps_valid_utf8(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    payload = "中" * (golog.MAX_MSG_BYTES // 2)
    logger.warning(payload)
    assert client.flush(2.0)
    msg = _logs(post_hook)[0]["msg"]
    assert len(msg.encode("utf-8")) <= golog.MAX_MSG_BYTES
    assert msg.startswith("中中")
    msg.encode("utf-8").decode("utf-8")


def test_stack_truncation_keeps_head_and_tail(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)

    try:
        raise RuntimeError("A" * 40000 + "MARKER-END")
    except RuntimeError:
        logger.exception("big failure")
    assert client.flush(2.0)
    stack = _logs(post_hook)[0]["error"]["stack"]
    assert len(stack.encode("utf-8")) <= golog.MAX_STACK_BYTES
    assert "Traceback (most recent call last)" in stack
    assert "truncated" in stack
    assert "MARKER-END" in stack


def test_unicode_and_escapes_preserved(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    message = '中文 "quoted" \\ back\nline\ttab \x01 ctrl 😀'
    logger.info(message)
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["msg"] == message


def test_formatting_error_is_safe(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    handler = _handler_for(logger, client)
    record = logging.LogRecord(
        logger.name, logging.WARNING, "f.py", 1, "bad %(x)s", ({"y": 1},), None
    )
    handler.handle(record)
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["msg"] == "bad %(x)s"


def test_non_json_values_become_strings(logger, make_client, post_hook):
    class Weird:
        def __str__(self):
            return "weird-value"

    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.warning("weird", extra={"weird": Weird(), "data": b"bytes"})
    assert client.flush(2.0)
    fields = _logs(post_hook)[0]["fields"]
    assert fields["weird"] == "weird-value"
    assert fields["data"] == "bytes"


def test_trace_filter_injects_ids(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    with golog.start_span("parent", client=client) as span:
        logger.warning("inside span")
    assert client.flush(2.0)
    log = _logs(post_hook)[0]
    assert log["trace_id"] == span.trace_id
    assert log["span_id"] == span.span_id
    # Span batches are sent separately.
    documents = post_hook.documents()
    assert documents[0]["logs"][0]["trace_id"] == span.trace_id
    assert documents[1]["spans"][0]["trace_id"] == span.trace_id


def test_trace_filter_is_usable_on_user_handlers():
    record = logging.LogRecord("x", logging.WARNING, "f.py", 1, "m", (), None)
    with golog.start_span("s"):
        assert TraceLogFilter().filter(record) is True
        assert len(record.trace_id) == 32
        assert len(record.span_id) == 16
    record2 = logging.LogRecord("x", logging.WARNING, "f.py", 1, "m", (), None)
    assert TraceLogFilter().filter(record2) is True
    assert record2.trace_id == ""
    assert record2.span_id == ""


def test_handler_installs_trace_filter(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    handler = _handler_for(logger, client)
    assert any(isinstance(item, TraceLogFilter) for item in handler.filters)


def test_handler_swallows_client_errors(logger, make_client, post_hook, monkeypatch):
    client = make_client(hooks=Hooks(post=post_hook))

    def boom(_record):
        raise RuntimeError("boom")

    monkeypatch.setattr(client, "emit_log", boom)
    _handler_for(logger, client)
    logger.error("still safe")  # must not raise


def test_handler_never_raises_with_broken_record(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    handler = _handler_for(logger, client)

    class BadStr:
        def __str__(self):
            raise RuntimeError("nope")

    record = logging.LogRecord(
        logger.name, logging.ERROR, "f.py", 1, "msg %s", (BadStr(),), None
    )
    # getMessage() raises -> the handler falls back and still reports.
    handler.handle(record)
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["msg"] == "msg %s"


def test_user_format_can_use_trace_id(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))

    class RecordingHandler(logging.Handler):
        def __init__(self):
            super().__init__()
            self.records = []
            self.addFilter(TraceLogFilter())
            self.setFormatter(logging.Formatter("[%(trace_id)s] %(message)s"))

        def emit(self, record):
            self.records.append(self.format(record))

    recorder = RecordingHandler()
    logger.addHandler(recorder)
    try:
        with golog.start_span("formatted", client=client) as span:
            logger.warning("hello")
    finally:
        logger.removeHandler(recorder)
    assert recorder.records == ["[%s] hello" % span.trace_id]


def test_custom_mask_keys(logger, make_client, post_hook):
    client = make_client(mask_keys=("pin",), hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.warning("masks", extra={"pin": "1234", "password": "kept"})
    assert client.flush(2.0)
    fields = _logs(post_hook)[0]["fields"]
    assert fields["pin"] == "***"
    assert fields["password"] == "kept"


def test_dropped_marker_on_next_warn(logger, make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    client._stats.inc("dropped_queue", 3)
    logger.warning("first")
    logger.warning("second")
    assert client.flush(2.0)
    logs = _logs(post_hook)
    assert logs[0]["fields"] == {"dropped": 3}
    assert "fields" not in logs[1]


def test_min_level_filters_records(logger, make_client, post_hook):
    client = make_client(min_level="WARN", hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.info("dropped")
    logger.warning("kept")
    assert client.flush(2.0)
    logs = _logs(post_hook)
    assert [log["msg"] for log in logs] == ["kept"]


def test_handler_level_is_honoured(logger, make_client, post_hook):
    client = make_client(min_level="DEBUG", hooks=Hooks(post=post_hook))
    _handler_for(logger, client, level=logging.WARNING)
    logger.info("dropped by handler level")
    logger.warning("kept")
    assert client.flush(2.0)
    assert [log["msg"] for log in _logs(post_hook)] == ["kept"]


def test_install_is_idempotent(logger, make_client, post_hook):
    client = make_client(min_level="DEBUG", hooks=Hooks(post=post_hook))
    golog.install(logger, level=logging.INFO, client=client)
    golog.install(logger, level=logging.INFO, client=client)
    handlers = [h for h in logger.handlers if isinstance(h, golog.Handler)]
    assert len(handlers) == 1
    logger.info("installed")
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["msg"] == "installed"


def test_strict_level_name_is_sent_canonically(logger, make_client, post_hook):
    client = make_client(min_level="DEBUG", hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.critical("fatal")
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["level"] == "FATAL"


# ---------------------------------------------- regressions (W1/N-10, N-08, M21)
def test_lone_surrogates_are_replaced_not_dropped(logger, make_client, post_hook):
    """W1/N-10: surrogateescape text must not make the whole record unencodable."""
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    logger.warning("bad path %s", "/tmp/\udcff")
    logger.warning("bad field", extra={"path": "/tmp/\udcff"})
    assert client.flush(2.0)
    logs = _logs(post_hook)
    assert len(logs) == 2
    assert "\ufffd" in logs[0]["msg"]
    assert "\ufffd" in logs[1]["fields"]["path"]
    assert "\udcff" not in logs[0]["msg"]
    stats = client.stats()
    assert stats["dropped_queue"] == 0
    assert stats["internal_errors"] == 0


def test_internal_encoding_errors_are_counted_separately(
    logger, make_client, monkeypatch
):
    client = make_client()
    _handler_for(logger, client)

    def boom(*args, **kwargs):
        raise RuntimeError("encoder exploded")

    monkeypatch.setattr("golog._client.encode_log", boom)
    assert client.emit_log({"ts_us": 1, "level": "INFO", "msg": "x"}) is False
    snapshot = client.stats()
    assert snapshot["internal_errors"] == 1
    assert snapshot["dropped_queue"] == 0


def test_error_fields_are_truncated(logger, make_client, post_hook):
    """N-08: error.type/message/stack all obey the protocol limits."""
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    client.emit_log(
        {
            "ts_us": 1,
            "level": "ERROR",
            "msg": "bad",
            "error": {
                "type": "T" * 1000,
                "message": "m" * (golog.MAX_MSG_BYTES + 1000),
                "stack": "s" * (golog.MAX_STACK_BYTES + 1000),
            },
        }
    )
    assert client.flush(2.0)
    error = _logs(post_hook)[0]["error"]
    assert len(error["type"].encode("utf-8")) <= 255
    assert len(error["message"].encode("utf-8")) <= golog.MAX_MSG_BYTES
    assert len(error["stack"].encode("utf-8")) <= golog.MAX_STACK_BYTES


def test_handler_empty_mask_keys_disables_masking(logger, make_client, post_hook):
    """M21: Handler(mask_keys=()) must not fall back to the client defaults."""
    client = make_client(mask_keys=("password",), hooks=Hooks(post=post_hook))
    _handler_for(logger, client, mask_keys=())
    logger.warning("plain text", extra={"password": "kept"})
    assert client.flush(2.0)
    assert _logs(post_hook)[0]["fields"]["password"] == "kept"


def test_dropped_marker_survives_full_field_set(logger, make_client, post_hook):
    """M21: the fields.dropped marker must win the 64-field limit."""
    client = make_client(hooks=Hooks(post=post_hook))
    _handler_for(logger, client)
    client._stats.inc("dropped_queue", 2)
    extra = {("f%02d" % index): index for index in range(golog.MAX_FIELDS)}
    logger.warning("full", extra=extra)
    assert client.flush(2.0)
    fields = _logs(post_hook)[0]["fields"]
    assert fields.get("dropped") == 2
    assert len(fields) <= golog.MAX_FIELDS


def test_endpoint_path_prefix_is_kept(logger, make_client, collector):
    """A Collector mounted under a URL prefix (http.base_path) keeps it.

    The endpoint path is part of the base URL, so the SDK must post to
    <prefix>/api/v1/ingest/logs instead of dropping it.
    """
    client = make_client(endpoint=collector.endpoint + "/gologs")
    _handler_for(logger, client)
    logger.info("prefixed")
    assert client.flush(2.0)
    requests = collector.wait_requests(1)
    assert requests, "no request reached the fake collector"
    assert requests[0].path == "/gologs/api/v1/ingest/logs"
