"""Public API, configuration and self-diagnostics tests."""

from __future__ import annotations

import io
import os
import time

import pytest

import golog
from golog._config import Config, default_instance
from golog._sender import Hooks
from golog._version import __version__

from conftest import wait_until


def test_public_api_surface():
    for name in (
        "init",
        "Config",
        "get_client",
        "set_client",
        "shutdown",
        "stats",
        "flush",
        "Handler",
        "TraceLogFilter",
        "install",
        "start_span",
        "traced",
        "current_context",
        "wrap_executor",
        "copy_context_run",
        "inject",
        "extract",
        "TraceContext",
        "Span",
        "Client",
    ):
        assert hasattr(golog, name), name
    assert golog.__version__ == __version__
    assert golog.SDK_RESOURCE == "golog-python/" + __version__


def test_config_defaults():
    config = Config()
    assert config.min_level == 20
    assert config.batch_max_records == 500
    assert config.batch_max_bytes == 1024 * 1024
    assert config.flush_interval == 1.0
    assert config.queue_size == 10000
    assert config.compress == "gzip"
    assert config.timeout == 5.0
    assert config.max_retries == 5
    assert config.max_retry_age == 120.0
    assert config.trace_sample_ratio == 1.0
    assert config.always_report_error_spans is True
    assert config.enabled is True
    assert config.capture_caller == "auto"
    assert config.mask_keys == golog.DEFAULT_MASK_KEYS
    assert config.lang == "python"


def test_config_from_env():
    env = {
        "GOLOG_ENDPOINT": "https://logs.example.com",
        "GOLOG_API_KEY": "gl_prod_key",
        "GOLOG_SERVICE": "order-svc",
        "GOLOG_INSTANCE": "pod-1",
        "GOLOG_ENV": "prod",
        "GOLOG_VERSION": "1.4.2",
        "GOLOG_MIN_LEVEL": "warning",
        "GOLOG_BATCH_MAX_RECORDS": "100",
        "GOLOG_BATCH_MAX_BYTES": "2048",
        "GOLOG_FLUSH_INTERVAL": "0.5",
        "GOLOG_QUEUE_SIZE": "50",
        "GOLOG_COMPRESS": "none",
        "GOLOG_TIMEOUT": "2.5",
        "GOLOG_MAX_RETRIES": "2",
        "GOLOG_MAX_RETRY_AGE": "30",
        "GOLOG_TRACE_SAMPLE_RATIO": "0.25",
        "GOLOG_ALWAYS_REPORT_ERROR_SPANS": "false",
        "GOLOG_MASK_KEYS": "password,ssn",
        "GOLOG_ENABLED": "false",
        "GOLOG_CAPTURE_CALLER": "true",
    }
    config = Config.from_env(environ=env)
    assert config.endpoint == "https://logs.example.com"
    assert config.api_key == "gl_prod_key"
    assert config.service == "order-svc"
    assert config.instance == "pod-1"
    assert config.env == "prod"
    assert config.version == "1.4.2"
    assert config.min_level == golog.WARN
    assert config.batch_max_records == 100
    assert config.batch_max_bytes == 2048
    assert config.flush_interval == 0.5
    assert config.queue_size == 50
    assert config.compress == "none"
    assert config.timeout == 2.5
    assert config.max_retries == 2
    assert config.max_retry_age == 30.0
    assert config.trace_sample_ratio == 0.25
    assert config.always_report_error_spans is False
    assert config.mask_keys == ("password", "ssn")
    assert config.enabled is False
    assert config.capture_caller is True


def test_config_ignores_empty_env_values():
    env = {
        "GOLOG_MIN_LEVEL": "",
        "GOLOG_FLUSH_INTERVAL": "",
        "GOLOG_QUEUE_SIZE": "",
        "GOLOG_TRACE_SAMPLE_RATIO": "",
    }
    config = Config.from_env(environ=env)
    assert config.min_level == golog.INFO
    assert config.flush_interval == 1.0
    assert config.queue_size == 10000
    assert config.trace_sample_ratio == 1.0


def test_config_overrides_beat_env():
    env = {"GOLOG_SERVICE": "from-env", "GOLOG_ENDPOINT": "http://x", "GOLOG_API_KEY": "k"}
    config = Config.from_env(environ=env, service="override")
    assert config.service == "override"


def test_config_validation_errors():
    base = dict(endpoint="http://localhost", api_key="k", service="svc")
    Config(**base).validate()
    for overrides in (
        {"endpoint": ""},
        {"api_key": ""},
        {"service": ""},
        {"service": "."},
        {"service": ".."},
        {"service": "bad service name"},
        {"service": "s" * 129},
        {"endpoint": "localhost:8080"},
    ):
        options = dict(base)
        options.update(overrides)
        config = Config(**options)
        with pytest.raises(ValueError):
            config.validate()


def test_default_instance_is_host_pid():
    config = Config(endpoint="http://localhost", api_key="k", service="s")
    config.validate()
    assert config.instance == default_instance()
    assert config.auto_instance is True
    assert str(os.getpid()) in config.instance

    explicit = Config(
        endpoint="http://localhost", api_key="k", service="s", instance="fixed-1"
    )
    explicit.validate()
    assert explicit.instance == "fixed-1"
    assert explicit.auto_instance is False


def test_init_from_env(monkeypatch, collector):
    monkeypatch.setenv("GOLOG_ENDPOINT", collector.endpoint)
    monkeypatch.setenv("GOLOG_API_KEY", "env-key")
    monkeypatch.setenv("GOLOG_SERVICE", "env-svc")
    monkeypatch.setenv("GOLOG_INSTANCE", "env-1")
    client = golog.init(flush_interval=0.01)
    assert golog.get_client() is client
    assert client.service == "env-svc"
    assert client.instance == "env-1"
    client.emit_log({"ts_us": 1, "level": "ERROR", "msg": "env log"})
    assert client.flush(2.0)
    requests = collector.wait_requests(1, timeout=3.0)
    assert requests[0].document["resource"]["service"] == "env-svc"
    golog.shutdown(1.0)
    assert client.closed is True


def test_init_requires_configuration():
    with pytest.raises(ValueError):
        golog.init(endpoint="http://localhost", api_key="", service="svc")
    with pytest.raises(ValueError):
        golog.init(endpoint="http://localhost", api_key="k", service="")
    with pytest.raises(ValueError):
        golog.init(endpoint="http://localhost", api_key="k", service="bad name")


def test_init_closes_previous_client(collector):
    first = golog.init(collector.endpoint, "k", "svc", flush_interval=0.01)
    second = golog.init(collector.endpoint, "k", "svc", flush_interval=0.01)
    assert golog.get_client() is second
    assert first.closed is True
    golog.shutdown(1.0)


def test_stats_without_client():
    golog.set_client(None)
    snapshot = golog.stats()
    assert snapshot["enqueued"] == 0
    assert snapshot["enabled"] is False
    assert snapshot["closed"] is True
    assert golog.flush(0.1) is True


def test_shutdown_closes_clients(make_client):
    client = make_client()
    golog.set_client(client)
    golog.shutdown(1.0)
    assert client.closed is True
    assert golog.get_client() is None


def test_enabled_false_reports_nothing(make_client, post_hook):
    client = make_client(enabled=False, hooks=Hooks(post=post_hook))
    assert client.accepting() is False
    assert client.emit_log({"ts_us": 1, "level": "ERROR", "msg": "nope"}) is False
    assert client.flush(0.2)
    assert post_hook.calls == []
    assert client.stats()["enabled"] is False


def test_stats_keys(make_client, post_hook):
    client = make_client(hooks=Hooks(post=post_hook))
    client.emit_log({"ts_us": 1, "level": "INFO", "msg": "one"})
    assert client.flush(2.0)
    snapshot = client.stats()
    for key in (
        "enqueued",
        "dropped_queue",
        "dropped_retry",
        "dropped_rejected",
        "sent_batches",
        "sent_records",
        "retry_count",
        "last_error",
        "queued",
        "pending_batches",
        "pending_bytes",
        "service",
        "instance",
        "sdk",
    ):
        assert key in snapshot, key
    assert snapshot["sent_records"] == 1
    assert snapshot["sent_batches"] == 1


def test_self_diagnostics_are_rate_limited(make_client):
    stream = io.StringIO()
    hooks = Hooks(monitor_interval=0.02, stderr=stream)
    client = make_client(hooks=hooks)
    client._stats.inc("dropped_queue", 5)
    assert wait_until(lambda: "self-monitor" in stream.getvalue(), 3.0)
    lines = [line for line in stream.getvalue().splitlines() if "self-monitor" in line]
    assert len(lines) == 1
    assert "dropped_queue=5" in lines[0]
    # Nothing new happened -> no additional line on the next period.
    time.sleep(0.1)
    lines = [line for line in stream.getvalue().splitlines() if "self-monitor" in line]
    assert len(lines) == 1


def test_self_diagnostics_not_silenced_by_warn_marker(make_client):
    stream = io.StringIO()
    hooks = Hooks(monitor_interval=0.02, stderr=stream)
    client = make_client(hooks=hooks)
    client._stats.inc("dropped_queue", 3)
    assert client.take_dropped_marker() == 3
    assert wait_until(lambda: "self-monitor" in stream.getvalue(), 3.0)
    lines = [line for line in stream.getvalue().splitlines() if "self-monitor" in line]
    assert len(lines) == 1
    assert "dropped_queue=3" in lines[0]


def test_config_rejects_api_key_with_crlf():
    """LOW: CR/LF in api_key would allow header injection."""
    base = dict(endpoint="http://localhost", service="svc")
    for value in ("good\rbad", "good\nbad", "line\r\nbreak"):
        config = Config(api_key=value, **base)
        with pytest.raises(ValueError):
            config.validate()
    Config(api_key="normal-key", **base).validate()
