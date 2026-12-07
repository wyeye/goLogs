#!/usr/bin/env python3
"""Assertions of the cross-language goLogs end-to-end test (scripts/e2e.sh).

The test drives Java (Boot 3 + Boot 2/JDK 8) -> Go -> Python through a real
``golog-server`` and then verifies the result through the public query API only:

* trace assembly and CLIENT->SERVER nesting (hot span index),
* log records correlated by ``trace_id`` with service/level/logger/caller and
  the protocol ``error`` object (hot path),
* the cold (S3 segment) path after ``POST /api/v1/ops/flush`` plus the chunk
  manifest listing,
* the service catalog and the usage statistics,
* Live Tail over Server-Sent Events.

Standard library only. Every check is printed in a summary table; the process
exits non-zero when a check fails (the e2e script then keeps the logs).
"""

from __future__ import annotations

import argparse
import datetime
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

# --------------------------------------------------------------------------
# HTTP helpers
# --------------------------------------------------------------------------

TRACE_ID_RE = re.compile(r"^[0-9a-f]{32}$")


class CheckFailed(AssertionError):
    """A failed expectation; the message ends up in the summary table."""


def http_json(method: str, url: str, token: str | None = None,
              payload: dict | None = None, timeout: float = 20.0):
    """Performs one JSON request and returns (status, headers, decoded body)."""
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            body = json.loads(raw.decode("utf-8")) if raw else None
            return response.status, dict(response.headers), body
    except urllib.error.HTTPError as err:
        raw = err.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            body = {"raw": raw.decode("utf-8", "replace")}
        return err.code, dict(err.headers), body


# --------------------------------------------------------------------------
# Check bookkeeping
# --------------------------------------------------------------------------

class Checker:
    """Runs named checks, records their outcome and prints a summary table."""

    def __init__(self) -> None:
        self.rows: list[tuple[str, str, str, int]] = []
        self.failures = 0

    def run(self, name: str, fn) -> bool:
        """Runs one check function; a raised CheckFailed marks it failed."""
        started = time.monotonic()
        try:
            detail = fn() or ""
        except CheckFailed as err:
            self.failures += 1
            self.rows.append((name, "FAIL", str(err), _elapsed_ms(started)))
            print("FAIL %s: %s" % (name, err), file=sys.stderr)
            return False
        except Exception as err:  # noqa: BLE001 - unexpected errors are failures too
            self.failures += 1
            self.rows.append((name, "FAIL", "%s: %s" % (type(err).__name__, err), _elapsed_ms(started)))
            print("FAIL %s: %r" % (name, err), file=sys.stderr)
            return False
        self.rows.append((name, "PASS", detail, _elapsed_ms(started)))
        print("PASS %s: %s" % (name, detail), file=sys.stderr)
        return True

    def print_summary(self) -> None:
        """Prints the result table (markdown-ish, fixed widths)."""
        name_width = max([len("CHECK")] + [len(row[0]) for row in self.rows])
        print()
        print("%-6s  %-*s  %-10s  %s" % ("RESULT", name_width, "CHECK", "TIME", "DETAIL"))
        print("%-6s  %-*s  %-10s  %s" % ("-" * 6, name_width, "-" * name_width, "-" * 10, "-" * 40))
        for name, result, detail, elapsed in self.rows:
            print("%-6s  %-*s  %-10s  %s" % (result, name_width, name, "%d ms" % elapsed, detail))
        passed = len(self.rows) - self.failures
        print()
        print("%d/%d checks passed" % (passed, len(self.rows)))


def _elapsed_ms(started: float) -> int:
    return int(round((time.monotonic() - started) * 1000))


# --------------------------------------------------------------------------
# The checks
# --------------------------------------------------------------------------

class E2E:
    """Holds the endpoints of one run and executes the assertions."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.base = args.base_url.rstrip("/")
        self.token = args.token

    # -- API shorthands ----------------------------------------------------

    def api(self, path: str, **params):
        query = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}, doseq=True)
        url = self.base + path + ("?" + query if query else "")
        status, _headers, body = http_json("GET", url, self.token)
        if status != 200:
            raise CheckFailed("GET %s -> HTTP %d: %s" % (path, status, _short(body)))
        return body

    def trace(self, trace_id: str):
        now = datetime.datetime.now(datetime.timezone.utc)
        return self.api("/api/v1/traces/" + trace_id,
                        **{"from": _rfc3339(now - datetime.timedelta(minutes=15)),
                           "to": _rfc3339(now + datetime.timedelta(minutes=2))})

    def logs(self, trace_id: str | None = None, service: str | None = None,
             level_min: str | None = None, minutes: int = 15):
        now = datetime.datetime.now(datetime.timezone.utc)
        params = {
            "from": _rfc3339(now - datetime.timedelta(minutes=minutes)),
            "to": _rfc3339(now + datetime.timedelta(minutes=2)),
            "limit": 200,
        }
        if trace_id:
            params["trace_id"] = trace_id
        if service:
            params["service"] = service
        if level_min:
            params["level_min"] = level_min
        return self.api("/api/v1/logs", **params)

    def flush(self) -> None:
        status, _headers, body = http_json("POST", self.base + "/api/v1/ops/flush", self.token)
        if status != 200:
            raise CheckFailed("POST /ops/flush -> HTTP %d: %s" % (status, _short(body)))

    # -- generic waiting ---------------------------------------------------

    def wait(self, description: str, fn, timeout: float = 60.0, interval: float = 0.5,
             flush_every: float = 0.0):
        """Polls fn until it returns a truthy value or the timeout expires."""
        deadline = time.monotonic() + timeout
        last_error: Exception | None = None
        next_flush = time.monotonic() + flush_every if flush_every else 0.0
        while True:
            try:
                value = fn()
                if value:
                    return value
            except urllib.error.URLError as err:  # server still starting
                last_error = err
            except CheckFailed as err:
                last_error = err
            if time.monotonic() >= deadline:
                raise CheckFailed("timed out after %.0fs waiting for %s (last: %s)"
                                  % (timeout, description, last_error))
            if flush_every and time.monotonic() >= next_flush:
                try:
                    self.flush()
                except CheckFailed as err:
                    last_error = err
                next_flush = time.monotonic() + flush_every
            time.sleep(interval)


def _rfc3339(moment: datetime.datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _short(value, limit: int = 300) -> str:
    if isinstance(value, bytes):
        text = value.decode("utf-8", "replace")
    elif isinstance(value, str):
        text = value
    else:
        text = json.dumps(value)
    return text if len(text) <= limit else text[:limit] + "..."


def _request(url: str, timeout: float = 20.0):
    """GET a URL and return (status, headers, body bytes)."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers), err.read()


def _by_service(spans, service: str, kind: str | None = None):
    for span in spans:
        if span["service"] != service:
            continue
        if kind is not None and span["kind"] != kind:
            continue
        return span
    return None


def _require(condition, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


# --------------------------------------------------------------------------
# Individual checks
# --------------------------------------------------------------------------

APP_NAME = "t15-e2e"


def check_admin(e2e: E2E, args: argparse.Namespace) -> None:
    """Creates (or reuses) the application and issues a fresh ingest key.

    The e2e script calls this twice -- once before the services start (they need
    the key in their environment) and once as the first check -- so an already
    existing application is looked up instead of failing with CONFLICT.
    """
    status, _headers, app = http_json("POST", e2e.base + "/api/v1/apps", e2e.token,
                                      {"name": APP_NAME, "description": "cross-language e2e"})
    if status == 409:
        status, _headers, listing = http_json("GET", e2e.base + "/api/v1/apps?limit=100", e2e.token)
        _require(status == 200, "list apps -> HTTP %d" % status)
        matches = [item for item in listing["items"] if item["name"] == APP_NAME]
        _require(matches, "the app exists but is not listed")
        app = matches[0]
    else:
        _require(status == 201, "create app -> HTTP %d: %s" % (status, _short(app)))
    status, _headers, key = http_json("POST", e2e.base + "/api/v1/apps/%s/keys" % app["id"],
                                      e2e.token, {"env": "dev"})
    _require(status == 201, "issue key -> HTTP %d: %s" % (status, _short(key)))
    plaintext = key.get("plaintext") or ""
    _require(plaintext.startswith("gl_dev_"), "unexpected key format: %r" % plaintext)
    with open(args.key_file, "w", encoding="utf-8") as fh:
        fh.write(plaintext)
    # The list endpoint must show the app with its key.
    status, _headers, apps = http_json("GET", e2e.base + "/api/v1/apps", e2e.token)
    _require(status == 200 and any(item["id"] == app["id"] for item in apps["items"]),
             "created app is not listed")
    return None


def check_happy_trace(e2e: E2E) -> tuple[str, dict]:
    """GET /api/order/42 on the gateway and verify the assembled trace."""
    status, headers, body = _request(e2e.args.gateway_url + "/api/order/42")
    _require(status == 200, "GET /api/order/42 -> HTTP %d: %s" % (status, _short(body)))
    trace_id = _header(headers, "x-trace-id")
    _require(bool(trace_id) and TRACE_ID_RE.match(trace_id),
             "missing/invalid X-Trace-Id header: %r" % trace_id)
    order = json.loads(body.decode("utf-8"))
    _require(order.get("status") == "CONFIRMED", "unexpected order body: %s" % _short(order))

    def assembled():
        # The spans of the three services arrive in separate ingest batches, so
        # the hot index makes the trace visible incrementally: wait for all of it.
        candidate = e2e.trace(trace_id)
        services = set(candidate["services"])
        if ({"java-gateway", "go-inventory", "py-pricing"} <= services
                and candidate["span_count"] >= 5
                and candidate["incomplete"] is False):
            return candidate
        return None

    detail = e2e.wait("assembled trace %s" % trace_id, assembled, timeout=60)
    spans = detail["spans"]
    _require(detail["trace_id"] == trace_id, "trace id mismatch")
    # ONE trace tree spans every service: apart from the root, every span has
    # its parent inside this same trace (the API only assembles the requested
    # trace id, so a missing link would show up as an orphan / own root here).
    by_id = {span["span_id"]: span for span in spans}
    for span in spans[1:]:
        _require(span.get("parent_span_id") in by_id,
                 "span %s (%s/%s) is not linked to this trace: parent %r"
                 % (span.get("span_id"), span.get("service"), span.get("kind"),
                    span.get("parent_span_id")))
    services = set(detail["services"])
    for want in ("java-gateway", "go-inventory", "py-pricing"):
        _require(want in services, "service %s missing from trace %s (got %s)" % (want, trace_id, sorted(services)))
    _require(detail["incomplete"] is False, "trace reported incomplete=True")
    _require(detail["orphan_count"] == 0, "trace reported %d orphan span(s)" % detail["orphan_count"])
    _require(detail["span_count"] >= 5, "expected >=5 spans, got %d" % detail["span_count"])

    root = spans[0]
    _require(root["depth"] == 0 and root["parent_span_id"] == "", "first span is not the root")
    _require(root["service"] == "java-gateway" and root["kind"] == "SERVER",
             "root span is %s/%s, want java-gateway/SERVER" % (root["service"], root["kind"]))

    go_server = _by_service(spans, "go-inventory", "SERVER")
    py_server = _by_service(spans, "py-pricing", "SERVER")
    _require(go_server is not None, "go-inventory SERVER span missing")
    _require(py_server is not None, "py-pricing SERVER span missing")
    _require(go_server["name"] == "GET /inventory/{id}",
             "go span name is not the route template: %r" % go_server["name"])
    _require(py_server["name"] == "GET /price/<item_id>",
             "python span name is not the route template: %r" % py_server["name"])

    # CLIENT -> SERVER nesting: each SERVER span's parent is the caller's CLIENT span.
    go_parent = by_id.get(go_server["parent_span_id"])
    _require(go_parent is not None, "go-inventory SERVER span has no parent")
    _require(go_parent["kind"] == "CLIENT" and go_parent["service"] == "java-gateway",
             "go-inventory SERVER parent is %s/%s, want java-gateway/CLIENT"
             % (go_parent["service"], go_parent["kind"]))
    py_parent = by_id.get(py_server["parent_span_id"])
    _require(py_parent is not None, "py-pricing SERVER span has no parent")
    _require(py_parent["kind"] == "CLIENT" and py_parent["service"] == "go-inventory",
             "py-pricing SERVER parent is %s/%s, want go-inventory/CLIENT"
             % (py_parent["service"], py_parent["kind"]))
    # The gateway's own CLIENT span hangs off the request's SERVER/INTERNAL span.
    _require(_by_service(spans, "java-gateway", "INTERNAL") is not None,
             "the @Traced INTERNAL span of the gateway is missing")
    java_client = _by_service(spans, "java-gateway", "CLIENT")
    _require(java_client is not None, "java-gateway CLIENT span missing")
    java_parent = by_id.get(java_client["parent_span_id"])
    _require(java_parent is not None and java_parent["service"] == "java-gateway"
             and java_parent["kind"] in ("SERVER", "INTERNAL"),
             "java-gateway CLIENT span is not nested in the gateway request")
    return trace_id, detail


def check_hot_logs(e2e: E2E, trace_id: str) -> dict:
    """Logs of the happy trace on the hot path: all three services, WARN level."""
    def hot():
        response = e2e.logs(trace_id=trace_id)
        items = response["items"]
        warns = {item["service"] for item in items if item["level"] in ("WARN", "ERROR", "FATAL")}
        if {"java-gateway", "go-inventory", "py-pricing"} <= warns:
            return response
        return None

    response = e2e.wait("WARN+ logs of trace %s" % trace_id, hot, timeout=45)
    _require(response["stats"]["path"] == "mixed",
             "trace_id query should use the mixed path, got %r" % response["stats"]["path"])
    _require(response["stats"].get("scanned_segments", 0) == 0,
             "expected no sealed segments yet (hot path), scanned %s"
             % response["stats"].get("scanned_segments"))
    items = [item for item in response["items"] if item.get("trace_id") == trace_id]
    _require(len(items) >= 3, "expected >=3 correlated records, got %d" % len(items))

    for service in ("java-gateway", "go-inventory", "py-pricing"):
        records = [item for item in items if item["service"] == service]
        _require(records, "no log record of %s in trace %s" % (service, trace_id))
        for record in records:
            _require(record["level"] in ("WARN", "ERROR", "FATAL"),
                     "%s record has level %s, want WARN+" % (service, record["level"]))
            _require(bool(record.get("span_id")), "%s record has no span_id" % service)
            # The SDKs that have a logger name must ship it; Go has none.
            if service != "go-inventory":
                _require(bool(record.get("logger")), "%s record has no logger" % service)
            _require(":" in (record.get("caller") or ""),
                     "%s record has no file:line caller (got %r)" % (service, record.get("caller")))
    java = [item for item in items if item["service"] == "java-gateway"][0]
    _require(java["logger"].startswith("cn.wyeye.golog.examples.gateway"),
             "unexpected java logger: %r" % java["logger"])
    _require(java["caller"].endswith(".java") or ".java:" in java["caller"],
             "java caller is not a java file: %r" % java["caller"])
    return response


def check_error_trace(e2e: E2E) -> str:
    """GET /api/order/boom: every service logs an ERROR with a stack."""
    status, headers, body = _request(e2e.args.gateway_url + "/api/order/boom")
    _require(status == 502, "GET /api/order/boom -> HTTP %d: %s" % (status, _short(body)))
    trace_id = _header(headers, "x-trace-id")
    _require(bool(trace_id) and TRACE_ID_RE.match(trace_id),
             "missing/invalid X-Trace-Id header on the error path: %r" % trace_id)

    def with_stacks():
        response = e2e.logs(trace_id=trace_id)
        errors = [item for item in response["items"]
                  if item["service"] in ("java-gateway", "go-inventory", "py-pricing")
                  and item["level"] == "ERROR" and (item.get("error") or {}).get("stack")]
        if {item["service"] for item in errors} >= {"java-gateway", "go-inventory", "py-pricing"}:
            return errors
        return None

    errors = e2e.wait("ERROR+stack logs of trace %s" % trace_id, with_stacks, timeout=45)
    for record in errors:
        error = record.get("error") or {}
        _require(bool(error.get("type")), "%s ERROR has no error.type" % record["service"])
        _require(bool(error.get("message")), "%s ERROR has no error.message" % record["service"])
        _require(len(error.get("stack") or "") > 20,
                 "%s ERROR stack is too short (%d bytes)"
                 % (record["service"], len(error.get("stack") or "")))
        _require(record["trace_id"] == trace_id, "%s ERROR has the wrong trace_id" % record["service"])

    def errored_trace():
        candidate = e2e.trace(trace_id)
        if not {"java-gateway", "go-inventory", "py-pricing"} <= set(candidate["services"]):
            return None
        if not any(span["status"] == "ERROR" for span in candidate["spans"]):
            return None
        return candidate

    detail = e2e.wait("error trace detail", errored_trace, timeout=60)
    statuses = {span["status"] for span in detail["spans"]}
    _require("ERROR" in statuses, "no span of the error trace is marked ERROR (got %s)" % statuses)
    return trace_id


def check_flush_and_chunks(e2e: E2E) -> int:
    """POST /ops/flush until the chunk manifest lists a committed log segment."""
    def chunks():
        now = datetime.datetime.now(datetime.timezone.utc)
        response = e2e.api("/api/v1/ops/chunks",
                           **{"from": _rfc3339(now - datetime.timedelta(hours=1)),
                              "to": _rfc3339(now + datetime.timedelta(minutes=2))})
        committed = [item for item in response["items"] if item["state"] == "COMMITTED"]
        if committed:
            return committed
        return None

    committed = e2e.wait("committed segments in /ops/chunks", chunks, timeout=60,
                         interval=1.0, flush_every=2.0)
    kinds = {item["kind"] for item in committed}
    _require("log" in kinds, "no committed log segment (kinds: %s)" % sorted(kinds))
    for item in committed:
        _require(item["rows"] > 0, "segment %s has no rows" % item["segment_id"])
        _require(bool(item["s3_key"]), "segment %s has no s3_key" % item["segment_id"])
    return len(committed)


def check_cold_logs(e2e: E2E, happy_trace: str) -> dict:
    """INFO records of the cold path, and the mixed trace query after the flush."""
    def cold():
        body = e2e.logs(service="java-gateway", level_min="INFO", minutes=30)
        return body if body["items"] else None

    response = e2e.wait("cold INFO logs of java-gateway", cold, timeout=60,
                        interval=1.0, flush_every=2.0)
    _require(response["stats"]["path"] == "cold",
             "level_min=INFO should route to the cold path, got %r" % response["stats"]["path"])
    _require(response["stats"].get("scanned_segments", 0) >= 1,
             "cold query scanned no segment")
    infos = [item for item in response["items"] if item["level"] == "INFO"]
    _require(infos, "cold query returned no INFO record")
    _require(any(item["service"] == "java-gateway" for item in infos),
             "cold INFO records are not from java-gateway")
    _require(any(item.get("logger", "").endswith("OrderController") for item in infos),
             "cold INFO records do not carry the java logger name")

    # The happy trace must now also serve its INFO records (cold leg of the
    # mixed route), i.e. one record per service at INFO level.
    def mixed():
        body = e2e.logs(trace_id=happy_trace, level_min="INFO")
        infos = {item["service"] for item in body["items"] if item["level"] == "INFO"}
        if {"java-gateway", "go-inventory", "py-pricing"} <= infos:
            return body
        return None

    mixed_response = e2e.wait("INFO records of trace %s" % happy_trace, mixed, timeout=60,
                              interval=1.0, flush_every=2.0)
    _require(mixed_response["stats"]["path"] == "mixed",
             "trace_id query should be mixed, got %r" % mixed_response["stats"]["path"])
    for item in mixed_response["items"]:
        _require(item["trace_id"] == happy_trace, "mixed query returned a foreign record")
    py = [item for item in mixed_response["items"]
          if item["service"] == "py-pricing" and item["level"] == "INFO"
          and item["msg"] == "pricing computed"]
    _require(py, "the python 'pricing computed' INFO record is missing from the trace")
    _require(py[0]["logger"] == "py_pricing.app", "unexpected python logger: %r" % py[0]["logger"])
    return mixed_response


def check_catalog(e2e: E2E) -> None:
    """GET /services lists every service; /stats/overview returns data points."""
    required = {"java-gateway", "go-inventory", "py-pricing", "java-legacy"}

    def services():
        now = datetime.datetime.now(datetime.timezone.utc)
        body = e2e.api("/api/v1/services",
                       **{"from": _rfc3339(now - datetime.timedelta(hours=2)),
                          "to": _rfc3339(now + datetime.timedelta(minutes=2))})
        names = {item["name"] for item in body["items"]}
        if required <= names:
            return body
        return None

    body = e2e.wait("service catalog", services, timeout=45)
    for item in body["items"]:
        _require(item["last_seen_us"] > 0, "service %s has no last_seen_us" % item["name"])
        if item["name"] in required:
            _require(item["log_count"] > 0, "service %s has no logs" % item["name"])
            _require(item["instance_count"] >= 1, "service %s has no instance" % item["name"])
    langs = set()
    for item in body["items"]:
        langs.update(item.get("langs") or [])
    for lang in ("java", "go", "python"):
        _require(lang in langs, "language %s not reported (got %s)" % (lang, sorted(langs)))

    def stats():
        now = datetime.datetime.now(datetime.timezone.utc)
        body = e2e.api("/api/v1/stats/overview",
                       **{"from": _rfc3339(now - datetime.timedelta(hours=2)),
                          "to": _rfc3339(now + datetime.timedelta(minutes=2)), "step": "1h"})
        if body["series"] and sum(point["log_count"] for point in body["series"]) > 0:
            return body
        return None

    overview = e2e.wait("stats overview", stats, timeout=45)
    _require(len(overview["series"]) >= 1, "stats overview returned no point")
    _require(overview["step"] == "1h", "unexpected stats step: %r" % overview["step"])


def check_live_tail(e2e: E2E) -> str:
    """Live Tail: subscribe to go-inventory, trigger a request, receive the event."""
    query = urllib.parse.urlencode({"service": "go-inventory", "token": e2e.token})
    url = e2e.base + "/api/v1/logs/stream?" + query
    events: list[tuple[str, dict]] = []
    errors: list[BaseException] = []
    state: dict[str, str] = {"trigger": ""}

    def reader() -> None:
        try:
            with urllib.request.urlopen(url, timeout=40) as response:
                kind = ""
                deadline = time.monotonic() + 30.0
                for raw in response:
                    line = raw.decode("utf-8", "replace").strip()
                    if line.startswith("event:"):
                        kind = line[len("event:"):].strip()
                    elif line.startswith("data:"):
                        try:
                            payload = json.loads(line[len("data:"):].strip())
                        except ValueError:
                            payload = None
                        if isinstance(payload, dict):
                            events.append((kind, payload))
                            # Unrelated live logs may arrive first; keep reading
                            # until the event of the triggered request appears.
                            trigger = state["trigger"]
                            if (trigger and kind == "log"
                                    and payload.get("service") == "go-inventory"
                                    and payload.get("trace_id") == trigger):
                                return
                    if time.monotonic() > deadline:
                        return
        except BaseException as err:  # noqa: BLE001 - reported as a failed check
            errors.append(err)

    thread = threading.Thread(target=reader, name="e2e-live-tail", daemon=True)
    thread.start()
    # The query node subscribes lazily; give it a moment before the trigger.
    time.sleep(2.0)
    status, headers, body = _request(e2e.args.inventory_url + "/inventory/3")
    _require(status == 200, "live-tail trigger -> HTTP %d: %s" % (status, _short(body)))
    trigger_trace = _header(headers, "x-trace-id")
    state["trigger"] = trigger_trace
    thread.join(timeout=25)
    _require(events, "no Live Tail event received (errors: %s)" % (errors or "none"))
    log_events = [payload for kind, payload in events if kind == "log"]
    _require(log_events, "Live Tail sent %d event(s) but none of kind 'log'" % len(events))
    match = [event for event in log_events
             if event.get("service") == "go-inventory" and event.get("trace_id") == trigger_trace]
    _require(match, "no Live Tail event for the triggered request (wanted trace %s, got %s)"
             % (trigger_trace, [(e.get("service"), e.get("trace_id")) for e in log_events[:3]]))
    return trigger_trace


def check_legacy_trace(e2e: E2E) -> str:
    """The Boot 2 / JDK 8 service produces a trace that joins the other services."""
    status, headers, body = _request(e2e.args.legacy_url + "/legacy/order/7")
    _require(status == 200, "GET /legacy/order/7 -> HTTP %d: %s" % (status, _short(body)))
    trace_id = _header(headers, "x-trace-id")
    _require(bool(trace_id) and TRACE_ID_RE.match(trace_id),
             "missing/invalid X-Trace-Id header from java-legacy: %r" % trace_id)
    def legacy_assembled():
        candidate = e2e.trace(trace_id)
        if not {"java-legacy", "java-gateway", "go-inventory", "py-pricing"} <= set(candidate["services"]):
            return None
        if candidate["spans"][0]["service"] != "java-legacy":
            return None
        return candidate

    detail = e2e.wait("legacy trace detail", legacy_assembled, timeout=60)
    by_id = {span["span_id"]: span for span in detail["spans"]}
    for span in detail["spans"][1:]:
        _require(span.get("parent_span_id") in by_id,
                 "legacy span %s (%s/%s) is not linked to this trace: parent %r"
                 % (span.get("span_id"), span.get("service"), span.get("kind"),
                    span.get("parent_span_id")))
    services = set(detail["services"])
    for want in ("java-legacy", "java-gateway", "go-inventory", "py-pricing"):
        _require(want in services, "service %s missing from the legacy trace (got %s)"
                 % (want, sorted(services)))
    root = detail["spans"][0]
    _require(root["service"] == "java-legacy" and root["kind"] == "SERVER",
             "legacy trace root is %s/%s" % (root["service"], root["kind"]))
    gateway_server = _by_service(detail["spans"], "java-gateway", "SERVER")
    _require(gateway_server is not None, "java-gateway SERVER span missing")
    parent = by_id.get(gateway_server["parent_span_id"])
    _require(parent is not None and parent["service"] == "java-legacy" and parent["kind"] == "CLIENT",
             "java-gateway SERVER span is not a child of the java-legacy CLIENT span")

    # Its INFO records (cold path) must be retrievable after another flush.
    def legacy_logs():
        response = e2e.logs(trace_id=trace_id)
        if any(item["service"] == "java-legacy" and item["level"] == "INFO"
               for item in response["items"]):
            return response
        return None

    logs = e2e.wait("logs of the legacy trace", legacy_logs, timeout=60, interval=1.0,
                    flush_every=2.0)
    record = [item for item in logs["items"]
              if item["service"] == "java-legacy" and item["level"] == "INFO"][0]
    _require(record.get("logger") == "cn.wyeye.golog.examples.legacy.LegacyController",
             "unexpected legacy logger: %r" % record.get("logger"))
    _require("LegacyController.java:" in (record.get("caller") or ""),
             "legacy caller is not LegacyController.java: %r" % record.get("caller"))
    return trace_id


def _header(headers: dict, name: str) -> str:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return ""


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-url", required=True, help="golog-server base URL")
    parser.add_argument("--token", required=True, help="console token")
    # Required for the assertions, unused by --admin-only.
    parser.add_argument("--gateway-url", default="", help="java-gateway base URL")
    parser.add_argument("--legacy-url", default="", help="java-legacy base URL")
    parser.add_argument("--inventory-url", default="", help="go-inventory base URL")
    parser.add_argument("--pricing-url", default="", help="py-pricing base URL")
    parser.add_argument("--key-file", required=True,
                        help="where to write the plaintext API key for the services")
    parser.add_argument("--admin-only", action="store_true",
                        help="only create the app/key (used before starting the services)")
    args = parser.parse_args(argv)

    checker = Checker()
    e2e = E2E(args)

    if not checker.run("admin-app-key", lambda: check_admin(e2e, args)):
        checker.print_summary()
        return 1
    if args.admin_only:
        checker.print_summary()
        return 0
    missing = ["--" + name.replace("_", "-")
               for name in ("gateway_url", "legacy_url", "inventory_url", "pricing_url")
               if not getattr(args, name)]
    if missing:
        parser.error("missing required argument(s) for the assertions: " + ", ".join(missing))

    state: dict[str, object] = {}

    def step_happy() -> str:
        trace_id, detail = check_happy_trace(e2e)
        state["happy_trace"] = trace_id
        return ("trace=%s spans=%d services=%s duration=%dus"
                % (trace_id, detail["span_count"], ",".join(detail["services"]),
                   detail["duration_us"]))

    def step_error() -> str:
        return "error trace=%s (3 services logged ERROR+stack)" % check_error_trace(e2e)

    def step_hot_logs() -> str:
        trace_id = state.get("happy_trace")
        if not trace_id:
            raise CheckFailed("the happy trace is unavailable (previous check failed)")
        response = check_hot_logs(e2e, str(trace_id))
        return "%d hot records, path=%s" % (len(response["items"]), response["stats"]["path"])

    def step_flush() -> str:
        return "%d committed segment(s)" % check_flush_and_chunks(e2e)

    def step_cold() -> str:
        trace_id = state.get("happy_trace")
        if not trace_id:
            raise CheckFailed("the happy trace is unavailable (previous check failed)")
        response = check_cold_logs(e2e, str(trace_id))
        return "%d records on the mixed path, path=%s" % (len(response["items"]),
                                                          response["stats"]["path"])

    checker.run("gateway-order-trace", step_happy)
    checker.run("gateway-error-path", step_error)
    checker.run("logs-hot-trace", step_hot_logs)
    checker.run("ops-flush-chunks", step_flush)
    checker.run("logs-cold-info", step_cold)
    checker.run("services-and-stats", lambda: check_catalog(e2e) or "catalog and usage OK")
    checker.run("live-tail-sse", lambda: "event for trace %s" % check_live_tail(e2e))
    checker.run("legacy-boot2-trace", lambda: "boot2 trace=%s" % check_legacy_trace(e2e))

    checker.print_summary()
    return 0 if checker.failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
