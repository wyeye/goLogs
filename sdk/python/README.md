# golog-sdk — goLogs Python SDK

Official Python client for the goLogs Collector (protocol **v1**).  It ships a
`logging` handler, a `contextvars`-based tracing API and optional framework
adapters.  The core is **pure standard library** (`http.client`, `gzip`,
`threading`, `contextvars`, `logging`, `json`).

- Python **3.8+**
- never blocks the caller and never raises from logging paths
- bounded queue with WARN+ reserve, batching, gzip, retry/backoff, fork safety

One-page onboarding (key, env, lifecycle, verification, expectations):
[docs/sdk-quickstart.md](../../docs/sdk-quickstart.md). Install directly from
PyPI (`pip install golog-sdk`) or from the source tree (`pip install ./sdk/python`);
see [docs/release.md](../../docs/release.md) for the release pipeline.

## Quick start

```python
import logging
import golog

golog.init(
    endpoint="https://logs.example.com",
    api_key="gl_prod_xxx",
    service="order-svc",
)

logging.getLogger().addHandler(golog.Handler(level=logging.INFO))
# or, one-liner (root logger):
# golog.install(level=logging.INFO)

log = logging.getLogger(__name__)

with golog.start_span("create_order", attributes={"order_id": 1}):
    try:
        1 / 0
    except ZeroDivisionError:
        log.exception("create order failed", extra={"order_id": 1, "user": "u-1"})

golog.shutdown()          # also registered via atexit; safe to call twice
print(golog.stats())
```

Environment variables can replace the arguments (`GOLOG_ENDPOINT`,
`GOLOG_API_KEY`, `GOLOG_SERVICE`, ...), so `golog.init()` reads them:

```python
golog.init()                            # from GOLOG_*
config = golog.Config.from_env()        # inspect the configuration
```

## Receiver semantics

The SDK sends `POST /api/v1/ingest/logs` and `POST /api/v1/ingest/spans` with

```
Authorization: Bearer <api_key>
Content-Type: application/json; charset=utf-8
Content-Encoding: gzip                (compress=gzip, the default)
X-Golog-Batch-Id: <ULID>              (equals body.batch_id)
User-Agent: golog-python/<version>
```

Log/span fields, limits and omission rules follow
`sdk/testdata/protocol/serialization.json` (the cross-language conformance
vectors; the test-suite runs every case against this SDK's encoder).

## Configuration

| Option | Env | Default | Meaning |
|---|---|---|---|
| `endpoint` | `GOLOG_ENDPOINT` | required | Collector base URL |
| `api_key` | `GOLOG_API_KEY` | required | write key (`gl_<env>_<random>`) |
| `service` | `GOLOG_SERVICE` | required | service name (`[A-Za-z0-9._-]{1,128}`, not `.` or `..`) |
| `instance` | `GOLOG_INSTANCE` | `<hostname>-<pid>` | instance name (recomputed after `fork`) |
| `env` / `version` | `GOLOG_ENV` / `GOLOG_VERSION` | empty | deployment labels |
| `min_level` | `GOLOG_MIN_LEVEL` | `INFO` | drop records below this level |
| `batch_max_records` | `GOLOG_BATCH_MAX_RECORDS` | `500` | max records per request |
| `batch_max_bytes` | `GOLOG_BATCH_MAX_BYTES` | `1 MiB` | max uncompressed bytes per request |
| `flush_interval` | `GOLOG_FLUSH_INTERVAL` | `1s` | periodic flush interval |
| `queue_size` | `GOLOG_QUEUE_SIZE` | `10000` | queue capacity (records) |
| `compress` | `GOLOG_COMPRESS` | `gzip` | `gzip` or `none` |
| `timeout` | `GOLOG_TIMEOUT` | `5s` | per-request HTTP timeout |
| `max_retries` / `max_retry_age` | `GOLOG_MAX_RETRIES` / `GOLOG_MAX_RETRY_AGE` | `5` / `120s` | retry budget |
| `trace_sample_ratio` | `GOLOG_TRACE_SAMPLE_RATIO` | `1.0` | head sampling (0.1 recommended in prod) |
| `always_report_error_spans` | `GOLOG_ALWAYS_REPORT_ERROR_SPANS` | `true` | report error spans even when unsampled |
| `mask_keys` | `GOLOG_MASK_KEYS` | `password,passwd,secret,token,authorization,card` | field-name masking (`***`, case-insensitive) |
| `enabled` | `GOLOG_ENABLED` | `true` | master switch |
| `capture_caller` | `GOLOG_CAPTURE_CALLER` | `auto` | `auto` (WARN+), `true`, `false` |

## Logging integration

`golog.Handler` is a regular `logging.Handler`:

- numeric `logging` levels map to `DEBUG/INFO/WARN/ERROR/FATAL`
  (`<=10 → DEBUG`, `11..20 → INFO`, ..., `>=50 → FATAL`, so custom level 5 is
  DEBUG);
- `record.getMessage()` becomes `msg`;
- `extra={...}` becomes `fields` (standard `LogRecord` attributes are excluded);
  nested dicts/lists are encoded as compact JSON strings;
- `exc_info` becomes `error{type, message, stack}` (Python `traceback` output,
  including `__cause__`/`__context__` chains, truncated to 32 KiB);
- `caller` is `filename:line` (`auto`: WARN and above);
- `TraceLogFilter` is installed automatically and injects `trace_id`/`span_id`
  into every record, so `"%(trace_id)s"`-style formats and your own handlers
  can use them too.  Add `golog.TraceLogFilter()` to your own handlers if you
  want the same keys there.

The handler never raises and never blocks: records go to a bounded queue and a
single daemon thread batches/sends them.

## Tracing

```python
with golog.start_span("create_order", kind="INTERNAL") as span:
    span.set_attribute("db.system", "mysql")
    with golog.start_span("db.query"):
        ...
    span.set_status("OK")

@golog.traced("charge_card")
def charge(...):        # sync decorator
    ...

@golog.traced("fetch_user")
async def fetch(...):   # async decorator
    ...
```

- W3C `traceparent` parse/format is strict (lowercase hex, version `00`,
  non-zero ids); `golog.inject(headers)` / `golog.extract(headers)` work with
  dicts, case-insensitive headers and ASGI-style `(bytes, bytes)` lists.
- head sampling is deterministic by trace id (`trace_sample_ratio`), so all
  services agree; error spans are still reported when
  `always_report_error_spans` is on.
- `golog.current_context()` returns the current `TraceContext` (or `None`).
- Threads do not inherit `contextvars`: use `golog.wrap_executor(executor)` or
  `golog.copy_context_run(fn, ...)`.

## Framework adapters

Each adapter is an optional extra; import it only when the framework is
installed.  Every server adapter:

- creates a SERVER span named `"<METHOD> <route>"` using the route **template**
  (low cardinality),
- extracts inbound `traceparent` (new span parent = inbound span id, same trace,
  same sampling decision),
- writes `X-Trace-Id: <trace_id>` on the response,
- records `http.method`, `http.target` (path only; the query string is never recorded), `http.route` (route template when available), `http.status_code` and marks the span
  ERROR for 5xx or unhandled exceptions,
- makes the SERVER span the **current** context for the whole request, so
  `logging` records written inside the view/middleware carry the request's
  `trace_id`/`span_id` (and are detached again afterwards, also when the view
  raised),
- logs nothing by itself.

### Flask — `pip install golog-sdk[flask]`

```python
from golog.contrib.flask import GologFlask
GologFlask(app)                      # before/after/teardown_request hooks
# or: golog.contrib.flask.init_app(app)
```

### Django — `pip install golog-sdk[django]`

```python
MIDDLEWARE = [
    "golog.contrib.django.GologMiddleware",
    ...
]
```

Works with sync and async handlers; the route template comes from
`request.resolver_match.route`.

### FastAPI / Starlette — `pip install golog-sdk[fastapi]`

```python
from golog.contrib.starlette import GologASGIMiddleware

app = FastAPI()
app.add_middleware(GologASGIMiddleware)
# or: app = GologASGIMiddleware(app)
```

Pure ASGI middleware (no `BaseHTTPMiddleware`); the span name is fixed to the
route template from `scope["route"].path` after routing.

### Plain WSGI (no framework) — `GologWSGIMiddleware`

```python
from golog.contrib.wsgi import GologWSGIMiddleware

application = GologWSGIMiddleware(application)                  # route = path
# or, for low-cardinality names:
application = GologWSGIMiddleware(application, route_func=lambda environ: "/items/{id}")
```

The span covers the response body iteration too and ends when the iterable is
exhausted or closed, exactly like the request itself.

### Outgoing HTTP

```python
from golog.contrib import requests, httpx, aiohttp
requests.instrument()        # patches requests.Session.send (once)
httpx.instrument()           # patches httpx.Client.send / AsyncClient.send
session = aiohttp.ClientSession(trace_configs=[aiohttp.trace_config()])
```

Each outgoing request gets a CLIENT span (`"<METHOD> <path>"`,
`http.method`/`http.target`/`http.status_code`, ERROR on exceptions or 5xx) and
the current `traceparent` header, so the downstream service links its SERVER
span to the client span.  CLIENT spans also record `net.peer.name` (host only:
lowercase, no port/userinfo/query, IPv6 without brackets) and the explicit
`net.peer.port`.  Pass `peer_service="..."` to `instrument()` /
`aiohttp.trace_config()` for the explicit `peer.service` override.  Call
`instrument()` once at startup; it is idempotent.

## Lifecycle, memory and fork

- Every queue is bounded; DEBUG/INFO are dropped when full, WARN+ may use a 10 %
  reserve.  Drop counters are attached as `fields.dropped` to the next reported
  WARN+ record and summarised on `stderr` at most once per 60 s.
- `client.flush(timeout)` waits until queued data has been handed to the
  transport; `client.close(timeout)` stops accepting, drains best effort and
  stops the thread (`atexit` does this automatically).
- `401`/`403` drop the batch and pause the sender for 30 s; `400` drops;
  `413` splits the batch in half; `429` honours `Retry-After`; `5xx`/network
  errors back off (`200 ms × 2^n`, ±20 %, capped at 30 s).
- `os.register_at_fork` re-creates the sender thread/queues in pre-fork workers
  (gunicorn/uvicorn), and the default `instance` becomes `<hostname>-<child pid>`.

## Protocol

Protocol version 1.  Cross-language conformance vectors live in
`sdk/testdata/protocol/serialization.json`; run this SDK's suite with:

```bash
cd sdk/python
python3 -m venv .venv && . .venv/bin/activate
pip install -e '.[test]'
pytest -q
```
