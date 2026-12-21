# goLogs Go SDK

`log/slog` handler + distributed tracing + batching HTTP transport for the
goLogs Collector. **Standard library only** (zero third-party dependencies), so
it can be added to any service without dependency conflicts.

Protocol version: **v1** ([docs/protocol.md](../../docs/protocol.md)).
Requires **Go 1.23+**: the net/http middleware derives low-cardinality route
names from `http.Request.Pattern`, which older Go versions do not set (the span
name would silently degrade to the raw path). One-page onboarding:
[docs/sdk-quickstart.md](../../docs/sdk-quickstart.md).

## Quick start

```go
cl, err := golog.New(golog.Config{
    Endpoint: "https://logs.example.com",
    APIKey:   os.Getenv("GOLOG_API_KEY"),
    Service:  "order-svc",
    Env:      "prod",
    Version:  "1.4.2",
})
if err != nil { // configuration errors only
    log.Fatal(err)
}
defer cl.Close(5 * time.Second)

slog.SetDefault(slog.New(cl.Handler())) // records ≥ INFO go to goLogs

ctx, span := golog.StartSpan(ctx, "createOrder")
defer span.End()

slog.ErrorContext(ctx, "create order failed", "err", err, "order_id", id)
// -> {"level":"ERROR","trace_id":"…","span_id":"…","error":{"type":"*…","message":"…"},
//     "fields":{"order_id":10086}}
```

Configuration from the environment:

```go
cfg, err := golog.ConfigFromEnv() // reads GOLOG_* (see table)
cl, err := golog.New(cfg)
```

Server middleware and outbound propagation:

```go
mux.Handle("/", gologmw.Middleware(cl)(mux))       // import .../sdk/go/middleware/nethttp
httpClient := &http.Client{Transport: golog.WrapTransport(cl, nil)}
```

## Configuration

| Field | Env var | Default | Notes |
|---|---|---|---|
| `Endpoint` | `GOLOG_ENDPOINT` | **required** | Collector base URL, `http(s)://…` |
| `APIKey` | `GOLOG_API_KEY` | **required** | sent as `Authorization: Bearer …` |
| `Service` | `GOLOG_SERVICE` | **required** | 1..128 chars of `[A-Za-z0-9._-]`; `.` and `..` are rejected |
| `Instance` | `GOLOG_INSTANCE` | hostname | process/pod identity |
| `Env`, `Version` | `GOLOG_ENV`, `GOLOG_VERSION` | `""` | resource labels |
| `MinLevel` | `GOLOG_MIN_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARN`/`ERROR`/`FATAL` or numeric slog level |
| `BatchMaxRecords` | `GOLOG_BATCH_MAX_RECORDS` | `500` | per batch (protocol max 5000) |
| `BatchMaxBytes` | `GOLOG_BATCH_MAX_BYTES` | `1 MiB` | uncompressed body per batch |
| `FlushInterval` | `GOLOG_FLUSH_INTERVAL` | `1s` | max wait for a partial batch |
| `QueueSize` | `GOLOG_QUEUE_SIZE` | `10000` | records; WARN+ gets an extra 10% reserve |
| `Compress` | `GOLOG_COMPRESS` | `gzip` | `gzip` or `none` |
| `Timeout` | `GOLOG_TIMEOUT` | `5s` | per HTTP attempt |
| `MaxRetries` | `GOLOG_MAX_RETRIES` | `5` | per batch; `GOLOG_MAX_RETRIES=0` or `DisableRetries: true` disables retries |
| `MaxRetryAge` | `GOLOG_MAX_RETRY_AGE` | `2min` | drop older batches |
| `TraceSampleRatio` | `GOLOG_TRACE_SAMPLE_RATIO` | `1.0` | `*float64`; root-span head sampling |
| `AlwaysReportErrorSpans` | `GOLOG_ALWAYS_REPORT_ERROR_SPANS` | `true` | `*bool` |
| `MaskKeys` | `GOLOG_MASK_KEYS` | `password,passwd,secret,token,authorization,card` | comma separated; empty slice disables |
| `Enabled` | `GOLOG_ENABLED` | `true` | `*bool`; master switch |
| `CaptureCaller` | `GOLOG_CAPTURE_CALLER` | `auto` | `auto` (WARN+), `always`, `never` |
| `HTTPClient` | — | `&http.Client{Timeout}` | custom transport (proxies, TLS) |
| `Logger` | — | stderr, WARN+ | SDK self-diagnostics |

`*bool` / `*float64` fields use `golog.Bool(v)` / `golog.Float64(v)` so that
"unset" can be distinguished from `false` / `0`. Durations accept `1s`/`500ms`
or a plain number of seconds in the environment.

Because `MaxRetries` is a plain `int`, its zero value is treated as omitted and
keeps the default `5` (backward compatible for existing callers). To disable
retries explicitly set `Config{DisableRetries: true}` or `GOLOG_MAX_RETRIES=0`.

`New` returns an error **only** for invalid configuration; deliveries never
surface errors to the caller.

## Behaviour

**Queue and drop policy.** Enqueueing never blocks (mutex-protected ring, no
allocation per record beyond the encoded payload). When the queue is full,
`DEBUG`/`INFO` records are dropped and counted; `WARN`+ may use the extra 10%
reserve, then they are dropped and counted too. Queue-full, retry/budget and
rejected (400/413/401/403/other 4xx) drops are accumulated in a concurrency-safe
pending count and attached as `fields.dropped` to the next `WARN`+ record; the
marker is prepended before user fields and before the 64-field/16 KiB field
limit, and is consumed only by `WARN`+ records. Dropped records are also reported
by the self-monitoring logger (one summary per 60s, only when counters changed).

**Batching and delivery.** One sender goroutine batches by `BatchMaxRecords`,
`BatchMaxBytes` and `FlushInterval` and POSTs to `/api/v1/ingest/logs`
(spans go to `/api/v1/ingest/spans` in separate batches) with
`Authorization: Bearer <key>`, `Content-Type: application/json; charset=utf-8`,
`Content-Encoding: gzip` (when enabled), `X-Golog-Batch-Id` and
`User-Agent: golog-go/<version>`. `batch_id` is a ULID generated per batch.

| Response | Behaviour |
|---|---|
| `202` | delivered; `rejected[]` entries are counted only (never retried) |
| `400` | drop the batch, count it |
| `401`/`403` | drop the batch **and pause the sender 30s** |
| `413` | split in half and retry immediately; a single oversized record is dropped |
| `429` | retry after `Retry-After` seconds (default 1s); `X-Golog-Reason` is reported |
| `5xx` / network | exponential backoff `200ms × 2^n` ±20% jitter, capped at 30s |
| `max_retries` / `max_retry_age` exceeded | drop and count |

Retry memory is bounded: the retry list is capped at
`2 × queue_size × average record size`; the oldest batch is dropped first.

**Fields.** Scalars keep their JSON type; `time.Time` → RFC3339Nano,
`time.Duration` → `String()`, `error` → message, nested objects/arrays → compact
JSON strings, groups → dotted keys. Limits (protocol §1.1): ≤64 keys, key
≤64 chars, ≤16 KiB serialized (including the object braces and commas); `msg`
and `error.message`/`error.stack` are truncated to 32 KiB and `error.type` to
255 bytes.
An attribute named `err`/`error` holding an `error` becomes the protocol
`error{type,message,stack}` object (stack for ERROR+ only, SDK frames trimmed)
and is removed from `fields`. Values of masked keys become `***`
(case-insensitive, also matching dotted suffixes: `db.password`).

**Tracing.** W3C `traceparent` parse/format (strict: lowercase hex, version
`00`, non-zero ids), `TraceContext`, `StartSpan`, head sampling decided by the
root from the trace id and inherited by children. An inbound `tracestate` is
carried opaquely: `Extract` reads it into `TraceContext.Tracestate`, spans
inherit it and `Inject`/`WrapTransport` write it back out (protocol §7). Logs
always carry
`trace_id`/`span_id`; spans are reported only when sampled (or when they failed
and `AlwaysReportErrorSpans` is on). `Span` has `SetAttr`, `SetStatus`,
`RecordError`, `SetName` (rename before `End`, e.g. once the router resolved the
route template), `End` (idempotent, monotonic duration) and `Context`. Mutating
a span after `End` is a no-op.
`golog.StartSpan` uses the client installed with `golog.SetDefault`; without one
it returns a no-op span (never `nil`).

**net/http middleware** (`sdk/go/middleware/nethttp`): extracts `traceparent`
or starts a root, creates a `SERVER` span named `<METHOD> <route>` (provisionally
the request path, renamed to the matched `http.Request.Pattern` — Go 1.23+
`ServeMux` patterns — once the handler ran), writes
`X-Trace-Id`, records `http.method`/`http.target`/`http.route`/`http.status_code`,
marks 5xx spans ERROR, recovers panics (ERROR log with stack, 500 response, span
marked ERROR) and preserves `Flusher`/`Hijacker`/`ReaderFrom`/`Pusher`/`Unwrap`.
Options: `WithRouteFunc` (route name for handlers without a `ServeMux` pattern),
`WithLogger`, `WithoutRecovery`. The handler never panics into the application:
values supplied by user code (`slog.LogValuer`, `String()`, `MarshalJSON`,
`error`) are rendered defensively in `Handler.Handle`, `Span.SetAttr`,
`Span.RecordError` and `Span.End`.

**gin middleware** (separate module `github.com/wyeye/goLogs/sdk/go/middleware/gin`,
package `gologgin`; Go 1.23+, gin 1.10): same behaviour as the net/http
middleware, but the route comes from gin's registered template
(`c.FullPath()`, e.g. `GET /orders/:id`). Requests no route matched (404/405)
are named `<METHOD> unmatched` so scanners cannot inflate the span-name
cardinality; the concrete path is still recorded as `http.target`. Options:
`WithLogger`, `WithoutRecovery`.

```go
import gologgin "github.com/wyeye/goLogs/sdk/go/middleware/gin"

r := gin.New()
r.Use(gologgin.Middleware(cl)) // register before the routes
```

**Client side:** `golog.WrapTransport(client, base)` creates a `CLIENT` span per
request, injects `traceparent` and the inherited `tracestate` (the caller's
request is not mutated), records `net.peer.name` (host only: lowercase, no
port/userinfo/query, IPv6 without brackets), the explicit `net.peer.port`, status
and errors. `WithPeerService(name)` adds the explicit `peer.service` override.

**Stats.** `cl.Stats()` returns `Enqueued`, `DroppedQueue`, `DroppedRetry`,
`DroppedRejected`, `SentBatches`, `SentRecords`, `Retries`, `InternalErrors`,
`Queued`, `LastError`. `InternalErrors` counts swallowed SDK internal failures
(for example a panicking user value recovered in `Handler.Handle`, `WithAttrs`
or the stateful `Span` methods) and is also included in the self-monitor
summary. `cl.Flush(ctx)` drains the queue; `cl.Close(timeout)` stops accepting
records, drains best-effort, is idempotent and safe to call concurrently.

## Conformance

`conformance_test.go` drives the encoder with the shared cross-language vectors
in [`sdk/testdata/protocol/serialization.json`](../testdata/protocol/serialization.json)
(record encoding, omission rules, level mapping, traceparent) so all SDKs speak
the same wire format.

## Known limitations (v1)

- No `flags.truncated` marker (the v1 record schema has no `flags` field;
  truncation is applied silently).
- No disk spill: records accepted into the queue are lost if the process dies.
- Go has no thread name, so `thread`/`logger` are not emitted.
- The gin middleware is a separate module (`sdk/go/middleware/gin`, see below)
  so this module stays dependency-free.
- `defer cl.Close(...)` is the caller's job; `os.Exit`/`log.Fatal` skip it and
  lose the queue tail. Java and Python register shutdown hooks themselves.

## Tests

```bash
cd sdk/go
go vet ./...
gofmt -l .
go test -race -count=2 ./...
go test -run XXX -bench BenchmarkHandlerInfo -benchmem
```
