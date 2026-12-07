# Ingestion (Collector)

The Collector accepts log and span batches from the SDKs (native protocol v1) and
from OTLP/HTTP exporters, validates and normalizes them, applies sampling, rate
limits, quota and backpressure, assigns snowflake record ids and appends the
records to the `DurableBuffer` (Redis Streams) before answering `202`. Everything
downstream may therefore replay safely (`docs/architecture.md` §3,
`docs/decisions.md` D-05/D-11/D-13/D-14).

## Layout

```
internal/ingestion/
  domain/          Normalizer, Sampler, protocol limits, wire models, error codes
  application/     the pipeline use case (Service), Config, Deps, Metrics port
  interfaces/http/ native endpoints POST /api/v1/ingest/{logs,spans}
  interfaces/otlp/ OTLP/HTTP ACL: POST /v1/logs, POST /v1/traces
  infrastructure/metrics/ Prometheus implementation of application.Metrics
  internal/testfakes/     in-memory ports for the interface tests
  service.go       assembly: NewService + Routes (this package)
```

## Pipeline (`docs/architecture.md` §3.2)

```
request ──▶ Bearer auth (AppAuthenticator)                 401 / 403 / 503
        ──▶ admission: in-flight byte budget               429 X-Golog-Reason: backpressure
        ──▶ body read + gunzip, streaming counted          413 / 400 / 415
        ──▶ JSON decode, batch_id, version+resource+count  400 / 413
        ──▶ validate + normalize (level, ids, time skew,
            truncation, fields limits)                     rejected[{index,reason}]
        ──▶ SamplingPolicy (first match by priority,
            WARN+ never dropped)                           dropped counter
        ──▶ per-app token bucket on decompressed bytes     429 X-Golog-Reason: rate
        ──▶ daily quota (Redis INCRBY, refunded on a
            failed/partly stored append)                   429 ...: quota
        ──▶ backpressure (buffer.Stats cache ≤1s)          429 ...: backpressure
        ──▶ service sighting / cardinality limit           422 SERVICE_LIMIT_EXCEEDED
        ──▶ snowflake record ids (receive time); a lost
            node-id lease ⇒                              503 BACKEND_UNAVAILABLE
        ──▶ NDJSON entries ≤ EntryTargetBytes, one Redis
            dedupe marker per entry ("part")               Append → 503 on failure
        ──▶ Live Tail publish (only when watched)          failures swallowed
        ──▶ usage/observer counters                        202 {accepted,dropped,rejected[]}
```

Record ids are assigned **before** the append, so a buffer replay keeps them
(idempotence downstream). Live Tail and usage failures never fail the request.

### Batch dedupe (one marker per buffer part)

A batch larger than `EntryTargetBytes` becomes several buffer entries ("parts").
Dedupe is a small state machine per `(app, batch_id, part)` in Redis
(`redisx.Deduper`, `docs/architecture.md` §3.1.1):

* `Begin` claims the part as `pending:<attempt token>`, appends, then `Complete`
  marks it `done`;
* a delivery of a part that is already `done` is skipped ⇒ the whole batch is
  answered `202 {"duplicate":true}` when every part was done (never `accepted>0`);
* a part owned by another in-flight attempt is answered `503` (retryable), never
  a false duplicate: the first attempt may still fail and store nothing;
* a failed append rolls the marker back with a token-checked delete, so a retry is
  accepted and a concurrent newer attempt's marker is never deleted.

A retry after a partial append therefore re-appends **only** the missing parts:
records are never duplicated even though record ids are minted per request
(deterministic ids derived from `(batch_id, index)` are not used because the id
layout carries the receive time, which hot-day-table routing and point lookups
depend on; per-part dedupe is strictly stronger - no duplicate at all).
OTLP exports carry no batch id, so the ACL derives one from a hash of the request
body plus the translated-batch index (`h<hash>-<n>`), which makes an exporter
retry idempotent too.

## Endpoints

| Method | Path | Body | Response |
|---|---|---|---|
| POST | `/api/v1/ingest/logs` | protocol v1 log batch (gzip optional) | `202 {accepted,dropped,rejected[],duplicate?}` |
| POST | `/api/v1/ingest/spans` | protocol v1 span batch | same |
| POST | `/v1/logs` | OTLP logs (`application/x-protobuf` or `application/json`) | `ExportLogsServiceResponse` |
| POST | `/v1/traces` | OTLP traces | `ExportTraceServiceResponse` |

All four use `Authorization: Bearer gl_<env>_<random>` and the same limits
(compressed ≤ 4 MiB, decompressed ≤ 16 MiB, ≤ 5000 records per batch).

## Status / error mapping

| HTTP | code | when | SDK behaviour |
|---|---|---|---|
| 202 | – | records appended (or a duplicate batch) | done |
| 400 | `INVALID_JSON` | body is not valid JSON / OTLP payload does not decode | drop batch |
| 400 | `MISSING_RESOURCE` | no `resource`, no `service`/`instance`, no OTLP `service.name` | drop batch |
| 400 | `INVALID_RESOURCE` | service name not `[A-Za-z0-9._-]` or too long, instance too long | drop batch |
| 400 | `UNSUPPORTED_VERSION` | `v` missing or ≠ 1 | drop batch |
| 400 | `INVALID_ENCODING` | gzip stream is corrupt | drop batch |
| 400 | `INVALID_PARAM` | `batch_id` longer than 64 bytes or not `[A-Za-z0-9_-]` | fix the client |
| 401 | `UNAUTHORIZED` | key missing / malformed / unknown / expired / revoked | back off, don't retry |
| 403 | `FORBIDDEN` | application disabled | back off, don't retry |
| 413 | `PAYLOAD_TOO_LARGE` | compressed > 4 MiB or decompressed > 16 MiB | split and retry |
| 413 | `BATCH_TOO_LARGE` | more than 5000 records | split and retry |
| 415 | `UNSUPPORTED_ENCODING` | unknown `Content-Encoding` / OTLP `Content-Type` | fix the client |
| 429 | `RATE_LIMITED` | per-app rate exceeded (`X-Golog-Reason: rate`) | back off `Retry-After` |
| 429 | `QUOTA_EXCEEDED` | daily byte quota exceeded (`X-Golog-Reason: quota`) | back off `Retry-After` |
| 429 | `BACKPRESSURE` | buffer/Redis saturated, or the collector's in-flight byte budget is exhausted (`X-Golog-Reason: backpressure`) | back off `Retry-After` |
| 422 | `SERVICE_LIMIT_EXCEEDED` | the application reached `ingest.max_services_per_app` and the batch uses a new service name | reuse an existing service name / raise the limit |
| 503 | `BACKEND_UNAVAILABLE` | auth, dedupe or buffer backend failed | retry with backoff |

Per-record problems never fail the batch; they appear in
`rejected[{index,reason}]` with one of: `invalid_level`, `invalid_ts`,
`invalid_trace_id`, `invalid_span_id`, `span_without_trace`, `invalid_field`,
`missing_msg`, `invalid_name`, `invalid_kind`, `invalid_status`,
`invalid_duration`. Truncations (msg/stack 32 KiB, logger/thread/caller, span
status message) set `flags.truncated`; event times outside
`[recv-24h, recv+5min]` are corrected to `recv` and set `flags.ts_skewed`.

## Configuration

`application.Config` (all zero values mean the default):

| Field | Default | Meaning |
|---|---|---|
| `Limits` | `domain.DefaultLimits()` | protocol limits (protocol.md §1.1) |
| `Partitions` | 16 | buffer partitions used when the buffer reports none |
| `MaxPartitionLen` | 50000 | per-partition entry count that triggers backpressure; `<0` disables |
| `SpreadServices` | – | services whose partition key also hashes the instance |
| `EntryTargetBytes` | 3 MiB | NDJSON target size per buffer entry (≤ 4 MiB) |
| `BucketLocation` | `Asia/Shanghai` | quota day / usage hour timezone |
| `TailEnabled` | false | publish Live Tail records to Redis Pub/Sub |
| `RateLimitEnabled` | false | per-app in-process token bucket |
| `QuotaEnabled` | false | daily Redis quota |
| `BackpressureEnabled` | false | buffer/Redis backpressure check |
| `BackpressureMemoryRatio` | 0.85 | Redis used/max memory threshold |
| `StatsTTL` | 1s | buffer stats cache lifetime |
| `MaxRetryAfter` | 300s | cap of the `Retry-After` hint |
| `MaxServicesPerApp` | 500 | service names per application (only feeds the 422 message; the limit is enforced by the Catalog registry) |
| `MaxInflightBytes` | 256 MiB | process-wide admission budget (request cost = 5× the compressed body); `<= 0` disables |
| `NodeID` | 0 | informational (the injected `IDGenerator` owns the node bits) |

`application.NewRedisDefaults()` enables tail, rate limit, quota and
backpressure, which is the production configuration.

## Wiring

```go
svc, err := ingestion.NewService(ingestion.Config{
    TailEnabled: true, RateLimitEnabled: true, QuotaEnabled: true, BackpressureEnabled: true,
}, ingestion.Deps{
    Auth: accessAuth, Rules: accessRules, Observer: catalogObserver, Usage: usageSink,
    Buffer: durableBuffer, Redis: redisClient, Keys: redisx.NewKeys("golog:"),
    IDs: snowflake, Clock: kernel.SystemClock{}, Logger: logger,
    Metrics: promMetrics, // optional, e.g. metrics.NewPrometheusMetrics(reg)
})
mux := http.NewServeMux()
svc.Routes(mux)
```

`Metrics` is a small interface; `infrastructure/metrics.NewPrometheusMetrics(reg)`
registers `golog_ingest_bytes_total{app}`, `golog_ingest_records_total{kind}`,
`golog_ingest_dropped_total{reason}`, `golog_ingest_rejected_total{reason}`,
`golog_ingest_request_duration_seconds{kind,status}`,
`golog_ingest_inflight_bytes`, `golog_ingest_admission_rejected_total` and
`golog_catalog_usage_rows_dropped_total`.

`Deps.IDs` may implement `kernel.RevocableIDGenerator` (the production
`*kernel.Snowflake` does): once the node-id lease is lost the generator returns
`kernel.ErrNodeLeaseLost` and the pipeline answers `503` instead of minting ids
that the next owner of the node will also mint.

## Tests

```bash
go test ./internal/ingestion/... -race -count=2
source deploy/test.env && go test ./internal/ingestion/... # adds the Redis integration tests
go test ./internal/ingestion/interfaces/http -bench BenchmarkIngestLogs1000 -benchtime 2s
```

Integration tests skip without `GOLOG_TEST_REDIS_ADDR`; they use the key prefix
`golog:test:f3:ingest:<random>:` and delete every key they create.
`BenchmarkIngestLogs1000` (handler level, fakes) measures ~3.3 ms and ~300k
records/s (21 MB/s) for a 1000-record batch on the development machine.
