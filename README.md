# goLogs

English | [简体中文](README.zh-CN.md)

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/wyeye/goLogs?sort=semver)](https://github.com/wyeye/goLogs/releases/tag/v0.1.0)
[![Go Reference](https://pkg.go.dev/badge/github.com/wyeye/goLogs/sdk/go.svg)](https://pkg.go.dev/github.com/wyeye/goLogs/sdk/go)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.wyeye/golog-core?label=Maven%20Central)](https://central.sonatype.com/namespace/io.github.wyeye)
[![PyPI](https://img.shields.io/pypi/v/golog-sdk?label=PyPI)](https://pypi.org/project/golog-sdk/)
[![GitHub Packages](https://img.shields.io/badge/GitHub_Packages-@wyeye%2Fgolog--sdk_0.1.0-2496ED?logo=npm&logoColor=white)](https://github.com/wyeye/goLogs/pkgs/npm/golog-sdk)
[![Container](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-2496ED?logo=docker&logoColor=white)](https://github.com/users/wyeye/packages/container/package/gologs)

**goLogs** is a self-hosted logging and distributed tracing platform for multi-language services (**Go**, **Java**, **Python**, and **Node.js**). It is engineered to handle ~100 GB/day of raw logs using only **MySQL 8.0 + Redis 7 + S3-compatible object storage** (or local disk for single-node installs) — no Kafka, Elasticsearch, or ClickHouse required.

![goLogs Distributed Trace Waterfall & Cross-Service Call Graph](docs/images/ui-trace.png)

---

## Key Features

- **Minimal Infrastructure Footprint**: Built exclusively on MySQL 8.0 (metadata, segment manifests, hot tables), Redis 7 (durable Streams buffer, dedupe, quotas, leases, Live Tail Pub/Sub), and S3-compatible object storage. For a single-node install the object store can be replaced by a local directory (`storage.type: local`, no S3 required; constraints in [docs/operations.md](docs/operations.md) §2.3).
- **Hot/Cold Tiered Storage (`glseg v2`)**:
  - **Cold / Full Source of Truth (S3)**: All logs and spans are packed into immutable columnar `.glseg` v2 segments with zstd-compressed column groups, block-level token inverted indexes, Bloom filters, predicate pushdown, lazy materialization, and SLRU block / tiered footer caches (default 180-day retention).
  - **Hot Path (MySQL)**: `WARN+` logs and sampled/error spans are indexed into daily hot tables (`log_hot_YYYYMMDD`, `span_hot_YYYYMMDD`) for sub-second retrieval (default 15-day retention).
- **Single Static Binary with Role Splitting**: `golog-server` embeds the React Web UI via `go:embed`. Run `--roles all` for development or split across `collector`, `chunker`, `indexer`, `compactor`, `retention`, and `query` in production.
- **Zero-Dependency Core SDKs + OTLP**:
  - **Go**: `log/slog` handler, `net/http` and `gin` middleware, outbound `http.RoundTripper` propagation.
  - **Java**: `golog-core` (zero deps, JDK 8+), Logback, Log4j2, legacy Log4j 1.x, Servlet filters (`javax` & `jakarta`), Spring Boot 2 & 3 starters, and a single shaded `golog-all` JAR for non-Boot/legacy deployments.
  - **Python**: Pure standard-library core (`logging.Handler`, `contextvars`, fork-safe) with optional adapters for Flask, Django, FastAPI/Starlette, WSGI, `requests`, `httpx`, and `aiohttp`.
  - **Node.js**: Zero runtime dependencies (`@wyeye/golog-sdk`, Node 20+, ESM + CJS + TypeScript types), `AsyncLocalStorage` context propagation, and optional adapters for pino, Fastify, Express/Connect (`node:http`), and outbound `fetch`.
  - **OpenTelemetry Compatible**: Collector natively accepts OTLP/HTTP on `/v1/logs` and `/v1/traces` (protobuf or JSON) and propagates W3C `traceparent`/`tracestate`.
- **Offline-Ready Web Console**: Embedded React 18 + TypeScript + Vite UI with zero external CDN dependencies — log search, Live Tail (SSE), trace waterfall with cross-service edges, log context drawer, service overview, storage usage (database, S3/local disk and Redis memory; database and object storage split per application and service), and admin console.
- **Agent-Ready MCP Endpoint (optional)**: a read-only, stateless MCP Streamable HTTP endpoint at `POST /mcp` exposes the same queries as the Web console (logs, context, traces, services, stats) to AI agents, with per-token service scoping, auditing and rate limits ([AI Agent MCP Quickstart](#ai-agent-mcp-quickstart) · [docs/mcp.en.md](docs/mcp.en.md)).
- **Production Guardrails**: Mandatory time range enforced at the Go type level (`TimeRange`), query window & scan budgets, per-application rate limits & daily quotas, DBA pre-created table workflow (`golog-ddl`), dead-letter quarantine, and hot-table gap backfill from S3 (`golog-server backfill-hot`).

---

## Architecture

![goLogs Architecture](docs/images/architecture.png)

- **Real-time visibility**: `WARN`/`ERROR`/`FATAL` logs and spans are searchable within seconds via hot tables; Live Tail streams logs in real time via SSE; `INFO`/`DEBUG` logs become searchable in historical queries once sealed to S3 (default ≤ 5 min, or immediately via `POST /api/v1/ops/flush` in dev mode).
- **DDD & CQRS**: Server internals follow strict hexagonal boundaries (`interfaces -> application -> domain <- infrastructure`), verified in CI by `make depcheck`.

---

## Web Console

The embedded React 18 + TypeScript + Vite console ships inside `golog-server` with zero external CDN dependencies and supports both Light/Dark themes and English/Chinese UI switching. Alongside the distributed trace waterfall shown above, it includes:

### Log Search & Structured Stack Inspection
![Log Search](docs/images/ui-logs.png)

### Service Overview & Hourly Volume
![Service Overview](docs/images/ui-services.png)

---

## Quick Start

### Option 1: Full Stack via Docker Compose

Start MySQL 8.0, Redis 7, S3 mock (`adobe/s3mock`), and `golog-server` (with the embedded Web UI) in one command:

```bash
docker compose -f deploy/docker-compose.full.yml up -d --build
curl http://127.0.0.1:8080/readyz
```

Open **http://127.0.0.1:8080/** in your browser and enter the default development console token: `dev-console-token-change-me` (local development only; must be changed in production).

### Option 2: Build & Run from Source

Prerequisites: Docker Compose, Go 1.26+, Node.js 24+, plus `curl` and `jq` for the key-issuing commands below.

> That is enough to run the server and Web UI. `make e2e` (cross-language end-to-end) additionally needs JDK 17 and JDK 8 (default paths `/usr/lib/jvm/java-{17,8}-openjdk-amd64`, override with `JDK17=`/`JDK8=`), Maven and Python 3. The Go SDK itself only requires Go 1.23+; Go 1.26+ is needed only to build the server from source.

```bash
make infra-up            # Start dev MySQL (:13306), Redis (:16379), S3 mock (:19090)
make web-embed           # Build React UI into server/web/dist
make build-server        # Build static binary bin/golog-server
make run-dev             # Run --roles all --auto-migrate with deploy/golog.example.yaml
```

### Issue an API Key & Run the Cross-Language E2E Demo

Create an application and ingest key via the Admin API:

```bash
TOKEN=dev-console-token-change-me
APP=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"demo"}' http://127.0.0.1:8080/api/v1/apps | jq -r .id)
KEY=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"env":"dev"}' http://127.0.0.1:8080/api/v1/apps/$APP/keys | jq -r .plaintext)
echo "Ingest Key: $KEY"
```

Run the automated cross-language end-to-end suite (`java-legacy` [Boot 2 / JDK 8] → `java-gateway` [Boot 3 / JDK 17] → `go-inventory` → `py-pricing`):

```bash
make e2e
```

See [docs/examples.md](docs/examples.md) for manual walkthrough steps.

---

## Integration Guide & SDKs

### Integration Flow

```text
Application (Logging Framework / HTTP Middleware / OTLP Agent)
  ──▶ SDK Async Batching / OTLP Export (Authorization: Bearer <api_key>)
  ──▶ Collector Auth, Dedupe & Quotas ──▶ Redis Streams (returns 202)
  ──▶ Hot Tables in Seconds (WARN+ / sampled spans) · S3 Archive (≤5m) · Live Tail (SSE)
```

Onboarding any service takes three steps:

1. **Issue an Ingest Key**: Create an application and key in the Web Console Admin tab or via the Admin API above (plaintext is returned once; used for `Authorization: Bearer` auth and per-app rate/quota isolation).
2. **Set 3 Required Variables**: Provide `GOLOG_ENDPOINT` (Collector base URL, **without** `/api/v1`), `GOLOG_API_KEY`, and `GOLOG_SERVICE` (console aggregation key; `GOLOG_VERSION` is recommended; `GOLOG_ENV` is optional and currently only stored as instance metadata, not shown or filterable in the console) via environment variables or app config.
3. **Wire an SDK or Zero-Code OTLP, then Verify**: Add a native SDK (shipping to `/api/v1/ingest/logs` and `/api/v1/ingest/spans`) or attach an OTel Agent (exporting to `/v1/logs` and `/v1/traces`). Emit a `WARN`/`ERROR` log and confirm it appears within seconds in the Services & Logs views.

**Minimal Integration Snippets**:

- **Go** (`slog` + inbound middleware + outbound propagation):
  ```go
  cfg, err := golog.ConfigFromEnv()
  if err != nil { log.Fatal(err) }
  cl, err := golog.New(cfg)
  if err != nil { log.Fatal(err) }
  defer cl.Close(5 * time.Second) // required to flush queued records on exit

  slog.SetDefault(slog.New(cl.Handler()))
  httpClient := &http.Client{Transport: golog.WrapTransport(cl, nil)}
  http.ListenAndServe(addr, nethttp.Middleware(cl)(mux)) // for Gin: gologgin.Middleware(cl)
  ```
- **Java (Spring Boot 2 / 3)**: Add the matching starter and configure `application.yml` to auto-wire the servlet filter, log appender, and outbound HTTP propagation (non-Boot / Log4j 1.x apps can drop in the single `golog-all` JAR and declare `GologAppender`):
  ```yaml
  golog:
    endpoint: ${GOLOG_ENDPOINT}
    api-key: ${GOLOG_API_KEY}
    service: order-svc
  ```
- **Python** (attaches to root logger; see [sdk/python/README.md](sdk/python/README.md) for web/HTTP adapters):
  ```python
  import golog
  golog.init()    # reads GOLOG_*
  golog.install() # attaches golog.Handler to the root logger
  ```
- **Node.js** (pino + Fastify + outbound `fetch`; see [sdk/node/README.md](sdk/node/README.md)):
  ```ts
  import * as golog from '@wyeye/golog-sdk';     // tarball / npmjs installs: 'golog-sdk'
  import { createPinoStream } from '@wyeye/golog-sdk/pino';
  import { gologFastify } from '@wyeye/golog-sdk/fastify';
  golog.init();                                  // reads GOLOG_*
  // pino({}, pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]))
  await app.register(gologFastify);              // SERVER span per request
  ```
- **Zero-Code OTLP/HTTP** (e.g. OpenTelemetry Java Agent):
  ```bash
  export OTEL_SERVICE_NAME=order-svc
  export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
  export OTEL_EXPORTER_OTLP_ENDPOINT=https://logs.example.com
  export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <ingest-key>"
  java -javaagent:opentelemetry-javaagent.jar -jar app.jar
  ```

### Key Mechanics & Gotchas

- **Automatic Log–Trace Correlation**: Inbound middleware extracts W3C `traceparent` (or starts a sampled trace), binds `trace_id`/`span_id` into context/MDC, and echoes `X-Trace-Id`; outbound wrappers inject `traceparent`. Logs always carry `trace_id` regardless of trace sampling, and error spans are reported by default.
- **Non-Blocking Delivery**: Sensitive fields are masked before entering a bounded in-memory queue; a background worker sends gzipped batches with idempotent `batch_id` and backoff retries. When full, `DEBUG`/`INFO` are dropped first (`WARN+` get reserved space) — logging never blocks or throws. Inspect `cl.Stats()` / `Golog.get().stats()` / `golog.stats()` / `client.stats()` (Node.js) for drop/error counts.
- **Visibility Expectations**: Live Tail is real time; `WARN+` logs and sampled spans are searchable in seconds; `INFO`/`DEBUG` appear in historical search after S3 sealing (default ≤ 5 min).
- **Lifecycle Caveats**: Java and Python flush automatically on exit, Node.js only on a natural event-loop drain (call `await golog.shutdown()` from your signal handler before `process.exit()`), while **Go must explicitly call `defer cl.Close(...)`**; multi-process Python (Gunicorn/Uvicorn) must call `golog.init()` in the worker startup hook; Spring Boot starter stays inactive if `golog.endpoint` is unset, and must not be combined with the OTel Java Agent.

### SDKs & Installation

All SDKs share protocol **v1** ([docs/protocol.md](docs/protocol.md)) and are verified against a common cross-language conformance suite ([`sdk/testdata/protocol/serialization.json`](sdk/testdata/protocol/serialization.json)).

| SDK | Runtime / Frameworks | Highlights | Guide |
|---|---|---|---|
| **Go** | Go 1.23+, `log/slog`, `net/http`, `gin` (separate module) | Zero third-party deps in core; `WrapTransport` outbound propagation | [sdk/go/README.md](sdk/go/README.md) |
| **Java** | JDK 8 / 17, Logback, Log4j2, Log4j 1.x, Servlet (`javax`/`jakarta`), Spring Boot 2.7 & 3.2 | Zero deps in `golog-core`; single shaded `golog-all` JAR for legacy apps; `@Traced`, RestTemplate/WebClient/Feign/OkHttp | [sdk/java/README.md](sdk/java/README.md) |
| **Python** | Python 3.8+, Flask, Django, FastAPI/Starlette, WSGI, `requests`, `httpx`, `aiohttp` | Pure stdlib core; `contextvars` async support; `os.register_at_fork` safe for Gunicorn/Uvicorn | [sdk/python/README.md](sdk/python/README.md) |
| **Node.js** | Node 20+, pino, Fastify, Express/Connect (`node:http`), `fetch` | Zero runtime deps; `AsyncLocalStorage` context; ESM + CJS + types | [sdk/node/README.md](sdk/node/README.md) |
| **OTLP** | Any OpenTelemetry SDK / Java Agent | Zero-code ingestion via `POST /v1/logs` and `POST /v1/traces` | [docs/protocol.md](docs/protocol.md) |

**Quick Install (`v0.1.0`; the Node.js SDK ships on GitHub Packages, the other registries are public)** (see [docs/release.md](docs/release.md) for release automation):

- **Go**: `go get github.com/wyeye/goLogs/sdk/go@v0.1.0` (Gin middleware: `go get github.com/wyeye/goLogs/sdk/go/middleware/gin@v0.1.0`)
- **Java (Maven Central)**: `io.github.wyeye:golog-spring-boot3-starter:0.1.0` / `golog-spring-boot2-starter:0.1.0` / `golog-all:0.1.0`
- **Python (PyPI)**: `pip install golog-sdk` (optional extras: `[flask]`, `[django]`, `[fastapi]`, `[requests]`, `[httpx]`, `[aiohttp]`)
- **Node.js (GitHub Packages)**: add `@wyeye`'s registry and auth token to your project `.npmrc` (keep that file out of git), then `npm i @wyeye/golog-sdk`:

  ```ini
  @wyeye:registry=https://npm.pkg.github.com
  //npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
  ```

  Even when the package is public, GitHub Packages requires a token carrying the `read:packages` scope; `GITHUB_TOKEN` above is any such token. The package page is [github.com/wyeye/goLogs/pkgs/npm/golog-sdk](https://github.com/wyeye/goLogs/pkgs/npm/golog-sdk).

  Zero-auth alternative: install the tarball published with the `sdk/node/v0.1.0` release — `npm i https://github.com/wyeye/goLogs/releases/download/sdk/node/v0.1.0/golog-sdk-0.1.0.tgz` (that tarball keeps the unscoped `golog-sdk` name, so it imports as `golog-sdk`). Publishing to public npmjs (`npm i golog-sdk`) will follow; the core has zero runtime dependencies and the adapters live on `@wyeye/golog-sdk/pino`, `/fastify`, `/http`, `/fetch`.
- **Container Image (GHCR, `linux/amd64` + `linux/arm64`)**: `docker pull ghcr.io/wyeye/gologs:0.1.0`

See [docs/sdk-quickstart.md](docs/sdk-quickstart.md) for the one-page onboarding checklist & compatibility matrix, and [docs/sdk-design.md](docs/sdk-design.md) for full SDK internals.

---

## AI Agent MCP Quickstart

The `query` role includes an optional, read-only, stateless **MCP Streamable HTTP** endpoint at `POST /mcp` (off by default), so AI coding/ops agents can investigate incidents using the exact same query semantics as the Web Console.

### 1. Enable `query.mcp` in `golog.yaml`

```yaml
query:
  mcp:
    enabled: true
    max_result_bytes: 65536       # tail-trims oversized list responses with truncated=true + hint
    default_limit: 20             # page size when limit is omitted
    rate_limit_per_min: 60        # tools/call per token per minute (0 = unlimited)
    tokens:
      - name: ci-agent            # audit log identifier (never logs the token)
        token: "replace-with-a-real-16+-char-token" # or token_file: /etc/golog/mcp-agent.token
        apps: ["order-platform"]  # expanded to registered services (or ["*"] for all)
        services: ["pay-svc"]     # unioned with apps; at least one of apps/services is required
```

### 2. Connect Claude Code, Cursor, or Any Streamable HTTP MCP Client

```json
{
  "mcpServers": {
    "golog": {
      "type": "http",
      "url": "https://golog.example.com/mcp",
      "headers": {
        "Authorization": "Bearer <mcp_token>"
      }
    }
  }
}
```

Or via the Claude Code CLI:

```bash
claude mcp add --transport http golog https://golog.example.com/mcp \
  --header "Authorization: Bearer <mcp_token>"
```

### 3. Read-Only Tools & Guardrails

- **9 read-only tools**: `search_logs`, `get_log`, `get_log_context`, `search_traces`, `get_trace`, `list_services`, `list_service_instances`, `stats_overview`, and `get_server_time`.
- **Built-in guardrails**: dedicated MCP Bearer tokens (isolated from console tokens) with mandatory per-token `apps`/`services` allowlists, mandatory time-range and query-window enforcement, per-token rate limiting (`rate_limit_per_min`), byte-cap truncation (`max_result_bytes`) with cursor pagination hints, Origin checks against DNS rebinding, and structured audit logs (`access audit: mcp tools/call`).

See **[docs/mcp.en.md](docs/mcp.en.md)** for the full protocol, scoping rules, and security reference.

---

## Production Deployment Overview

In production, split `golog-server` roles and have your DBA pre-create tables via `golog-ddl` (the application DB account only needs DML permissions; MySQL 8.0 is the primary target, with MySQL-compatible distributed database support such as GoldenDB via `--dialect` — see [docs/ddl/goldendb/README.md](docs/ddl/goldendb/README.md)):

```bash
# Generate static + daily hot-table DDL for DBA execution
golog-ddl plan --dialect mysql --tz Asia/Shanghai --from 2026-01-01 --days 30 --with-static

# Or let a scheduled job with a dedicated DDL account create them (create-only, idempotent, never drops)
golog-ddl apply --dialect mysql --dsn "$DDL_DSN" --tz Asia/Shanghai --days 7

# Validate configuration before rollout
golog-server config-check --config /etc/golog/golog.yaml

# Run roles independently
golog-server --config /etc/golog/golog.yaml --roles collector
golog-server --config /etc/golog/golog.yaml --roles chunker,indexer,query
golog-server --config /etc/golog/golog.yaml --roles compactor,retention
```

Full deployment, configuration reference, Prometheus metrics, security hardening, and incident runbooks are documented in [docs/operations.md](docs/operations.md).

---

## Repository Structure

| Path | Description |
|---|---|
| [`server/`](server/) | Go backend (`golog-server`, `golog-ddl`, `golog-loadgen`), DDD bounded contexts, `glseg v2` codec, SQL migrations, embedded UI host |
| [`sdk/go/`](sdk/go/) | Go SDK (`golog`, `middleware/nethttp`, `middleware/gin`) |
| [`sdk/java/`](sdk/java/) | Java multi-module Maven SDK (`core`, `logback`, `log4j2`, `log4j1`, `servlet-javax/jakarta`, `spring-boot2/3-starter`, `golog-all`) |
| [`sdk/python/`](sdk/python/) | Python SDK (`golog-sdk`) with optional framework extras |
| [`sdk/node/`](sdk/node/) | Node.js SDK (`@wyeye/golog-sdk` on GitHub Packages) with pino / Fastify / Express / fetch adapters |
| [`web/`](web/) | React 18 + TypeScript + Vite console + standalone mock API (`npm run mock`) |
| [`examples/`](examples/) | Cross-language microservice demo (`java-legacy`, `java-gateway`, `go-inventory`, `py-pricing`) |
| [`deploy/`](deploy/) | Multi-stage `Dockerfile`, `docker-compose.yml`, `docker-compose.full.yml`, `golog.example.yaml` |
| [`scripts/`](scripts/) | DDD dependency checker (`depcheck.sh`), cross-language E2E harness (`e2e.sh`), load test runner (`loadtest.sh`) |
| [`docs/`](docs/README.md) | Architecture, domain model, protocol, API, `glseg v2`, storage, operations, and performance docs |

---

## Status & Verification

- **Implemented & Verified**: Full server (`collector`, `chunker`, `indexer`, `compactor`, `retention`, `query`), Go/Java/Python/Node.js SDKs, embedded Web UI, cross-language examples, unit/race/integration tests (`make ci`), and automated E2E (`make e2e`).
- **Synthetic Load Test** ([docs/loadtest.md](docs/loadtest.md)): Single-process `--roles all` sustained 2,300 logs/s for 10 minutes (~200 GB/day equivalent) plus 12,000 logs/s peak (and 40,000 logs/s short burst) with zero data loss verified across S3 manifests and hot tables.
- **Pending Production Validation**: Real GoldenDB environment compatibility spike ([docs/ddl/goldendb/README.md](docs/ddl/goldendb/README.md)) and real-world production log corpus benchmarking (compression ratio, token index / Bloom saturation, real S3 concurrent Range GET latency).

---

## Documentation

Full index: **[docs/README.md](docs/README.md)** *(detailed technical & operations references are in Chinese; the MCP guide is available in both English and Chinese)*.

| Topic | Document |
|---|---|
| Architecture & Storage | [docs/architecture.md](docs/architecture.md) · [docs/storage.md](docs/storage.md) · [docs/glseg.md](docs/glseg.md) · [docs/ddl/mysql/](docs/ddl/mysql/) |
| Protocol, HTTP API & MCP | [docs/protocol.md](docs/protocol.md) · [docs/api.md](docs/api.md) · [docs/mcp.en.md](docs/mcp.en.md) ([中文](docs/mcp.md)) |
| SDK Onboarding & Examples | [docs/sdk-quickstart.md](docs/sdk-quickstart.md) · [docs/sdk-design.md](docs/sdk-design.md) · [docs/examples.md](docs/examples.md) |
| Operations, Load Testing & Release | [docs/operations.md](docs/operations.md) · [docs/loadtest.md](docs/loadtest.md) · [docs/release.md](docs/release.md) |

---

## Contributing & Security

- Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, DDD dependency rules, and testing guidelines.
- To report a security vulnerability, please follow [SECURITY.md](SECURITY.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
