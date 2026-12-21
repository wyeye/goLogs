# @wyeye/golog-sdk — goLogs Node.js SDK

Official Node.js client for the goLogs Collector (protocol **v1**). It ships a
bounded, batching, retrying reporting pipeline, an `AsyncLocalStorage` based
tracing API and optional adapters for **pino**, **Fastify**, **Express/Connect**
(`node:http`) and **`fetch`**. The core has **zero runtime dependencies**
(`node:http`, `node:zlib`, `node:async_hooks`).

- Node **20+**, ESM and CommonJS, bundled TypeScript types
- never blocks the caller and never throws from logging paths
- bounded queue with WARN+ reserve, batching, gzip, retry/backoff, `Retry-After`

One-page onboarding (key, env, lifecycle, verification, expectations):
[docs/sdk-quickstart.md](../../docs/sdk-quickstart.md). Design and shared behaviour
of all SDKs: [docs/sdk-design.md](../../docs/sdk-design.md), wire format:
[docs/protocol.md](../../docs/protocol.md).

## Install

```ini
@wyeye:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
```

Write that into the project `.npmrc` (don't commit it), then:

```bash
npm i @wyeye/golog-sdk            # current channel: GitHub Packages, v0.1.0
```

GitHub Packages requires a token with the `read:packages` scope even for public
packages, so anonymous installs are not possible. The import specifier must match
the installed package name: `@wyeye/golog-sdk` here.

Zero-auth alternatives:

```bash
# tarball attached to the sdk/node/v0.1.0 release (package name: @wyeye/golog-sdk)
npm i https://github.com/wyeye/goLogs/releases/download/sdk/node/v0.1.0/wyeye-golog-sdk-0.1.0.tgz
# from a source checkout
cd sdk/node && npm ci && npm run build && npm pack      # -> wyeye-golog-sdk-0.1.0.tgz
npm install /path/to/wyeye-golog-sdk-0.1.0.tgz
```

The tarball keeps the `@wyeye/golog-sdk` package name, so imports stay
`@wyeye/golog-sdk` (and `@wyeye/golog-sdk/pino`, `/fastify`, `/http`, `/fetch`)
regardless of whether it came from GitHub Packages, npmjs or a local `npm pack`.
The optional npmjs publish uses the same package name when `NPM_TOKEN` is
configured. The core has zero runtime dependencies.

## Quick start

```ts
import * as golog from '@wyeye/golog-sdk';

golog.init({
  endpoint: 'https://logs.example.com',   // Collector base URL, without /api/v1
  apiKey: 'gl_prod_xxx',
  service: 'order-svc',
});                                        // or just golog.init() with GOLOG_* env vars

const log = golog.defaultClient()!;
await golog.withSpan('create_order', async (span) => {
  span.setAttribute('order_id', 1);
  try {
    throw new Error('db timeout');
  } catch (err) {
    log.error('create order failed', { err, orderId: 1, user: 'u-1' });   // trace_id/span_id attached
  }
});

await golog.shutdown();                    // drain the queue before exiting
```

`golog.init()` reads the same `GOLOG_*` environment variables as the other SDKs
(`GOLOG_ENDPOINT`, `GOLOG_API_KEY`, `GOLOG_SERVICE`, ...); explicit options win.
It **throws** on an unusable configuration (missing endpoint/key/service, malformed
service name or level). Everything after `init()` never throws; wrap `init()` in a
`try/catch` if observability must never stop your service from starting.

### Direct logging API

`client.debug|info|warn|error|fatal(message, fields?)`. A `fields.err` (or
`fields.error`) holding an `Error` becomes the record's `error` (type, message,
stack and the `cause` chain). `fields` values keep their JSON type; nested
objects/arrays become compact JSON strings; keys matching `maskKeys` are masked.

## pino

```ts
import pino from 'pino';
import { createPinoStream, pinoMixin } from '@wyeye/golog-sdk/pino';

const logger = pino(
  { mixin: pinoMixin },   // optional: trace_id / span_id in your stdout lines too
  pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]),
);
```

Levels map 10/20 → DEBUG, 30 → INFO, 40 → WARN, 50 → ERROR, 60 → FATAL; `name` →
`logger`; `err` → `error`; the remaining keys become `fields` (`pid`/`hostname`
are dropped, they are already in the resource). The line is attributed to the
tracing context active when the log call happens.

## Fastify

```ts
import Fastify from 'fastify';
import pino from 'pino';
import { gologFastify } from '@wyeye/golog-sdk/fastify';
import { createPinoStream } from '@wyeye/golog-sdk/pino';

const app = Fastify({
  logger: { stream: pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]) },
});
await app.register(gologFastify, { ignorePaths: ['/health'] });
```

One SERVER span per request (`GET /orders/:id`, route template, never the raw path),
`traceparent` extracted/continued, the span is the current context in hooks and
handlers (also after body parsing), `X-Trace-Id` is echoed, 5xx and thrown errors
mark the span ERROR. `http.target` is the path only: query strings are never stored.

## Express / Connect / `node:http`

```ts
import { gologMiddleware } from '@wyeye/golog-sdk/http';

app.use(gologMiddleware({ ignorePaths: ['/health', /^\/static\//] }));

// bare node:http
const mw = gologMiddleware();
http.createServer((req, res) => mw(req, res, () => handler(req, res)));
```

## fetch (outbound)

```ts
import { instrumentFetch, wrapFetch } from '@wyeye/golog-sdk/fetch';

instrumentFetch({ peerService: 'inventory' });    // patch globalThis.fetch (returns a restore function)
const tracedFetch = wrapFetch(fetch);             // or wrap explicitly
```

One CLIENT span per call (`net.peer.name`, `net.peer.port`, optional `peer.service`),
`traceparent` injected, transport errors recorded with URL query/userinfo scrubbed.
The SDK's own delivery uses `node:http`, so it never traces itself.

## Tracing API

```ts
const span = golog.startSpan('work', { kind: 'INTERNAL', attributes: { a: 1 } });   // child of the current context
span.run(() => { /* span is the current context here */ });
span.setAttribute('k', 'v'); span.recordException(err); span.end();

golog.withSpan('name', async (span) => { /* ... */ });   // current + ended + errors recorded
golog.inject(headers);                                   // outbound traceparent (object or Headers)
golog.extract(req.headers);                              // inbound traceparent -> TraceContext | undefined
golog.runWithContext(ctx, fn);
```

Head sampling (`traceSampleRatio`) is decided from the trace id and propagated in
the `traceparent` flags. Logs always carry the trace id; error spans are reported
even when unsampled (`alwaysReportErrorSpans`).

## Configuration

Options are camelCase; environment variables are the shared `GOLOG_*` names.
Durations are **milliseconds** in options; env values accept `500ms`, `1s`, `2m`,
`1h` or a bare number of seconds.

| Option | Env | Default | Meaning |
|---|---|---|---|
| `endpoint` | `GOLOG_ENDPOINT` | required | Collector base URL (a sub-path such as `https://host/gologs` is fine) |
| `apiKey` | `GOLOG_API_KEY` | required | write key (`gl_<env>_<random>`) |
| `service` | `GOLOG_SERVICE` | required | service name (`[A-Za-z0-9._-]{1,128}`, not `.` or `..`) |
| `instance` | `GOLOG_INSTANCE` | `<hostname>-<pid>` | instance name |
| `env` / `version` | `GOLOG_ENV` / `GOLOG_VERSION` | empty | deployment labels |
| `minLevel` | `GOLOG_MIN_LEVEL` | `INFO` | drop records below this level |
| `batchMaxRecords` | `GOLOG_BATCH_MAX_RECORDS` | `500` | max records per request |
| `batchMaxBytes` | `GOLOG_BATCH_MAX_BYTES` | `1048576` | max uncompressed bytes per request |
| `flushIntervalMs` | `GOLOG_FLUSH_INTERVAL` | `1000` | max wait before a partial batch is sent |
| `queueSize` | `GOLOG_QUEUE_SIZE` | `10000` | queue capacity (+10% reserve for WARN+) |
| `compress` | `GOLOG_COMPRESS` | `gzip` | `gzip` / `none` |
| `timeoutMs` | `GOLOG_TIMEOUT` | `5000` | per-request HTTP timeout |
| `maxRetries` | `GOLOG_MAX_RETRIES` | `5` | retries per batch (`0` disables retries) |
| `maxRetryAgeMs` | `GOLOG_MAX_RETRY_AGE` | `120000` | give up on a batch older than this |
| `traceSampleRatio` | `GOLOG_TRACE_SAMPLE_RATIO` | `1` | head sampling ratio (recommend `0.1` in production) |
| `alwaysReportErrorSpans` | `GOLOG_ALWAYS_REPORT_ERROR_SPANS` | `true` | report failed spans even when unsampled |
| `maskKeys` | `GOLOG_MASK_KEYS` | `password,passwd,secret,token,authorization,card` | field names whose values become `***` |
| `enabled` | `GOLOG_ENABLED` | `true` | master switch |
| `captureCaller` | `GOLOG_CAPTURE_CALLER` | `auto` | direct API only: caller (`file:line`) for WARN+ (`auto`), always, never |
| — | — | `flushOnExit: true` | flush on `beforeExit` (option only) |

## Lifecycle

- **Flush on natural exit**: when the event loop drains, the SDK flushes pending
  records (`beforeExit`). That does **not** happen on `process.exit()`, on an
  uncaught crash or on `SIGTERM`/`SIGINT` with a default handler.
- **Graceful shutdown**: call `await golog.shutdown()` (or `await client.close()`)
  from your own signal handler, before `process.exit()`:

  ```ts
  for (const signal of ['SIGTERM', 'SIGINT'] as const) {
    process.once(signal, async () => {
      await app.close();
      await golog.shutdown(5000);
      process.exit(0);
    });
  }
  ```
- `await golog.flush()` waits until everything queued was handed to the transport
  (use it in short-lived jobs and tests).
- Delivery uses `node:http(s)`, which does not read `HTTP_PROXY`/`HTTPS_PROXY`: point
  `endpoint` at a host that is reachable directly (or through your gateway).
- No disk spill in v1: records still in the queue are lost on a crash/`kill -9`.
- Cluster / worker threads: call `golog.init()` in every worker; the default
  `instance` includes the pid.

## Delivery semantics

At-least-once; each batch carries a ULID `batch_id` (also the `X-Golog-Batch-Id`
header) that stays the same across retries, so the Collector de-duplicates.
Status handling follows [docs/protocol.md](../../docs/protocol.md) §4.2: 400 and
other 4xx drop the batch, 401/403 drop it and pause the sender, 413 splits the
batch, 408/429/5xx/network errors retry with backoff (`200ms × 2^n`, ±20%, ≤30s,
`Retry-After` honoured). When the queue is full DEBUG/INFO are dropped first;
the drop count is attached as `fields.dropped` to the next WARN+ record and
`golog.stats()` exposes `enqueued`, `dropped_queue`, `dropped_retry`,
`dropped_rejected`, `sent_batches`, `sent_records`, `retry_count`,
`internal_errors`, `last_error`. A self-monitor line goes to stderr at most once a
minute, and only when something was dropped or failed.

## Development

```bash
npm ci
npm test            # vitest: conformance vectors, config, sender (+ fault-injection fuzz), transport, adapters, exit flush
npm run typecheck
npm run build       # dist/esm + dist/cjs
node examples/fastify-pino.mjs    # needs GOLOG_ENDPOINT / GOLOG_API_KEY / GOLOG_SERVICE
```

The test-suite runs every case of `sdk/testdata/protocol/serialization.json`
against this SDK's encoder, like the other SDKs.
