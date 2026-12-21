/**
 * Contract test: boots the mock API on a random port and asserts that every
 * endpoint matches the TypeScript shapes in `types.ts` (docs/api.md).
 * @vitest-environment node
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createMockServer, type MockServer } from '../../mock/server.mjs';
import type {
  App,
  AppListResponse,
  ChunkListResponse,
  CreateKeyResponse,
  DdlPlanResponse,
  HealthResponse,
  InstanceListResponse,
  Level,
  LogContextResponse,
  LogRecord,
  LogSearchResponse,
  RetentionPoliciesResponse,
  SamplingRulesResponse,
  ServiceListResponse,
  StatsOverviewResponse,
  StorageUsageResponse,
  SystemInfo,
  TraceDetail,
  TraceListResponse,
} from './types';

const TOKEN = 'contract-test-token';
const LEVELS: Level[] = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

let mock: MockServer;
let base = '';
let nowMs = 0;
let nowUs = 0;

interface CallResult<T> {
  status: number;
  body: T;
  raw: string;
}

async function call<T>(
  path: string,
  init: RequestInit = {},
  auth = true,
): Promise<CallResult<T>> {
  const headers: Record<string, string> = { ...(init.headers as Record<string, string> | undefined) };
  if (auth) headers.authorization = `Bearer ${TOKEN}`;
  if (init.body !== undefined && !headers['content-type']) {
    headers['content-type'] = 'application/json';
  }
  const res = await fetch(`${base}${path}`, { ...init, headers });
  const raw = await res.text();
  let body: unknown = null;
  if (raw) {
    try {
      body = JSON.parse(raw);
    } catch {
      body = raw;
    }
  }
  return { status: res.status, body: body as T, raw };
}

async function ok<T>(path: string, init: RequestInit = {}): Promise<T> {
  const result = await call<T>(path, init);
  expect(result.status, `${path}: ${result.raw}`).toBe(200);
  return result.body;
}

async function failure(
  path: string,
  init: RequestInit = {},
): Promise<{ status: number; code: string; details?: Record<string, unknown> }> {
  const result = await call<{ error?: { code?: string; details?: Record<string, unknown> } }>(
    path,
    init,
  );
  expect(result.status, `${path}: ${result.raw}`).toBeGreaterThanOrEqual(400);
  return {
    status: result.status,
    code: result.body?.error?.code ?? '',
    details: result.body?.error?.details,
  };
}

const iso = (ms: number): string => new Date(ms).toISOString();
const qs = (params: Record<string, string | number | undefined | string[]>): string => {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined) continue;
    for (const item of Array.isArray(value) ? value : [value]) search.append(key, String(item));
  }
  return search.toString();
};

function assertLogRecord(record: LogRecord): void {
  expect(typeof record.id).toBe('string');
  expect(record.id.length).toBeGreaterThan(0);
  expect(typeof record.ts_us).toBe('number');
  // epoch microseconds, safely below 2^53
  expect(record.ts_us).toBeGreaterThan(1_000_000_000_000_000);
  expect(record.ts_us).toBeLessThan(4_000_000_000_000_000);
  expect(LEVELS).toContain(record.level);
  expect(typeof record.service).toBe('string');
  expect(typeof record.instance).toBe('string');
  expect(typeof record.msg).toBe('string');
  expect(record.fields === undefined || typeof record.fields === 'object').toBe(true);
  expect(typeof record.trace_id).toBe('string');
  expect(typeof record.span_id).toBe('string');
}

beforeAll(async () => {
  mock = createMockServer({ seed: 7 });
  const address = await mock.listen(0);
  base = `${address.url}/api/v1`;
  nowUs = mock.data.nowUs;
  nowMs = Math.floor(nowUs / 1000);
});

afterAll(async () => {
  await mock.close();
});

describe('auth + health', () => {
  it('requires a bearer token', async () => {
    const result = await call('/services?from=1&to=2', {}, false);
    expect(result.status).toBe(401);
    expect((result.body as unknown as { error: { code: string } }).error.code).toBe('UNAUTHORIZED');
  });

  it('serves system info (version, node, roles, seal timing) for the console', async () => {
    const info = await ok<SystemInfo>('/system/info');
    expect(typeof info.version).toBe('string');
    expect(info.version.length).toBeGreaterThan(0);
    expect(typeof info.node_id).toBe('string');
    expect(info.node_id.length).toBeGreaterThan(0);
    expect(Array.isArray(info.roles)).toBe(true);
    expect(info.roles).toContain('query');
    expect(info.server_time_us).toBeGreaterThan(1_000_000_000_000_000);
    expect(typeof info.bucket_tz).toBe('string');
    expect(info.retention.hot_days).toBeGreaterThanOrEqual(1);
    expect(info.retention.cold_days).toBeGreaterThanOrEqual(info.retention.hot_days);
    expect(LEVELS).toContain(info.retention.hot_min_level);
    expect(typeof info.query?.seal_lag_seconds).toBe('number');
    expect(typeof info.chunker?.segment_max_age_seconds).toBe('number');

    const anonymous = await call('/system/info', {}, false);
    expect(anonymous.status).toBe(401);
  });

  it('serves storage usage with consistent totals per application and service', async () => {
    const usage = await ok<StorageUsageResponse>('/storage/usage');
    expect(usage.totals.total_bytes).toBe(
      usage.totals.database_bytes + usage.totals.object_store_bytes,
    );
    expect(['s3', 'local']).toContain(usage.object_store.type);
    expect(usage.totals.redis_memory_bytes).toBe(usage.redis.used_bytes);
    expect(usage.redis.stream_bytes + usage.redis.other_bytes).toBe(usage.redis.used_bytes);
    expect(usage.database.total_bytes).toBe(
      usage.database.hot_logs.total_bytes +
        usage.database.hot_spans.total_bytes +
        usage.database.meta.total_bytes,
    );
    expect(usage.apps.length).toBeGreaterThan(0);
    for (const app of [...usage.apps, usage.unattributed]) {
      expect(app.total_bytes).toBe(app.services.reduce((acc, svc) => acc + svc.total_bytes, 0));
      expect(app.object_bytes).toBe(app.services.reduce((acc, svc) => acc + svc.object_bytes, 0));
    }
    const sorted = usage.apps.map((app) => app.total_bytes);
    expect(sorted).toEqual([...sorted].sort((a, b) => b - a));

    const anonymous = await call('/storage/usage', {}, false);
    expect(anonymous.status).toBe(401);
  });

  it('serves health/readiness/metrics without auth', async () => {
    const health = await call<HealthResponse>('/healthz', {}, false);
    expect(health.status).toBe(200);
    expect(health.body.status).toBe('ok');

    const ready = await call<HealthResponse>('/readyz', {}, false);
    expect(ready.status).toBe(200);
    expect(ready.body.status).toBe('ok');

    const metrics = await call<string>('/metrics', {}, false);
    expect(metrics.status).toBe(200);
    expect(metrics.raw).toContain('mock_up 1');
  });
});

describe('GET /logs', () => {
  const window15m = () => ({ from: nowMs - 900_000, to: nowMs });

  it('validates required/invalid time ranges', async () => {
    expect((await failure('/logs')).code).toBe('TIME_RANGE_REQUIRED');
    expect((await failure(`/logs?${qs({ from: nowMs, to: nowMs })}`)).code).toBe(
      'TIME_RANGE_INVALID',
    );
    expect((await failure(`/logs?${qs({ from: 'yesterday', to: nowMs })}`)).code).toBe(
      'TIME_RANGE_INVALID',
    );
    expect((await failure(`/logs?${qs({ from: nowMs, to: nowMs - 1 })}`)).code).toBe(
      'TIME_RANGE_INVALID',
    );
  });

  it('accepts RFC3339 times as well as epoch milliseconds', async () => {
    const body = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: iso(nowMs - 3_600_000),
        to: iso(nowMs),
        service: 'order-svc',
        level_min: 'INFO',
        limit: 5,
      })}`,
    );
    expect(body.items.length).toBeLessThanOrEqual(5);
    body.items.forEach(assertLogRecord);
    expect(body.window.from_us).toBeGreaterThan(0);
    expect(body.window.to_us).toBeGreaterThan(body.window.from_us);
  });

  it('returns the documented response envelope', async () => {
    const body = await ok<LogSearchResponse>(
      `/logs?${qs({ ...window15m(), service: 'order-svc', level_min: 'INFO', limit: 10 })}`,
    );
    expect(Array.isArray(body.items)).toBe(true);
    expect(body.next_cursor === null || typeof body.next_cursor === 'string').toBe(true);
    expect(body.window).toHaveProperty('from_us');
    expect(body.window).toHaveProperty('to_us');
    expect(body.window).toHaveProperty('clamped');
    expect(body.stats.path).toMatch(/hot|cold|mixed/);
    expect(typeof body.stats.scanned_segments).toBe('number');
    expect(typeof body.stats.scanned_bytes).toBe('number');
    expect(typeof body.stats.elapsed_ms).toBe('number');
    expect(Array.isArray(body.warnings)).toBe(true);
    expect(body.warnings).toContain('recent_gap');
    // (C) recent_gap is present exactly when the warning is present.
    expect(body.recent_gap).toBeTruthy();
    expect(body.recent_gap!.from_us).toBeLessThan(body.recent_gap!.to_us);
    expect(body.recent_gap!.to_us).toBe(body.window.to_us);
    expect(body.recent_gap!.min_level).toBe('WARN');
  });

  it('omits recent_gap when the cold-path warning does not apply', async () => {
    const body = await ok<LogSearchResponse>(
      `/logs?${qs({ ...window15m(), service: 'order-svc', level_min: 'WARN', limit: 5 })}`,
    );
    expect(body.warnings).not.toContain('recent_gap');
    expect(Object.prototype.hasOwnProperty.call(body, 'recent_gap')).toBe(false);
  });

  it('honours level_min, order, limit and service filters', async () => {
    const errors = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'ERROR',
        limit: 20,
      })}`,
    );
    expect(errors.items.length).toBeGreaterThan(0);
    for (const item of errors.items) expect(['ERROR', 'FATAL']).toContain(item.level);

    const asc = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'WARN',
        order: 'asc',
        limit: 5,
      })}`,
    );
    for (let i = 1; i < asc.items.length; i++) {
      expect(asc.items[i]!.ts_us).toBeGreaterThanOrEqual(asc.items[i - 1]!.ts_us);
    }

    const desc = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'WARN',
        limit: 5,
      })}`,
    );
    for (let i = 1; i < desc.items.length; i++) {
      expect(desc.items[i]!.ts_us).toBeLessThanOrEqual(desc.items[i - 1]!.ts_us);
    }

    expect((await failure(`/logs?${qs({ ...window15m(), limit: 5000 })}`)).code).toBe(
      'INVALID_PARAM',
    );
    expect((await failure(`/logs?${qs({ ...window15m(), order: 'sideways' })}`)).code).toBe(
      'INVALID_PARAM',
    );
    expect((await failure(`/logs?${qs({ ...window15m(), level_min: 'TRACE2' })}`)).code).toBe(
      'INVALID_PARAM',
    );
    expect((await failure(`/logs?${qs({ ...window15m(), span_id: '00f067aa0ba902b7' })}`)).code).toBe(
      'INVALID_PARAM',
    );
  });

  it('implements the window policy (api.md §2)', async () => {
    // Hot path (level_min >= WARN, no q): up to 15 days.
    const hot17h = await ok<LogSearchResponse>(
      `/logs?${qs({ from: nowMs - 17 * 3_600_000, to: nowMs, level_min: 'WARN', limit: 1 })}`,
    );
    expect(hot17h.stats.path).toBe('hot');

    // Hot path with q: max 24h.
    const tooLargeQ = await failure(
      `/logs?${qs({
        from: nowMs - 2 * 86_400_000,
        to: nowMs,
        level_min: 'WARN',
        q: 'timeout',
      })}`,
    );
    expect(tooLargeQ.code).toBe('TIME_RANGE_TOO_LARGE');
    expect(tooLargeQ.details?.max_window_seconds).toBe(86_400);

    // Cold path without service: max 6h.
    const tooLargeCold = await failure(
      `/logs?${qs({ from: nowMs - 7 * 3_600_000, to: nowMs, level_min: 'INFO' })}`,
    );
    expect(tooLargeCold.code).toBe('TIME_RANGE_TOO_LARGE');
    expect(tooLargeCold.details?.max_window_seconds).toBe(21_600);

    // Cold path with service: 24h allowed but the scan budget rejects >2h
    // without a service.
    const budget = await failure(
      `/logs?${qs({ from: nowMs - 3 * 3_600_000, to: nowMs, level_min: 'INFO' })}`,
    );
    expect(budget.code).toBe('SCAN_BUDGET_EXCEEDED');
    expect(typeof budget.details?.estimated_bytes).toBe('number');
    expect(typeof budget.details?.estimated_segments).toBe('number');

    // contains: has a stricter 1h budget.
    const containsBudget = await failure(
      `/logs?${qs({
        from: nowMs - 2 * 3_600_000,
        to: nowMs,
        level_min: 'INFO',
        service: 'order-svc',
        q: 'contains:pool',
      })}`,
    );
    expect(containsBudget.code).toBe('SCAN_BUDGET_EXCEEDED');

    // trace_id: 24h with Bloom pruning is fine.
    const traces = await ok<TraceListResponse>(
      `/traces?${qs({ from: nowMs - 86_400_000, to: nowMs, limit: 1 })}`,
    );
    const traceId = traces.items[0]?.trace_id;
    expect(traceId).toBeTruthy();
    const byTrace = await ok<LogSearchResponse>(
      `/logs?${qs({ from: nowMs - 86_400_000, to: nowMs, trace_id: traceId, limit: 5 })}`,
    );
    expect(byTrace.stats.path).toBe('mixed');
  });

  it('clamps partially out-of-retention windows and rejects fully expired ones', async () => {
    const day = 86_400_000;
    const oldFrom = nowMs - 200 * day;
    const outOfRetention = await failure(
      `/logs?${qs({ from: oldFrom, to: oldFrom + 3_600_000, level_min: 'INFO' })}`,
    );
    expect(outOfRetention.code).toBe('TIME_RANGE_OUT_OF_RETENTION');
    expect(typeof outOfRetention.details?.retention_from_us).toBe('number');

    const clamped = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 180 * day - 3_600_000,
        to: nowMs - 180 * day + 3_600_000,
        service: 'order-svc',
        level_min: 'INFO',
      })}`,
    );
    expect(clamped.window.clamped).toBe(true);
    expect(clamped.warnings).toContain('window_clamped');
    expect(clamped.window.from_us).toBe(outOfRetention.details?.retention_from_us);
  });

  it('simulates scan_truncated on long service-scoped cold scans', async () => {
    const body = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 6 * 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        limit: 5,
      })}`,
    );
    expect(body.stats.scan_truncated).toBe(true);
    expect(body.warnings).toContain('scan_truncated');
  });

  it('paginates with an opaque cursor that carries window + filters', async () => {
    const params = qs({
      from: nowMs - 3_600_000,
      to: nowMs,
      service: 'order-svc',
      level_min: 'WARN',
      limit: 3,
    });
    const first = await ok<LogSearchResponse>(`/logs?${params}`);
    expect(first.items).toHaveLength(3);
    expect(first.next_cursor).toBeTruthy();
    expect(first.next_cursor).not.toContain('{');
    expect(first.next_cursor).not.toContain(' ');

    const second = await ok<LogSearchResponse>(
      `/logs?${params}&cursor=${encodeURIComponent(first.next_cursor as string)}`,
    );
    expect(second.window).toEqual(first.window);
    expect(second.items[0]?.ts_us).toBeLessThanOrEqual(first.items[2]!.ts_us);

    // Changing filters invalidates the cursor.
    const mismatch = await failure(
      `/logs?${params.replace('limit=3', 'limit=4')}&cursor=${encodeURIComponent(
        first.next_cursor as string,
      )}`,
    );
    expect(mismatch.code).toBe('INVALID_CURSOR');
    expect((await failure(`/logs?${params}&cursor=garbage`)).code).toBe('INVALID_CURSOR');
  });

  it('implements keyword semantics (AND, phrase, -neg, contains:)', async () => {
    const tokenizeLoose = (text: string): string[] =>
      text.toLowerCase().match(/[\p{L}\p{N}_]+/gu) ?? [];
    const containsSequence = (haystack: string[], needle: string[]): boolean =>
      haystack.some((_, start) => needle.every((token, offset) => haystack[start + offset] === token));
    const recordText = (item: LogRecord): string =>
      `${item.msg} ${item.error?.type ?? ''} ${item.error?.message ?? ''}`;

    // Phrase semantics: build a quoted phrase from a known record's tokens.
    const timeoutBase = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: 'timeout',
        limit: 10,
      })}`,
    );
    expect(timeoutBase.items.length).toBeGreaterThan(0);
    const phraseTokens = tokenizeLoose(timeoutBase.items[0]!.msg).slice(0, 3);
    expect(phraseTokens.length).toBeGreaterThanOrEqual(2);
    const phrase = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: `"${phraseTokens.join(' ')}"`,
        limit: 10,
      })}`,
    );
    expect(phrase.items.length).toBeGreaterThan(0);
    for (const item of phrase.items) {
      expect(containsSequence(tokenizeLoose(recordText(item)), phraseTokens)).toBe(true);
    }

    // AND semantics: derive two tokens from a known record and require both.
    const base = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: 'order',
        limit: 20,
      })}`,
    );
    expect(base.items.length).toBeGreaterThan(0);
    const sampleTokens = (base.items[0]!.msg.toLowerCase().match(/[a-z0-9_]+/g) ?? []).slice(0, 2);
    expect(sampleTokens.length).toBe(2);
    const andQuery = sampleTokens.join(' ');
    const and = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: andQuery,
        limit: 10,
      })}`,
    );
    expect(and.items.length).toBeGreaterThan(0);
    for (const item of and.items) {
      const text = `${item.msg} ${item.error?.type ?? ''} ${item.error?.message ?? ''}`.toLowerCase();
      for (const token of sampleTokens) expect(text).toContain(token);
    }

    const negated = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: 'order -timeout',
        limit: 10,
      })}`,
    );
    for (const item of negated.items) {
      expect(item.msg.toLowerCase()).not.toContain('timeout');
    }

    // Derive the substring from a record that is known to be in the window:
    // the seeded mock messages are time-dependent, so hardcoding "pool" made
    // this test fail in hours without that template.
    const containsNeedle = sampleTokens.find((token) => token.length >= 2) ?? sampleTokens[0]!;
    const contains = await ok<LogSearchResponse>(
      `/logs?${qs({
        from: nowMs - 3_600_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'INFO',
        q: `contains:${containsNeedle}`,
        limit: 10,
      })}`,
    );
    expect(contains.items.length).toBeGreaterThan(0);
    for (const item of contains.items) {
      expect(
        `${item.msg} ${item.error?.type ?? ''} ${item.error?.message ?? ''}`.toLowerCase(),
      ).toContain(containsNeedle);
    }

    // A query with only negative terms is rejected (api.md §3.2).
    expect(
      (
        await failure(
          `/logs?${qs({
            from: nowMs - 600_000,
            to: nowMs,
            service: 'order-svc',
            q: '-timeout',
          })}`,
        )
      ).code,
    ).toBe('INVALID_PARAM');
  });
});

describe('GET /logs/{id} and /logs/{id}/context', () => {
  it('point-looks-up hot records by id alone', async () => {
    const hot = await ok<LogSearchResponse>(
      `/logs?${qs({ from: nowMs - 3_600_000, to: nowMs, service: 'order-svc', level_min: 'ERROR', limit: 1 })}`,
    );
    const record = hot.items[0]!;
    const single = await ok<LogRecord>(`/logs/${record.id}`);
    expect(single.id).toBe(record.id);
    assertLogRecord(single);

    const context = await ok<LogContextResponse>(
      `/logs/${record.id}/context?${qs({
        service: record.service,
        ts_us: record.ts_us,
        before: 3,
        after: 3,
      })}`,
    );
    expect(context.anchor_id).toBe(record.id);
    expect(context.scope).toBe('instance');
    expect(context.items.some((item) => item.id === record.id)).toBe(true);
    context.items.forEach(assertLogRecord);

    const badScope = await call<{ error: { code: string } }>(
      `/logs/${record.id}/context?${qs({ service: record.service, ts_us: record.ts_us, scope: 'world' })}`,
    );
    expect(badScope.status).toBe(400);
    expect(badScope.body.error.code).toBe('INVALID_PARAM');
  });

  it('requires service+ts_us hints for cold (INFO/DEBUG) records', async () => {
    const cold = await ok<LogSearchResponse>(
      `/logs?${qs({
        // 24h so the deterministic seed always contains a match regardless of the
        // time of day the suite runs at (a 1h window was clock-dependent).
        from: nowMs - 86_400_000,
        to: nowMs,
        service: 'order-svc',
        level_min: 'DEBUG',
        q: 'cache',
        limit: 50,
      })}`,
    );
    const record = cold.items.find((item) => item.level === 'INFO' || item.level === 'DEBUG');
    expect(record).toBeTruthy();
    const target = record as LogRecord;

    const withoutHints = await call<{ error: { code: string; details?: unknown } }>(
      `/logs/${target.id}`,
    );
    expect(withoutHints.status).toBe(400);
    expect(withoutHints.body.error.code).toBe('INVALID_PARAM');

    const withHints = await ok<LogRecord>(
      `/logs/${target.id}?${qs({ service: target.service, ts_us: target.ts_us })}`,
    );
    expect(withHints.id).toBe(target.id);

    expect(
      (await call(`/logs/${target.id}?${qs({ service: 'pay-svc', ts_us: target.ts_us })}`)).status,
    ).toBe(404);
    expect((await call('/logs/999999999')).status).toBe(404);
  });
});

describe('GET /logs/stream (SSE)', () => {
  it('emits log events (token via query param for EventSource)', async () => {
    const response = await fetch(
      `${base}/logs/stream?${qs({ service: 'order-svc', level_min: 'INFO', token: TOKEN })}`,
    );
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toContain('text/event-stream');
    const reader = response.body?.getReader();
    expect(reader).toBeTruthy();

    const decoder = new TextDecoder();
    let buffer = '';
    let logEvent: { id: string; ts_us: number; level: string; msg: string } | null = null;
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline && !logEvent) {
      const { value, done } = await reader!.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let boundary = buffer.indexOf('\n\n');
      while (boundary >= 0) {
        const chunk = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        if (chunk.startsWith('event: log')) {
          const dataLine = chunk.split('\n').find((line) => line.startsWith('data: '));
          if (dataLine) logEvent = JSON.parse(dataLine.slice('data: '.length));
        }
        boundary = buffer.indexOf('\n\n');
      }
    }
    await reader?.cancel();
    expect(logEvent).toBeTruthy();
    expect(typeof logEvent?.id).toBe('string');
    expect(typeof logEvent?.ts_us).toBe('number');
    expect(logEvent?.msg.length).toBeGreaterThan(0);

    expect((await call('/logs/stream?service=order-svc', {}, false)).status).toBe(401);
    expect((await failure('/logs/stream')).code).toBe('INVALID_PARAM');
  });
});

describe('GET /traces and /traces/{id}', () => {
  it('lists root spans and paginates', async () => {
    const params = qs({ from: nowMs - 3 * 86_400_000, to: nowMs, limit: 2 });
    const first = await ok<TraceListResponse>(`/traces?${params}`);
    expect(first.items).toHaveLength(2);
    expect(first.next_cursor).toBeTruthy();
    for (const item of first.items) {
      expect(typeof item.trace_id).toBe('string');
      expect(item.trace_id).toMatch(/^[0-9a-f]{32}$/);
      expect(typeof item.root_service).toBe('string');
      expect(typeof item.root_name).toBe('string');
      expect(typeof item.start_us).toBe('number');
      expect(typeof item.duration_us).toBe('number');
      expect(['OK', 'ERROR', 'UNSET']).toContain(item.status);
    }
    const second = await ok<TraceListResponse>(
      `/traces?${params}&cursor=${encodeURIComponent(first.next_cursor as string)}`,
    );
    expect(second.items[0]!.trace_id).not.toBe(first.items[0]!.trace_id);

    expect((await failure(`/traces?${qs({ from: nowMs - 8 * 86_400_000, to: nowMs })}`)).code).toBe(
      'TIME_RANGE_TOO_LARGE',
    );
  });

  it('returns assembled spans with depth/offset/self_us and orphan handling', async () => {
    const list = await ok<TraceListResponse>(
      `/traces?${qs({ from: nowMs - 3 * 86_400_000, to: nowMs, limit: 100 })}`,
    );
    const seen = new Set<string>();
    let errorTrace: TraceDetail | null = null;
    let incompleteTrace: TraceDetail | null = null;

    for (const item of list.items) {
      const window = {
        from: Math.round(item.start_us / 1000) - 3_600_000,
        to: Math.round(item.start_us / 1000) + 3_600_000,
      };
      const detail = await ok<TraceDetail>(
        `/traces/${item.trace_id}?${qs({ from: window.from, to: window.to })}`,
      );
      expect(detail.trace_id).toBe(item.trace_id);
      expect(detail.span_count).toBe(detail.spans.length);
      expect(detail.services.length).toBeGreaterThan(0);
      expect(typeof detail.duration_us).toBe('number');
      let lastDepth = 0;
      const ids = new Set(detail.spans.map((span) => span.span_id));
      for (const span of detail.spans) {
        expect(ids.has(span.span_id)).toBe(true);
        expect(span.duration_us).toBeGreaterThan(0);
        expect(span.self_us).toBeGreaterThanOrEqual(0);
        expect(span.self_us).toBeLessThanOrEqual(span.duration_us);
        expect(span.offset_us).toBeGreaterThanOrEqual(0);
        // preorder: depth may not jump more than one level deeper
        expect(span.depth).toBeLessThanOrEqual(lastDepth + 1);
        lastDepth = span.depth;
        if (span.parent_span_id && !ids.has(span.parent_span_id)) {
          expect(span.depth).toBe(0); // orphan mounted as root
        }
        seen.add(span.span_id);
      }
      if (detail.status === 'ERROR' && !errorTrace) errorTrace = detail;
      if (detail.incomplete && !incompleteTrace) incompleteTrace = detail;
    }

    expect(errorTrace).toBeTruthy();
    expect(errorTrace?.spans.some((span) => span.status === 'ERROR')).toBe(true);
    expect(incompleteTrace).toBeTruthy();
    expect(incompleteTrace?.orphan_count).toBeGreaterThan(0);
    expect(incompleteTrace?.spans.some((span) => span.depth === 0)).toBe(true);

    // Unknown trace id -> 404; window > 24h -> TIME_RANGE_TOO_LARGE.
    expect(
      (await call(`/traces/${'0'.repeat(31)}1?${qs({ from: nowMs - 3_600_000, to: nowMs })}`))
        .status,
    ).toBe(404);
    expect(
      (
        await failure(
          `/traces/${list.items[0]!.trace_id}?${qs({ from: nowMs - 25 * 3_600_000, to: nowMs })}`,
        )
      ).code,
    ).toBe('TIME_RANGE_TOO_LARGE');
  });
});

describe('multi-service distributed tracing fields', () => {
  const listWindow = (): { from: number; to: number } => ({
    from: nowMs - 3 * 86_400_000,
    to: nowMs,
  });
  const specialId = 'deadbeefdeadbeefdeadbeefdeadbeef';

  it('adds span_count/services/error_count to trace list items (status = ROOT status)', async () => {
    const list = await ok<TraceListResponse>(
      `/traces?${qs({ ...listWindow(), limit: 100 })}`,
    );
    for (const item of list.items) {
      expect(typeof item.span_count).toBe('number');
      expect(item.span_count as number).toBeGreaterThan(0);
      expect(Array.isArray(item.services)).toBe(true);
      expect((item.services as string[]).length).toBeLessThanOrEqual(20);
      expect(item.services as string[]).toEqual([...(item.services as string[])].sort());
      expect(new Set(item.services as string[]).size).toBe((item.services as string[]).length);
      expect(typeof item.error_count).toBe('number');
      expect(item.error_count as number).toBeGreaterThanOrEqual(0);
    }

    const special = list.items.find((item) => item.trace_id === specialId);
    expect(special).toBeTruthy();
    expect(special?.status).toBe('OK'); // root gateway span is OK...
    expect(special?.error_count).toBe(1); // ...while a downstream span is ERROR
    expect(special?.span_count).toBe(9);
    expect(special?.services).toEqual([
      'gateway',
      'inventory-svc',
      'order-svc',
      'user-svc',
    ]);
    expect(special?.root_service).toBe('gateway');
  });

  it('filters by involved_service (comma and repeated) and ANDs it with service', async () => {
    const comma = await ok<TraceListResponse>(
      `/traces?${qs({ ...listWindow(), involved_service: 'inventory-svc,user-svc', limit: 100 })}`,
    );
    expect(comma.items.length).toBeGreaterThan(0);
    for (const item of comma.items) {
      expect(
        (item.services as string[]).some((service) =>
          ['inventory-svc', 'user-svc'].includes(service),
        ),
      ).toBe(true);
    }
    expect(comma.items.some((item) => item.trace_id === specialId)).toBe(true);

    const repeated = await ok<TraceListResponse>(
      `/traces?${qs({
        ...listWindow(),
        involved_service: ['inventory-svc', 'user-svc'],
        limit: 100,
      })}`,
    );
    expect(repeated.items.map((item) => item.trace_id)).toEqual(
      comma.items.map((item) => item.trace_id),
    );

    const and = await ok<TraceListResponse>(
      `/traces?${qs({
        ...listWindow(),
        service: 'gateway',
        involved_service: 'inventory-svc',
        limit: 100,
      })}`,
    );
    expect(and.items.length).toBeGreaterThan(0);
    for (const item of and.items) {
      expect(item.root_service).toBe('gateway');
      expect(item.services).toContain('inventory-svc');
    }
    expect(and.items.some((item) => item.trace_id === specialId)).toBe(true);

    const none = await ok<TraceListResponse>(
      `/traces?${qs({ ...listWindow(), involved_service: 'no-such-svc', limit: 100 })}`,
    );
    expect(none.items).toEqual([]);
  });

  it('returns service_stats, edges and unreported_calls for the deterministic trace', async () => {
    const detail = await ok<TraceDetail>(
      `/traces/${specialId}?${qs({
        from: Math.round((nowMs - 3_600_000) / 1),
        to: nowMs + 3_600_000,
      })}`,
    );
    expect(detail.status).toBe('OK');
    expect(detail.error_count).toBe(1);
    expect(detail.span_count).toBe(9);
    expect(detail.services).toEqual(['gateway', 'inventory-svc', 'order-svc', 'user-svc']);

    expect(detail.service_stats?.map((stat) => stat.service)).toEqual([
      'gateway',
      'order-svc',
      'inventory-svc',
      'user-svc',
    ]);
    const statsByService = new Map((detail.service_stats ?? []).map((stat) => [stat.service, stat]));
    expect(statsByService.get('gateway')).toMatchObject({ span_count: 2, error_count: 0 });
    expect(statsByService.get('order-svc')).toMatchObject({ span_count: 4, error_count: 0 });
    expect(statsByService.get('inventory-svc')).toMatchObject({ span_count: 2, error_count: 1 });
    expect(statsByService.get('user-svc')).toMatchObject({ span_count: 1, error_count: 0 });
    for (const stat of detail.service_stats ?? []) {
      expect(stat.busy_us).toBeGreaterThan(0);
    }
    expect((detail.service_stats ?? []).reduce((sum, stat) => sum + stat.span_count, 0)).toBe(
      detail.span_count,
    );

    expect(detail.edges).toEqual([
      { from: 'gateway', to: 'order-svc', calls: 1, errors: 0, total_us: 210_000 },
      { from: 'order-svc', to: 'inventory-svc', calls: 1, errors: 1, total_us: 85_000 },
      { from: 'order-svc', to: 'user-svc', calls: 1, errors: 0, total_us: 36_000 },
    ]);

    expect(detail.unreported_calls).toEqual([
      {
        span_id: 'e9'.repeat(8),
        service: 'order-svc',
        name: 'POST http://pay-svc/internal/charge',
        peer: 'pay-svc',
      },
    ]);
    const unreported = detail.unreported_calls![0]!;
    const span = detail.spans.find((item) => item.span_id === unreported.span_id);
    expect(span?.kind).toBe('CLIENT');
    expect(span?.service).toBe(unreported.service);
    expect(span?.attrs?.['rpc.system']).toBe('http');
    expect(detail.spans.some((item) => item.parent_span_id === unreported.span_id)).toBe(false);
  });

  it('keeps the additive detail aggregates consistent for every trace', async () => {
    const list = await ok<TraceListResponse>(
      `/traces?${qs({ ...listWindow(), limit: 100 })}`,
    );
    for (const item of list.items.slice(0, 20)) {
      const window = {
        from: Math.round(item.start_us / 1000) - 3_600_000,
        to: Math.round(item.start_us / 1000) + 3_600_000,
      };
      const detail = await ok<TraceDetail>(`/traces/${item.trace_id}?${qs(window)}`);
      const stats = detail.service_stats ?? [];
      expect(stats.length).toBe(detail.services.length);
      expect(stats.map((stat) => stat.service).sort()).toEqual([...detail.services].sort());
      const firstStart = new Map<string, number>();
      for (const span of detail.spans) {
        firstStart.set(span.service, Math.min(firstStart.get(span.service) ?? Infinity, span.start_us));
      }
      for (let index = 1; index < stats.length; index++) {
        expect(firstStart.get(stats[index - 1]!.service) as number).toBeLessThanOrEqual(
          firstStart.get(stats[index]!.service) as number,
        );
      }
      const ids = new Set(detail.spans.map((span) => span.span_id));
      for (const edge of detail.edges ?? []) {
        expect(detail.services).toContain(edge.from);
        expect(detail.services).toContain(edge.to);
        expect(edge.calls).toBeGreaterThan(0);
        expect(edge.total_us).toBeGreaterThan(0);
      }
      for (const call of detail.unreported_calls ?? []) {
        const span = detail.spans.find((candidate) => candidate.span_id === call.span_id);
        expect(span).toBeTruthy();
        expect(span?.kind).toBe('CLIENT');
        expect(span?.service).toBe(call.service);
        expect(span?.name).toBe(call.name);
        expect(ids.has(call.span_id)).toBe(true);
        expect(detail.spans.some((candidate) => candidate.parent_span_id === call.span_id)).toBe(
          false,
        );
        expect(typeof call.peer).toBe('string');
      }
    }
  });
});

describe('GET /services, instances and stats', () => {
  it('lists services with usage counts', async () => {
    const body = await ok<ServiceListResponse>(
      `/services?${qs({ from: nowMs - 3_600_000, to: nowMs })}`,
    );
    expect(body.items.length).toBeGreaterThanOrEqual(8);
    for (const item of body.items) {
      expect(typeof item.name).toBe('string');
      expect(typeof item.log_count).toBe('number');
      expect(typeof item.error_count).toBe('number');
      expect(typeof item.last_seen_us).toBe('number');
      expect(item.instance_count).toBeGreaterThan(0);
    }
    expect((await failure(`/services?${qs({ from: nowMs - 32 * 86_400_000, to: nowMs })}`)).code).toBe(
      'TIME_RANGE_TOO_LARGE',
    );
  });

  it('lists instances with version/lang/sdk', async () => {
    const body = await ok<InstanceListResponse>('/services/order-svc/instances');
    expect(body.service).toBe('order-svc');
    expect(body.items.length).toBeGreaterThan(0);
    for (const instance of body.items) {
      expect(typeof instance.name).toBe('string');
      expect(typeof instance.version).toBe('string');
      expect(['java', 'go', 'python']).toContain(instance.lang);
      expect(instance.sdk).toContain('golog');
      expect(typeof instance.last_seen_us).toBe('number');
    }
    expect((await call('/services/nope-svc/instances')).status).toBe(404);
  });

  it('returns hourly stats series', async () => {
    const body = await ok<StatsOverviewResponse>(
      `/stats/overview?${qs({ from: nowMs - 3 * 3_600_000, to: nowMs, step: '1h' })}`,
    );
    expect(body.step).toBe('1h');
    expect(body.series.length).toBeGreaterThan(0);
    for (const point of body.series) {
      expect(typeof point.ts_us).toBe('number');
      expect(typeof point.log_count).toBe('number');
      expect(typeof point.bytes).toBe('number');
      expect(typeof point.warn_count).toBe('number');
      expect(typeof point.error_count).toBe('number');
    }
    expect(
      (await failure(`/stats/overview?${qs({ from: nowMs - 3_600_000, to: nowMs, step: '5m' })}`))
        .code,
    ).toBe('INVALID_PARAM');
  });
});

describe('admin API', () => {
  it('creates, updates and disables apps with unique names', async () => {
    const list = await ok<AppListResponse>('/apps');
    expect(list.items.length).toBeGreaterThanOrEqual(3);
    list.items.forEach((app) => {
      expect(typeof app.id).toBe('string');
      expect(['ACTIVE', 'DISABLED']).toContain(app.status);
      expect(Array.isArray(app.keys)).toBe(true);
      for (const key of app.keys) {
        // (B) optional epoch-microseconds last-used timestamp; absent = never used.
        if (key.last_used_us !== undefined && key.last_used_us !== null) {
          expect(typeof key.last_used_us).toBe('number');
          expect(key.last_used_us).toBeGreaterThan(1_000_000_000_000_000);
        }
      }
    });

    const created = await call<App>('/apps', {
      method: 'POST',
      body: JSON.stringify({ name: 'contract-app', quota: { daily_bytes: 1024, rate_bps: null } }),
    });
    expect(created.status).toBe(201);
    expect(created.body.name).toBe('contract-app');
    expect(created.body.quota.daily_bytes).toBe(1024);

    const duplicate = await failure('/apps', {
      method: 'POST',
      body: JSON.stringify({ name: 'contract-app' }),
    });
    expect(duplicate.code).toBe('INVALID_PARAM');

    const badQuota = await failure('/apps', {
      method: 'POST',
      body: JSON.stringify({ name: 'bad-quota', quota: { daily_bytes: 0 } }),
    });
    expect(badQuota.code).toBe('INVALID_PARAM');

    const patched = await ok<App>(`/apps/${created.body.id}`, {
      method: 'PATCH',
      body: JSON.stringify({ status: 'DISABLED' }),
    });
    expect(patched.status).toBe('DISABLED');
  });

  it('issues keys once and revokes them', async () => {
    const apps = await ok<AppListResponse>('/apps');
    const app = apps.items.find((item) => item.name === 'contract-app');
    expect(app).toBeTruthy();

    const issued = await call<CreateKeyResponse>(`/apps/${app!.id}/keys`, {
      method: 'POST',
      body: '{}',
    });
    expect(issued.status).toBe(201);
    expect(issued.body.plaintext).toMatch(/^gl_prod_[0-9a-f]+$/);
    expect(issued.body.key.status).toBe('ACTIVE');
    const keyId = issued.body.key.id;

    const after = await ok<App>(`/apps/${app!.id}`);
    expect(after.keys.some((key) => key.id === keyId && key.status === 'ACTIVE')).toBe(true);
    expect(after.keys.some((key) => 'plaintext' in key)).toBe(false);

    const revoked = await call(`/apps/${app!.id}/keys/${keyId}`, { method: 'DELETE' });
    expect(revoked.status).toBe(204);
    const revokedAgain = await failure(`/apps/${app!.id}/keys/${keyId}`, { method: 'DELETE' });
    expect(revokedAgain.code).toBe('INVALID_PARAM');
  });

  it('validates sampling rules against the domain invariants', async () => {
    const apps = await ok<AppListResponse>('/apps');
    const app = apps.items.find((item) => item.name === 'contract-app')!;

    const rules = await ok<SamplingRulesResponse>(`/apps/${app.id}/sampling-rules`);
    expect(Array.isArray(rules.rules)).toBe(true);

    const invalid = await call<{ error: { code: string; details: { violations: unknown[] } } }>(
      `/apps/${app.id}/sampling-rules`,
      {
        method: 'PUT',
        body: JSON.stringify({
          rules: [
            { priority: 10, level_range: { min: 'WARN', max: 'FATAL' }, action: 'DROP' },
            { priority: 10, level_range: { min: 'DEBUG', max: 'INFO' }, action: 'SAMPLE' },
          ],
        }),
      },
    );
    expect(invalid.status).toBe(400);
    expect(invalid.body.error.code).toBe('INVALID_PARAM');
    expect(invalid.body.error.details.violations.length).toBeGreaterThan(0);

    const saved = await ok<SamplingRulesResponse>(`/apps/${app.id}/sampling-rules`, {
      method: 'PUT',
      body: JSON.stringify({
        rules: [
          { priority: 10, service: 'search-svc', level_range: { min: 'DEBUG', max: 'WARN' }, action: 'SAMPLE', ratio_ppm: 1000 },
          { priority: 20, level_range: { min: 'WARN', max: 'FATAL' }, action: 'KEEP' },
        ],
      }),
    });
    expect(saved.rules).toHaveLength(2);
    expect(saved.rules[0]?.ratio_ppm).toBe(1000);
  });

  it('validates retention policies', async () => {
    const before = await ok<RetentionPoliciesResponse>('/retention-policies');
    expect(before.items.length).toBeGreaterThan(0);
    const invalid = await failure('/retention-policies', {
      method: 'PUT',
      body: JSON.stringify({
        items: [{ scope: {}, hot_days: 90, cold_days: 30, hot_min_level: 'WARN' }],
      }),
    });
    expect(invalid.code).toBe('INVALID_PARAM');

    const saved = await ok<RetentionPoliciesResponse>('/retention-policies', {
      method: 'PUT',
      body: JSON.stringify({
        items: [
          { scope: {}, hot_days: 15, cold_days: 180, hot_min_level: 'WARN' },
          { scope: { service: 'report-svc' }, hot_days: 3, cold_days: 30, hot_min_level: 'DEBUG' },
        ],
      }),
    });
    expect(saved.items).toHaveLength(2);
    expect(saved.items[1]?.scope.service).toBe('report-svc');
  });
});

describe('ops endpoints', () => {
  it('lists chunk manifests for a window', async () => {
    const body = await ok<ChunkListResponse>(
      `/ops/chunks?${qs({ service: 'order-svc', from: nowMs - 3_600_000, to: nowMs })}`,
    );
    expect(body.items.length).toBeGreaterThan(0);
    for (const chunk of body.items) {
      expect(chunk.s3_key).toContain('logs/order-svc/');
      expect(chunk.s3_key.endsWith('.glseg')).toBe(true);
      expect(['COMMITTED', 'COMPACTED']).toContain(chunk.state);
      expect(chunk.rows).toBeGreaterThan(0);
    }
    expect((await failure('/ops/chunks')).code).toBe('TIME_RANGE_REQUIRED');
  });

  it('returns an idempotent DDL plan', async () => {
    const body = await ok<DdlPlanResponse>('/ops/ddl-plan?days=2');
    expect(body.days).toBe(2);
    expect(body.statements.some((statement) => statement.action === 'CREATE')).toBe(true);
    expect(body.statements.some((statement) => statement.action === 'DROP')).toBe(true);
    for (const statement of body.statements) {
      expect(statement.sql.length).toBeGreaterThan(0);
      expect(statement.table).toMatch(/^(log_hot|span_hot)_\d{8}$/);
    }
  });
});

describe('mock alignment with the Go API contract', () => {
  const window15m = () => ({ from: nowMs - 900_000, to: nowMs });

  it('rejects comma-separated service values instead of splitting them', async () => {
    const targets = [
      `/logs?${qs({ ...window15m(), service: 'order-svc,pay-svc' })}`,
      `/traces?${qs({ from: nowMs - 3_600_000, to: nowMs, service: 'order-svc,pay-svc' })}`,
      `/ops/chunks?${qs({ from: nowMs - 3_600_000, to: nowMs, service: 'order-svc,pay-svc' })}`,
      `/stats/overview?${qs({ from: nowMs - 3_600_000, to: nowMs, service: 'order-svc,pay-svc' })}`,
      `/logs/123?service=order-svc,pay-svc`,
      `/logs/123/context?service=order-svc,pay-svc`,
      `/logs/stream?service=order-svc,pay-svc`,
    ];
    for (const target of targets) {
      const result = await failure(target);
      expect(result.status, target).toBe(400);
      expect(result.code, target).toBe('INVALID_PARAM');
      expect(result.details?.param, target).toBe('service');
    }

    // involved_service is the documented exception: comma-separated is valid.
    const involved = await ok<TraceListResponse>(
      `/traces?${qs({
        from: nowMs - 86_400_000,
        to: nowMs,
        involved_service: 'gateway,order-svc',
        limit: 1,
      })}`,
    );
    expect(Array.isArray(involved.items)).toBe(true);
  });

  it('rejects ambiguous or non-RFC3339 time parameters', async () => {
    const cases = [
      { from: 1735689600, to: nowMs },
      { from: -1735689600000, to: nowMs },
      { from: nowMs, to: nowMs },
      { from: '2025-01-01T10:00:00', to: nowMs },
      { from: '2025-01-01', to: nowMs },
    ];
    for (const item of cases) {
      const result = await failure(`/logs?${qs(item)}`);
      expect(result.status, JSON.stringify(item)).toBe(400);
      expect(result.code, JSON.stringify(item)).toBe('TIME_RANGE_INVALID');
    }
  });

  it('limits /ops/chunks to a 24h window', async () => {
    const tooLarge = await failure(
      `/ops/chunks?${qs({ from: nowMs - 25 * 3_600_000, to: nowMs })}`,
    );
    expect(tooLarge.status).toBe(400);
    expect(tooLarge.code).toBe('TIME_RANGE_TOO_LARGE');
    expect(tooLarge.details?.max_window_seconds).toBe(86_400);

    const allowed = await ok<ChunkListResponse>(
      `/ops/chunks?${qs({ from: nowMs - 24 * 3_600_000, to: nowMs, service: 'order-svc' })}`,
    );
    expect(Array.isArray(allowed.items)).toBe(true);
  });

  it('POST /apps assigns incrementing positive integer ids and initializes appServices', async () => {
    const before = await ok<AppListResponse>('/apps');
    const maxBefore = Math.max(...before.items.map((app) => Number(app.id)));
    const first = await call<App>('/apps', {
      method: 'POST',
      body: JSON.stringify({ name: 'auto-id-one' }),
    });
    expect(first.status).toBe(201);
    expect(first.body.id).toMatch(/^[1-9]\d*$/);
    expect(Number(first.body.id)).toBeGreaterThan(maxBefore);
    expect(mock.data.appServices.get(first.body.id)).toEqual([]);

    const second = await call<App>('/apps', {
      method: 'POST',
      body: JSON.stringify({ name: 'auto-id-two' }),
    });
    expect(second.status).toBe(201);
    expect(Number(second.body.id)).toBe(Number(first.body.id) + 1);
    expect(mock.data.appServices.get(second.body.id)).toEqual([]);

    const emptyLogs = await ok<LogSearchResponse>(
      `/logs?${qs({ ...window15m(), app_id: first.body.id })}`,
    );
    expect(emptyLogs.items).toEqual([]);
  });
});
