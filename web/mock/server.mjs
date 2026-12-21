// Dependency-free mock implementation of the goLogs query/admin API v1.
// It implements every endpoint of docs/api.md, including the window policy,
// cursor pagination, keyword semantics, scan-budget simulation and SSE.
//
// Usage (tests):
//   import { createMockServer } from './server.mjs';
//   const mock = createMockServer({ nowUs: Date.now() * 1000 });
//   const { port } = await mock.listen();
//
// Usage (CLI): `node mock/serve.mjs --port 8081` (see serve.mjs).

import http from 'node:http';
import { createHash, randomBytes } from 'node:crypto';
import { createDataset, levelRank as dataLevelRank, SERVICES } from './data.mjs';
import {
  ApiError,
  HOT_DAYS,
  HOT_MIN_LEVEL,
  RECENT_GAP_US,
  RETENTION_DAYS,
  assertScanBudget,
  badRequest,
  compileQuery,
  decodeCursor,
  encodeCursor,
  enforceWindow,
  intParam,
  isHotLevel,
  logWindowPolicy,
  matchesQuery,
  normalizeLevel,
  parseMultiServices,
  parseServices,
  parseTimeRange,
  shouldTruncateScan,
} from './query.mjs';

const MAX_WINDOW_SECONDS_LIST = 7 * 86400;
const MAX_WINDOW_SECONDS_STATS = 31 * 86400;
const MAX_WINDOW_SECONDS_OPS = 24 * 3600;
const MAX_WINDOW_SECONDS_TRACE = 24 * 3600;

const LIVE_MSGS = {
  DEBUG: [
    'cache lookup key=sku:{n} hit=false',
    'sql execute SELECT * FROM orders WHERE id=? took {ms}ms',
    'span started name=db.query',
  ],
  INFO: [
    'order created order_id={n} channel=app',
    'request completed path=/api/v1/orders status=200 duration={ms}ms',
    'payment succeeded trade_no={n}',
    'notification sent template=order_paid to=u-{n}',
  ],
  WARN: [
    'slow query detected duration={ms}ms threshold=200ms',
    'retry attempt 2/3 downstream=pay-svc reason=timeout',
    'connection pool exhausted, waiting for connection',
  ],
  ERROR: [
    'create order failed: query timed out',
    'upstream 502 bad gateway',
    'payment callback signature mismatch',
  ],
  FATAL: ['database unreachable, shutting down'],
};

const json = (res, status, body) => {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(payload),
  });
  res.end(payload);
};

const text = (res, status, body, contentType = 'text/plain; charset=utf-8') => {
  res.writeHead(status, { 'content-type': contentType, 'content-length': Buffer.byteLength(body) });
  res.end(body);
};

function sendError(res, err) {
  if (err instanceof ApiError) {
    json(res, err.status, {
      error: {
        code: err.code,
        message: err.message,
        ...(err.details !== undefined ? { details: err.details } : {}),
      },
    });
    return;
  }
  // Never leak internals, but log for debugging.
  console.error('[mock] unhandled error:', err);
  json(res, 500, {
    error: { code: 'BACKEND_UNAVAILABLE', message: 'mock server internal error' },
  });
}

function authenticate(req, url) {
  const auth = req.headers.authorization || '';
  const match = /^Bearer\s+(.+)$/i.exec(auth);
  let token = match?.[1]?.trim();
  // EventSource cannot set headers, so the SSE endpoint also accepts ?token=.
  if (!token && url.pathname.endsWith('/logs/stream')) {
    token = (url.searchParams.get('token') || '').trim();
  }
  if (!token) {
    throw new ApiError(401, 'UNAUTHORIZED', 'console token is missing', {
      hint: 'send Authorization: Bearer <console_token>',
    });
  }
  if (token === 'invalid' || token.length < 4) {
    throw new ApiError(401, 'UNAUTHORIZED', 'console token is invalid');
  }
}

async function readJson(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 1_000_000) throw badRequest('INVALID_PARAM', 'request body too large');
    chunks.push(chunk);
  }
  if (size === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw badRequest('INVALID_PARAM', 'request body must be valid JSON');
  }
}

function logStats({ path, from_us, to_us, services, truncated }) {
  const hours = Math.max(0.001, (to_us - from_us) / 3600e6);
  const svcCount = services.length || 8;
  const hotOnly = path === 'hot';
  const scanned_segments = Math.max(
    1,
    Math.round(hours * svcCount * (hotOnly ? 1 : 2) * (truncated ? 0.45 : 1)),
  );
  const pruned_segments = Math.round(hours * 8 * (hotOnly ? 4 : 11));
  const scanned_bytes = Math.max(
    32_000,
    Math.round(hours * svcCount * (hotOnly ? 2_100_000 : 46_000_000) * (truncated ? 0.45 : 1)),
  );
  const elapsed_ms = Math.min(4200, Math.max(3, Math.round(4 + hours * svcCount * (hotOnly ? 1.2 : 3.1))));
  return {
    path,
    scanned_segments,
    scanned_bytes,
    pruned_segments,
    elapsed_ms,
    scan_truncated: truncated,
  };
}

function addWarning(warnings, warning) {
  if (!warnings.includes(warning)) warnings.push(warning);
}

// ---- logs ----------------------------------------------------------------

/**
 * `app_id` filter (docs/api.md §3.1 "应用过滤"): expand to the app's services,
 * intersect with an explicit `service` list; an empty match yields a sentinel
 * service name so the result is empty instead of unrestricted.
 */
const NO_SERVICE = '\u0000none';
function applyAppFilter(data, sp, services, max) {
  const raw = (sp.get('app_id') || '').trim();
  if (!raw) return services;
  if (!/^[1-9]\d*$/.test(raw)) {
    throw badRequest('INVALID_PARAM', 'app_id must be a positive integer', { value: raw });
  }
  const names = data.appServices.get(raw) ?? [];
  if (names.length === 0) return [NO_SERVICE];
  if (services.length === 0) {
    if (names.length > max) {
      throw badRequest(
        'INVALID_PARAM',
        'the application has more services than one query may name; narrow it with service',
        { param: 'app_id', services: names.length, max },
      );
    }
    return [...names];
  }
  const owned = new Set(names);
  const kept = services.filter((s) => owned.has(s));
  return kept.length > 0 ? kept : [NO_SERVICE];
}

function parsePointService(sp) {
  const service = (sp.get('service') || '').trim();
  if (service.includes(',')) {
    throw badRequest(
      'INVALID_PARAM',
      'service is a single exact match here; repeat it only on list endpoints',
      { param: 'service' },
    );
  }
  return service;
}

function parseLogFilters(data, url) {
  const sp = url.searchParams;
  let services = parseServices(sp, 10);
  services = applyAppFilter(data, sp, services, 10);
  const levelRaw = sp.get('level_min');
  const level_min = levelRaw ? normalizeLevel(levelRaw) : 'DEBUG';
  if (!level_min) {
    throw badRequest('INVALID_PARAM', `level_min must be one of DEBUG|INFO|WARN|ERROR|FATAL`, {
      level_min: levelRaw,
    });
  }
  const order = (sp.get('order') || 'desc').toLowerCase();
  if (order !== 'desc' && order !== 'asc') {
    throw badRequest('INVALID_PARAM', 'order must be desc or asc');
  }
  const limit = intParam(sp, 'limit', { def: 100, min: 1, max: 1000 });
  const instance = sp.get('instance') || '';
  const qRaw = sp.get('q') || '';
  const compiled = compileQuery(qRaw);
  let trace_id = (sp.get('trace_id') || '').toLowerCase();
  if (trace_id && !/^[0-9a-f]{32}$/.test(trace_id)) {
    throw badRequest('INVALID_PARAM', 'trace_id must be 32 lower-case hex chars');
  }
  let span_id = (sp.get('span_id') || '').toLowerCase();
  if (span_id) {
    if (!trace_id) throw badRequest('INVALID_PARAM', 'span_id requires trace_id');
    if (!/^[0-9a-f]{16}$/.test(span_id)) {
      throw badRequest('INVALID_PARAM', 'span_id must be 16 lower-case hex chars');
    }
  }
  const cursor = sp.get('cursor') || '';
  return {
    services,
    instance,
    level_min,
    q: qRaw,
    compiled,
    trace_id,
    span_id,
    order,
    limit,
    cursor,
    filtersKey: {
      kind: 'logs',
      services,
      instance,
      level_min,
      q: qRaw,
      trace_id,
      span_id,
      order,
      limit,
    },
  };
}

function lessThanCursor(rec, key, order) {
  if (!key) return true;
  const [ts, id] = [Number(key[0]), String(key[1])];
  if (order === 'asc') {
    return rec.ts_us > ts || (rec.ts_us === ts && rec.id > id);
  }
  return rec.ts_us < ts || (rec.ts_us === ts && rec.id < id);
}

function searchLogs(data, url) {
  const sp = url.searchParams;
  const params = parseLogFilters(data, url);
  let { from_us, to_us } = parseTimeRange(sp);
  const policy = logWindowPolicy(params);

  let cursorKey = null;
  let clamped = false;
  const warnings = [];
  if (params.cursor) {
    const decoded = decodeCursor(params.cursor, params.filtersKey);
    from_us = decoded.window[0];
    to_us = decoded.window[1];
    cursorKey = decoded.key;
    if (policy.path === 'cold' || policy.path === 'mixed') {
      if (to_us > data.nowUs - RECENT_GAP_US) warnings.push('recent_gap');
    }
  } else {
    const enforced = enforceWindow({
      from_us,
      to_us,
      path: policy.path,
      maxSeconds: policy.maxSeconds,
      nowUs: data.nowUs,
    });
    from_us = enforced.from_us;
    clamped = enforced.clamped;
    warnings.push(...enforced.warnings);
  }

  assertScanBudget({
    path: policy.path,
    services: params.services,
    from_us,
    to_us,
    compiled: params.compiled,
    trace_id: params.trace_id,
  });

  const truncated = shouldTruncateScan({
    path: policy.path,
    services: params.services,
    from_us,
    to_us,
  });
  if (truncated) addWarning(warnings, 'scan_truncated');
  // Simulated early stop: only the newest 4h of the window were scanned.
  const searchedFrom = truncated ? Math.max(from_us, to_us - 4 * 3600e6) : from_us;
  const minRank = dataLevelRank(params.level_min);
  const svcSet = params.services.length ? new Set(params.services) : null;

  let matched = data.logs.filter((rec) => {
    if (rec.ts_us < searchedFrom || rec.ts_us >= to_us) return false;
    if (dataLevelRank(rec.level) < minRank) return false;
    if (svcSet && !svcSet.has(rec.service)) return false;
    if (params.instance && rec.instance !== params.instance) return false;
    if (params.trace_id && rec.trace_id !== params.trace_id) return false;
    if (params.span_id && rec.span_id !== params.span_id) return false;
    return matchesQuery(params.compiled, rec);
  });
  if (params.order === 'asc') {
    matched = matched.slice().sort((a, b) => a.ts_us - b.ts_us || (a.id < b.id ? -1 : 1));
  }
  if (cursorKey) {
    matched = matched.filter((rec) => lessThanCursor(rec, cursorKey, params.order));
  }
  const page = matched.slice(0, params.limit);
  const hasMore = matched.length > params.limit;
  const last = page[page.length - 1];
  const next_cursor =
    hasMore && last
      ? encodeCursor({
          key: [last.ts_us, last.id],
          window: [from_us, to_us],
          filters: params.filtersKey,
        })
      : null;

  // Additive field (api.md §3.1): present exactly when the warning is set.
  // Below-min-level records in this range may be missing until the segment is
  // sealed.
  const recent_gap = warnings.includes('recent_gap')
    ? {
        from_us: Math.max(from_us, data.nowUs - RECENT_GAP_US),
        to_us,
        min_level: HOT_MIN_LEVEL,
      }
    : undefined;

  return {
    items: page,
    next_cursor,
    window: { from_us, to_us, clamped },
    stats: logStats({
      path: policy.path,
      from_us,
      to_us,
      services: params.services,
      truncated,
    }),
    warnings,
    ...(recent_gap ? { recent_gap } : {}),
  };
}

function findLog(data, id) {
  const rec = data.logsById.get(String(id));
  if (!rec || rec.ts_us < data.nowUs - RETENTION_DAYS * 86400e6) {
    throw new ApiError(404, 'NOT_FOUND', `log ${id} not found`);
  }
  return rec;
}

/**
 * Point lookup. Hot (WARN+) records are found by id alone; cold records need
 * the `service` + `ts_us` hints (api.md §3.3).
 */
function getLog(data, id, sp) {
  const service = parsePointService(sp);
  const rec = findLog(data, id);
  if (!isHotLevel(rec.level)) {
    const ts_us = sp.get('ts_us');
    if (!service || !ts_us) {
      throw badRequest('INVALID_PARAM', 'cold logs require the service and ts_us hint parameters', {
        required: ['service', 'ts_us'],
      });
    }
    const parsed = Number(ts_us);
    if (!Number.isFinite(parsed) || Math.abs(rec.ts_us - parsed) > 3600e6) {
      throw new ApiError(404, 'NOT_FOUND', `log ${id} not found in ${service} around ${ts_us}`);
    }
    if (rec.service !== service) {
      throw new ApiError(404, 'NOT_FOUND', `log ${id} not found in ${service}`);
    }
  }
  return rec;
}

function getLogContext(data, id, sp) {
  const rec = getLog(data, id, sp);
  const before = intParam(sp, 'before', { def: 20, min: 0, max: 200 });
  const after = intParam(sp, 'after', { def: 20, min: 0, max: 200 });
  const scope = sp.get('scope') || 'instance';
  if (!['instance', 'service', 'trace'].includes(scope)) {
    throw badRequest('INVALID_PARAM', 'scope must be instance|service|trace');
  }
  if (scope === 'trace' && !rec.trace_id) {
    throw badRequest('INVALID_PARAM', 'scope=trace requires a log with a trace_id');
  }
  const from_us = rec.ts_us - 5 * 60e6;
  const to_us = rec.ts_us + 5 * 60e6;
  const candidates = data.logs.filter((r) => {
    if (r.id === rec.id || r.ts_us < from_us || r.ts_us > to_us) return false;
    if (r.service !== rec.service) return false;
    if (scope === 'instance' && r.instance !== rec.instance) return false;
    if (scope === 'trace' && r.trace_id !== rec.trace_id) return false;
    return true;
  });
  // Candidates arrive newest-first; return the drawer content chronologically.
  const older = candidates.filter((r) => r.ts_us <= rec.ts_us).slice(0, before).reverse();
  const newer = candidates.filter((r) => r.ts_us > rec.ts_us).slice(0, after).reverse();
  const items = [...older, rec, ...newer];
  return {
    anchor_id: rec.id,
    scope,
    window: { from_us, to_us },
    items,
  };
}

// ---- live tail (SSE) -----------------------------------------------------

function sse(res, event, data) {
  res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

function liveLog(data, service, minLevel, compiled, counter) {
  const instances = data.instancesByService.get(service);
  const levels = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'].filter(
    (l) => dataLevelRank(l) >= dataLevelRank(minLevel),
  );
  const level = levels[counter % levels.length];
  const templates = LIVE_MSGS[level] ?? LIVE_MSGS.INFO;
  const msg = templates[counter % templates.length]
    .replaceAll('{n}', String(10000 + ((counter * 37) % 89999)))
    .replaceAll('{ms}', String(3 + ((counter * 13) % 700)));
  if (!matchesQuery(compiled, { msg, level })) return null;
  const inst = instances[counter % instances.length];
  return {
    id: `live-${Date.now()}-${counter}`,
    ts_us: Math.floor(Date.now() * 1000),
    level,
    service,
    instance: inst.name,
    trace_id: counter % 3 === 0 ? randomBytes(16).toString('hex') : '',
    span_id: counter % 3 === 0 ? randomBytes(8).toString('hex') : '',
    logger: inst.lang === 'go' ? `${service.replace('-svc', '')}/handler` : `com.acme.${service.replace('-svc', '')}`,
    caller: inst.lang === 'java' ? 'Handler.java:88' : inst.lang === 'go' ? 'handler.go:57' : 'handler.py:42',
    msg,
    fields: { latency_ms: 3 + (counter % 700), env: 'prod' },
    error: level === 'ERROR' ? { type: 'context deadline exceeded', message: 'downstream timeout', stack: '' } : null,
    flags: {},
  };
}

function handleStream(req, res, url, data) {
  // Live tail allows at most 15 services (docs/api.md §3.5).
  let services = parseServices(url.searchParams, 15);
  services = applyAppFilter(data, url.searchParams, services, 15);
  if (services.length === 1 && services[0] === NO_SERVICE) {
    throw badRequest('INVALID_PARAM', 'the application has no matching service to tail');
  }
  if (services.length === 0) {
    throw badRequest('INVALID_PARAM', 'at least one service (or app_id) is required for live tail');
  }
  const levelRaw = url.searchParams.get('level_min');
  const level_min = levelRaw ? normalizeLevel(levelRaw) : 'INFO';
  if (!level_min) throw badRequest('INVALID_PARAM', 'invalid level_min');
  const qRaw = url.searchParams.get('q') || '';
  if (qRaw.toLowerCase().includes('contains:')) {
    throw badRequest('INVALID_PARAM', 'contains: is not supported in live tail');
  }
  const compiled = compileQuery(qRaw);

  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache, no-transform',
    connection: 'keep-alive',
    'x-accel-buffering': 'no',
  });
  res.write('retry: 3000\n\n');

  let counter = 0;
  let closed = false;
  const push = () => {
    if (closed) return;
    const service = services[counter % services.length];
    const log = liveLog(data, service, level_min, compiled, counter);
    counter++;
    if (log) sse(res, 'log', log);
    if (counter === 25) sse(res, 'lagged', { dropped: 3 });
  };
  // Send one event immediately so operators (and tests) see data right away.
  push();
  const logTimer = setInterval(push, 350);
  const heartbeatTimer = setInterval(() => {
    if (!closed) sse(res, 'heartbeat', { now_us: Math.floor(Date.now() * 1000) });
  }, 15_000);
  const cleanup = () => {
    closed = true;
    clearInterval(logTimer);
    clearInterval(heartbeatTimer);
  };
  req.on('close', cleanup);
  req.on('error', cleanup);
  res.on('close', cleanup);
}

// ---- traces --------------------------------------------------------------

function assembleTrace(trace) {
  const spans = trace.spans.map((s) => ({ ...s }));
  const byId = new Map(spans.map((s) => [s.span_id, s]));
  const traceStart = Math.min(...spans.map((s) => s.start_us));
  const traceEnd = Math.max(...spans.map((s) => s.start_us + s.duration_us));
  const orphanIds = new Set(
    spans.filter((s) => s.parent_span_id && !byId.has(s.parent_span_id)).map((s) => s.span_id),
  );
  const childrenOf = new Map();
  for (const span of spans) {
    const parent = span.parent_span_id && byId.has(span.parent_span_id) ? span.parent_span_id : '';
    if (!childrenOf.has(parent)) childrenOf.set(parent, []);
    childrenOf.get(parent).push(span);
  }
  for (const list of childrenOf.values()) list.sort((a, b) => a.start_us - b.start_us);

  const rows = [];
  const visit = (span, depth) => {
    const kids = childrenOf.get(span.span_id) ?? [];
    const intervals = kids
      .map((k) => [
        Math.max(k.start_us, span.start_us),
        Math.min(k.start_us + k.duration_us, span.start_us + span.duration_us),
      ])
      .filter(([a, b]) => b > a)
      .sort((a, b) => a[0] - b[0]);
    let covered = 0;
    let cur = null;
    for (const [a, b] of intervals) {
      if (!cur) cur = [a, b];
      else if (a <= cur[1]) cur[1] = Math.max(cur[1], b);
      else {
        covered += cur[1] - cur[0];
        cur = [a, b];
      }
    }
    if (cur) covered += cur[1] - cur[0];
    rows.push({
      span_id: span.span_id,
      parent_span_id: span.parent_span_id,
      service: span.service,
      instance: span.instance,
      name: span.name,
      kind: span.kind,
      start_us: span.start_us,
      duration_us: span.duration_us,
      self_us: Math.max(0, span.duration_us - covered),
      offset_us: span.start_us - traceStart,
      depth,
      status: span.status,
      status_message: span.status_message,
      attrs: span.attrs,
    });
    for (const kid of kids) visit(kid, depth + 1);
  };
  const roots = childrenOf.get('') ?? [];
  for (const root of roots) visit(root, 0);

  // The trace status is the ROOT span status (docs/api.md): a trace may be OK
  // while a downstream span is ERROR, which the list flags separately.
  const rootSpan = byId.get(trace.root.span_id) ?? roots[0] ?? spans[0];
  const status = rootSpan ? rootSpan.status : 'UNSET';
  const services = [...new Set(spans.map((s) => s.service))].sort();
  const errorCount = spans.filter((s) => s.status === 'ERROR').length;

  // Per-service aggregate, ordered by the first span start (preorder is
  // start-ascending, but sort defensively). busy_us = sum of self time.
  const statByService = new Map();
  for (const row of rows) {
    const stat = statByService.get(row.service) ?? {
      service: row.service,
      span_count: 0,
      error_count: 0,
      busy_us: 0,
      first_start_us: row.start_us,
    };
    stat.span_count += 1;
    if (row.status === 'ERROR') stat.error_count += 1;
    stat.busy_us += row.self_us;
    stat.first_start_us = Math.min(stat.first_start_us, row.start_us);
    statByService.set(row.service, stat);
  }
  const service_stats = [...statByService.values()]
    .sort((a, b) => a.first_start_us - b.first_start_us || a.service.localeCompare(b.service))
    .map((stat) => ({
      service: stat.service,
      span_count: stat.span_count,
      error_count: stat.error_count,
      busy_us: stat.busy_us,
    }));

  // Cross-service parent -> child aggregates.
  const childSpanIds = new Set(spans.filter((s) => s.parent_span_id).map((s) => s.parent_span_id));
  const edgeByPair = new Map();
  for (const row of rows) {
    if (!row.parent_span_id) continue;
    const parent = byId.get(row.parent_span_id);
    if (!parent || parent.service === row.service) continue;
    const key = `${parent.service}\u0000${row.service}`;
    const edge = edgeByPair.get(key) ?? {
      from: parent.service,
      to: row.service,
      calls: 0,
      errors: 0,
      total_us: 0,
    };
    edge.calls += 1;
    if (row.status === 'ERROR') edge.errors += 1;
    edge.total_us += row.duration_us;
    edgeByPair.set(key, edge);
  }
  const edges = [...edgeByPair.values()].sort(
    (a, b) => a.from.localeCompare(b.from) || a.to.localeCompare(b.to),
  );

  // Remote-call CLIENT spans without any child span in the trace.
  const unreported_calls = rows
    .filter(
      (row) =>
        row.kind === 'CLIENT' &&
        Boolean(row.attrs?.['http.method'] || row.attrs?.['rpc.system']) &&
        !childSpanIds.has(row.span_id),
    )
    .map((row) => ({
      span_id: row.span_id,
      service: row.service,
      name: row.name,
      peer: String(row.attrs?.['peer.service'] ?? row.attrs?.['net.peer.name'] ?? ''),
    }));

  return {
    trace_id: trace.trace_id,
    start_us: traceStart,
    duration_us: traceEnd - traceStart,
    span_count: spans.length,
    services,
    status,
    error_count: errorCount,
    service_stats,
    edges,
    unreported_calls,
    incomplete: orphanIds.size > 0,
    orphan_count: orphanIds.size,
    spans: rows,
    stats: {
      path: 'mixed',
      scanned_segments: Math.max(1, Math.round(traceEnd - traceStart > 0 ? 12 + spans.length : 12)),
      elapsed_ms: 40 + spans.length * 7,
    },
  };
}

function listTraces(data, url) {
  const sp = url.searchParams;
  const { from_us, to_us } = parseTimeRange(sp);
  const enforced = enforceWindow({
    from_us,
    to_us,
    path: 'trace-list',
    maxSeconds: MAX_WINDOW_SECONDS_LIST,
    nowUs: data.nowUs,
    withRecentGap: false,
  });
  const services = applyAppFilter(data, sp, parseServices(sp, 10), 10);
  // `involved_service` = traces with a span from ANY of these services; it is
  // ANDed with `service` (root service) when both are given.
  const involvedServices = parseMultiServices(sp, 'involved_service', 10);
  const name = sp.get('name') || '';
  const status = (sp.get('status') || '').toUpperCase();
  if (status && !['ERROR', 'OK', 'UNSET'].includes(status)) {
    throw badRequest('INVALID_PARAM', 'status must be ERROR|OK|UNSET');
  }
  const minDurationMs = intParam(sp, 'min_duration_ms', { def: 0, min: 0, max: 86_400_000 });
  const sort = sp.get('sort') || 'start_desc';
  if (!['start_desc', 'duration_desc'].includes(sort)) {
    throw badRequest('INVALID_PARAM', 'sort must be start_desc or duration_desc');
  }
  const limit = intParam(sp, 'limit', { def: 100, min: 1, max: 1000 });
  const cursor = sp.get('cursor') || '';
  const filtersKey = {
    kind: 'traces',
    services,
    involved_services: [...new Set(involvedServices)].sort(),
    name,
    status,
    min_duration_ms: minDurationMs,
    sort,
    limit,
  };

  let cursorKey = null;
  let win = { from_us: enforced.from_us, to_us: enforced.to_us };
  if (cursor) {
    const decoded = decodeCursor(cursor, filtersKey);
    cursorKey = decoded.key;
    win = { from_us: decoded.window[0], to_us: decoded.window[1] };
  }
  const svcSet = services.length ? new Set(services) : null;
  const involvedSet = involvedServices.length ? new Set(involvedServices) : null;
  let items = data.traces
    .map((trace) => {
      const root = trace.spans.find((s) => s.span_id === trace.root.span_id) ?? trace.spans[0];
      const traceServices = [...new Set(trace.spans.map((s) => s.service))].sort().slice(0, 20);
      const errorCount = trace.spans.filter((s) => s.status === 'ERROR').length;
      return {
        trace_id: trace.trace_id,
        root_service: root.service,
        root_name: root.name,
        start_us: root.start_us,
        duration_us: root.duration_us,
        status: root.status,
        span_count: trace.spans.length,
        services: traceServices,
        error_count: errorCount,
      };
    })
    .filter((t) => {
      if (t.start_us < win.from_us || t.start_us >= win.to_us) return false;
      if (svcSet && !svcSet.has(t.root_service)) return false;
      if (involvedSet && !t.services.some((service) => involvedSet.has(service))) return false;
      if (name && !t.root_name.startsWith(name)) return false;
      if (status && t.status !== status) return false;
      if (t.duration_us < minDurationMs * 1000) return false;
      return true;
    });
  items.sort((a, b) => {
    if (sort === 'duration_desc') return b.duration_us - a.duration_us || (a.trace_id < b.trace_id ? 1 : -1);
    return b.start_us - a.start_us || (a.trace_id < b.trace_id ? 1 : -1);
  });
  if (cursorKey) {
    const [v, id] = [Number(cursorKey[0]), String(cursorKey[1])];
    items = items.filter((t) => {
      const value = sort === 'duration_desc' ? t.duration_us : t.start_us;
      if (sort === 'duration_desc') return value < v || (value === v && t.trace_id < id);
      return value < v || (value === v && t.trace_id < id);
    });
  }
  const page = items.slice(0, limit);
  const last = page[page.length - 1];
  const next_cursor =
    items.length > limit && last
      ? encodeCursor({
          key: [sort === 'duration_desc' ? last.duration_us : last.start_us, last.trace_id],
          window: [win.from_us, win.to_us],
          filters: filtersKey,
        })
      : null;
  return {
    items: page,
    next_cursor,
    window: { from_us: win.from_us, to_us: win.to_us, clamped: enforced.clamped },
    stats: { path: 'hot', scanned_segments: 1, elapsed_ms: 7 + page.length },
    warnings: enforced.warnings,
  };
}

function getTrace(data, traceId, sp) {
  const { from_us, to_us } = parseTimeRange(sp);
  const enforced = enforceWindow({
    from_us,
    to_us,
    path: 'trace-detail',
    maxSeconds: MAX_WINDOW_SECONDS_TRACE,
    nowUs: data.nowUs,
    withRecentGap: false,
  });
  const trace = data.tracesById.get(String(traceId).toLowerCase());
  if (!trace) throw new ApiError(404, 'NOT_FOUND', `trace ${traceId} not found`);
  const assembled = assembleTrace(trace);
  if (
    assembled.start_us + assembled.duration_us < enforced.from_us ||
    assembled.start_us >= enforced.to_us
  ) {
    throw new ApiError(404, 'NOT_FOUND', `trace ${traceId} is outside the requested window`);
  }
  return assembled;
}

// ---- services & stats ----------------------------------------------------

function requireWindow(data, sp, maxSeconds, path) {
  const { from_us, to_us } = parseTimeRange(sp);
  return enforceWindow({ from_us, to_us, path, maxSeconds, nowUs: data.nowUs, withRecentGap: false });
}

function listServices(data, url) {
  const win = requireWindow(data, url.searchParams, MAX_WINDOW_SECONDS_STATS, 'stats');
  const appRaw = (url.searchParams.get('app_id') || '').trim();
  if (appRaw && !/^[1-9]\d*$/.test(appRaw)) {
    throw badRequest('INVALID_PARAM', 'app_id must be a positive integer', { value: appRaw });
  }
  const appOwned = appRaw ? new Set(data.appServices.get(appRaw) ?? []) : null;
  const items = data.services.filter((svc) => !appOwned || appOwned.has(svc.name)).map((svc) => {
    const series = (data.usageByService.get(svc.name) ?? []).filter(
      (u) => u.hour_start_us + 3600e6 > win.from_us && u.hour_start_us < win.to_us,
    );
    const log_count = series.reduce((sum, u) => sum + u.log_count, 0);
    const error_count = series.reduce((sum, u) => sum + u.error_count, 0);
    const warn_count = series.reduce((sum, u) => sum + u.warn_count, 0);
    const last = series[series.length - 1];
    const instances = data.instancesByService.get(svc.name) ?? [];
    return {
      name: svc.name,
      log_count,
      error_count,
      warn_count,
      last_seen_us: Math.min(data.nowUs, last ? last.hour_start_us + 3600e6 : svc.last_seen_us),
      instance_count: svc.instanceCount,
      active_instance_count: instances.filter(
        (inst) => inst.last_seen_us >= win.from_us && inst.last_seen_us <= win.to_us,
      ).length,
      langs: [svc.lang],
    };
  });
  items.sort((a, b) => b.log_count - a.log_count);
  return {
    items,
    window: { from_us: win.from_us, to_us: win.to_us, clamped: win.clamped },
    warnings: win.warnings,
  };
}

function listInstances(data, serviceName) {
  const instances = data.instancesByService.get(serviceName);
  if (!instances) throw new ApiError(404, 'NOT_FOUND', `service ${serviceName} not found`);
  return {
    service: serviceName,
    items: instances.map((inst) => ({
      name: inst.name,
      host: inst.host,
      version: inst.version,
      lang: inst.lang,
      sdk: inst.sdk,
      last_seen_us: inst.last_seen_us,
      log_count: inst.log_count || 1200 + (inst.name.length * 137) % 8000,
    })),
  };
}

function statsOverview(data, url) {
  const sp = url.searchParams;
  const step = sp.get('step') || '1h';
  if (step !== '1h') throw badRequest('INVALID_PARAM', 'only step=1h is supported');
  const win = requireWindow(data, sp, MAX_WINDOW_SECONDS_STATS, 'stats');
  const service = (sp.get('service') || '').trim();
  if (service.includes(',')) {
    throw badRequest('INVALID_PARAM', 'service must be a single service name here', {
      param: 'service',
    });
  }
  if (service && !data.serviceByName.has(service)) {
    throw new ApiError(404, 'NOT_FOUND', `service ${service} not found`);
  }
  const services = service ? [service] : SERVICES;
  const buckets = new Map();
  const startBucket = Math.floor(win.from_us / 3600e6) * 3600e6;
  for (let t = startBucket; t < win.to_us; t += 3600e6) {
    buckets.set(t, { ts_us: t, log_count: 0, bytes: 0, warn_count: 0, error_count: 0 });
  }
  for (const svc of services) {
    for (const row of data.usageByService.get(svc) ?? []) {
      const bucket = buckets.get(Math.floor(row.hour_start_us / 3600e6) * 3600e6);
      if (!bucket) continue;
      bucket.log_count += row.log_count;
      bucket.bytes += row.bytes;
      bucket.warn_count += row.warn_count;
      bucket.error_count += row.error_count;
    }
  }
  return {
    step,
    service: service || null,
    series: [...buckets.values()].sort((a, b) => a.ts_us - b.ts_us),
    window: { from_us: win.from_us, to_us: win.to_us, clamped: win.clamped },
    warnings: win.warnings,
  };
}

// ---- ops -----------------------------------------------------------------

function deterministicHex(input, len = 32) {
  return createHash('sha256').update(input).digest('hex').slice(0, len);
}

function listChunks(data, url) {
  const sp = url.searchParams;
  const win = requireWindow(data, sp, MAX_WINDOW_SECONDS_OPS, 'ops');
  const requested = parseServices(sp, 10);
  for (const service of requested) {
    if (!data.serviceByName.has(service)) {
      throw new ApiError(404, 'NOT_FOUND', `service ${service} not found`);
    }
  }
  const services = requested.length > 0 ? requested : SERVICES;
  const items = [];
  const startBucket = Math.floor(win.from_us / 3600e6) * 3600e6;
  for (let t = startBucket; t < win.to_us && items.length < 500; t += 3600e6) {
    for (const svc of services) {
      const seedHex = deterministicHex(`${svc}:${t}`, 32);
      const rows = 800 + (parseInt(seedHex.slice(0, 4), 16) % 2400);
      const rawBytes = rows * (600 + (parseInt(seedHex.slice(4, 8), 16) % 500));
      const state = parseInt(seedHex.slice(8, 10), 16) % 5 === 0 ? 'COMPACTED' : 'COMMITTED';
      items.push({
        segment_id: `${seedHex.slice(0, 8)}-${seedHex.slice(8, 12)}-${seedHex.slice(12, 16)}`,
        kind: 'log',
        service: svc,
        bucket_start_us: t,
        min_ts_us: t,
        max_ts_us: t + 3600e6 - 1,
        rows,
        raw_bytes: rawBytes,
        stored_bytes: Math.round(rawBytes / 8),
        s3_key: `logs/${svc}/dt=${new Date(t / 1000).toISOString().slice(0, 10)}/hh=${String(new Date(t / 1000).getUTCHours()).padStart(2, '0')}/${seedHex}.glseg`,
        state,
      });
    }
  }
  return {
    items,
    window: { from_us: win.from_us, to_us: win.to_us, clamped: win.clamped },
    warnings: win.warnings,
  };
}

function ddlPlan(data, url) {
  const sp = url.searchParams;
  const days = intParam(sp, 'days', { def: 3, min: 1, max: 30 });
  const dayMs = 86400e3;
  const startOfToday = Math.floor(data.nowUs / 1000 / dayMs) * dayMs;
  const statements = [];
  for (let i = 0; i < days; i++) {
    const date = new Date(startOfToday + i * dayMs).toISOString().slice(0, 10);
    const suffix = date.replaceAll('-', '');
    for (const kind of ['log_hot', 'span_hot']) {
      statements.push({
        action: 'CREATE',
        kind,
        table: `${kind}_${suffix}`,
        sql: `CREATE TABLE ${kind}_${suffix} LIKE ${kind}_template;`,
      });
    }
  }
  for (const daysAgo of [HOT_DAYS, HOT_DAYS + 1]) {
    const date = new Date(startOfToday - daysAgo * dayMs).toISOString().slice(0, 10);
    const suffix = date.replaceAll('-', '');
    for (const kind of ['log_hot', 'span_hot']) {
      statements.push({
        action: 'DROP',
        kind,
        table: `${kind}_${suffix}`,
        sql: `DROP TABLE IF EXISTS ${kind}_${suffix};`,
      });
    }
  }
  return {
    days,
    from_date: new Date(startOfToday).toISOString().slice(0, 10),
    to_date: new Date(startOfToday + (days - 1) * dayMs).toISOString().slice(0, 10),
    statements,
  };
}

// ---- admin ---------------------------------------------------------------

const APP_STATUSES = ['ACTIVE', 'DISABLED'];
const ACTIONS = ['KEEP', 'DROP', 'SAMPLE'];

function keysOf(data, appId) {
  return data.keys.filter((k) => k.app_id === appId);
}

function appView(data, app) {
  return {
    ...app,
    keys: keysOf(data, app.id).map(({ id, app_id, prefix, status, created_us, revoked_us, last_used_us }) => ({
      id,
      app_id,
      prefix,
      status,
      created_us,
      revoked_us,
      last_used_us,
    })),
  };
}

function findApp(data, appId) {
  const app = data.apps.find((a) => a.id === appId);
  if (!app) throw new ApiError(404, 'NOT_FOUND', `app ${appId} not found`);
  return app;
}

function validateQuota(quota) {
  if (quota === undefined || quota === null) return;
  if (typeof quota !== 'object') throw badRequest('INVALID_PARAM', 'quota must be an object');
  for (const key of ['daily_bytes', 'rate_bps']) {
    if (!(key in quota)) continue;
    const value = quota[key];
    if (value === null) continue;
    if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
      throw badRequest('INVALID_PARAM', `quota.${key} must be null (unlimited) or > 0`);
    }
  }
}

function validateAppName(data, name, exceptId) {
  if (typeof name !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(name)) {
    throw badRequest('INVALID_PARAM', 'app name must be 1-64 chars of [A-Za-z0-9._-]');
  }
  if (data.apps.some((a) => a.name === name && a.id !== exceptId)) {
    throw badRequest('INVALID_PARAM', 'app name must be globally unique', { name });
  }
}

function violationsError(violations) {
  return badRequest('INVALID_PARAM', 'domain invariants violated', { violations });
}

function validateSamplingRules(rules) {
  if (!Array.isArray(rules)) throw badRequest('INVALID_PARAM', 'rules must be an array');
  const violations = [];
  const priorities = new Set();
  rules.forEach((rule, index) => {
    const where = `rules[${index}]`;
    if (!rule || typeof rule !== 'object') {
      violations.push({ index, field: where, message: 'rule must be an object' });
      return;
    }
    if (!Number.isInteger(rule.priority) || rule.priority < 0) {
      violations.push({ index, field: 'priority', message: 'priority must be a non-negative integer' });
    } else if (priorities.has(rule.priority)) {
      violations.push({ index, field: 'priority', message: `priority ${rule.priority} is not unique` });
    } else {
      priorities.add(rule.priority);
    }
    if (!ACTIONS.includes(rule.action)) {
      violations.push({ index, field: 'action', message: 'action must be KEEP|DROP|SAMPLE' });
    }
    const range = rule.level_range;
    const min = normalizeLevel(range?.min);
    const max = normalizeLevel(range?.max);
    if (!min || !max) {
      violations.push({ index, field: 'level_range', message: 'level_range.min/max must be valid levels' });
    } else if (dataLevelRank(min) > dataLevelRank(max)) {
      violations.push({ index, field: 'level_range', message: 'level_range.min must be <= level_range.max' });
    } else if (rule.action === 'DROP' && dataLevelRank(max) >= 30) {
      violations.push({
        index,
        field: 'level_range',
        message: 'WARN and above must not be dropped',
      });
    }
    if (rule.action === 'SAMPLE') {
      if (
        !Number.isInteger(rule.ratio_ppm) ||
        rule.ratio_ppm <= 0 ||
        rule.ratio_ppm >= 1_000_000
      ) {
        violations.push({
          index,
          field: 'ratio_ppm',
          message: 'SAMPLE requires 0 < ratio_ppm < 1000000',
        });
      }
    }
    if (rule.service !== undefined && (typeof rule.service !== 'string' || rule.service.length > 128)) {
      violations.push({ index, field: 'service', message: 'service must be a string <= 128 chars' });
    }
  });
  if (violations.length) throw violationsError(violations);
}

function validateRetentionPolicies(items) {
  if (!Array.isArray(items)) throw badRequest('INVALID_PARAM', 'items must be an array');
  const violations = [];
  items.forEach((item, index) => {
    if (!item || typeof item !== 'object') {
      violations.push({ index, field: 'item', message: 'policy must be an object' });
      return;
    }
    if (!Number.isInteger(item.hot_days) || !Number.isInteger(item.cold_days)) {
      violations.push({ index, field: 'days', message: 'hot_days/cold_days must be integers' });
    } else {
      if (item.hot_days < 1) {
        violations.push({ index, field: 'hot_days', message: 'hot_days must be >= 1' });
      }
      if (item.hot_days > item.cold_days) {
        violations.push({ index, field: 'cold_days', message: '1 <= hot_days <= cold_days is required' });
      }
    }
    if (!normalizeLevel(item.hot_min_level)) {
      violations.push({ index, field: 'hot_min_level', message: 'hot_min_level must be a valid level' });
    }
    const scope = item.scope ?? {};
    if (typeof scope !== 'object' || Array.isArray(scope)) {
      violations.push({ index, field: 'scope', message: 'scope must be an object' });
    }
  });
  if (violations.length) throw violationsError(violations);
}

function nextAppId(data) {
  let max = 0;
  for (const app of data.apps) {
    const id = Number(app.id);
    if (Number.isSafeInteger(id) && id > max) max = id;
  }
  return String(max + 1);
}

function handleAdmin(req, res, url, data, segs) {
  void url;
  const resource = segs[0];

  if (resource === 'apps') {
    // GET /apps | POST /apps
    if (segs.length === 1) {
      if (req.method === 'GET') {
        return json(res, 200, { items: data.apps.map((app) => appView(data, app)) });
      }
      if (req.method === 'POST') {
        return readJson(req).then((body) => {
          validateAppName(data, body.name);
          validateQuota(body.quota);
          const app = {
            id: nextAppId(data),
            name: body.name,
            status: body.status && APP_STATUSES.includes(body.status) ? body.status : 'ACTIVE',
            quota: {
              daily_bytes: body.quota?.daily_bytes ?? null,
              rate_bps: body.quota?.rate_bps ?? null,
            },
            created_us: data.nowUs,
          };
          data.apps.push(app);
          data.appServices.set(app.id, []);
          data.samplingRules.set(app.id, []);
          json(res, 201, appView(data, app));
        });
      }
    }
    // GET /apps/{id} | PATCH /apps/{id}
    if (segs.length === 2) {
      const app = findApp(data, segs[1]);
      if (req.method === 'GET') return json(res, 200, appView(data, app));
      if (req.method === 'PATCH') {
        return readJson(req).then((body) => {
          if (body.name !== undefined) {
            validateAppName(data, body.name, app.id);
            app.name = body.name;
          }
          if (body.status !== undefined) {
            if (!APP_STATUSES.includes(body.status)) {
              throw badRequest('INVALID_PARAM', 'status must be ACTIVE or DISABLED');
            }
            app.status = body.status;
          }
          if (body.quota !== undefined) {
            validateQuota(body.quota);
            app.quota = {
              daily_bytes: body.quota?.daily_bytes ?? null,
              rate_bps: body.quota?.rate_bps ?? null,
            };
          }
          json(res, 200, appView(data, app));
        });
      }
    }
    // POST /apps/{id}/keys
    if (segs.length === 3 && segs[2] === 'keys' && req.method === 'POST') {
      const app = findApp(data, segs[1]);
      return readJson(req).then((body) => {
        void body;
        const active = keysOf(data, app.id).filter((k) => k.status === 'ACTIVE');
        if (active.length >= 5) {
          throw badRequest('INVALID_PARAM', 'an app may have at most 5 active keys', { max: 5 });
        }
        const secret = randomBytes(12).toString('hex');
        const key = {
          id: `key-${randomBytes(3).toString('hex')}`,
          app_id: app.id,
          prefix: `gl_prod_${secret.slice(0, 4)}`,
          status: 'ACTIVE',
          created_us: data.nowUs,
          revoked_us: undefined,
          last_used_us: undefined,
        };
        data.keys.push(key);
        json(res, 201, {
          key: {
            id: key.id,
            app_id: key.app_id,
            prefix: key.prefix,
            status: key.status,
            created_us: key.created_us,
          },
          plaintext: `gl_prod_${secret}`,
        });
      });
    }
    // DELETE /apps/{id}/keys/{keyId}
    if (segs.length === 4 && segs[2] === 'keys' && req.method === 'DELETE') {
      findApp(data, segs[1]);
      const key = data.keys.find((k) => k.id === segs[3] && k.app_id === segs[1]);
      if (!key) throw new ApiError(404, 'NOT_FOUND', `key ${segs[3]} not found`);
      if (key.status === 'REVOKED') {
        throw badRequest('INVALID_PARAM', 'key is already revoked');
      }
      key.status = 'REVOKED';
      key.revoked_us = data.nowUs;
      res.writeHead(204);
      res.end();
      return;
    }
    // GET|PUT /apps/{id}/sampling-rules
    if (segs.length === 3 && segs[2] === 'sampling-rules') {
      const app = findApp(data, segs[1]);
      if (req.method === 'GET') {
        return json(res, 200, { rules: data.samplingRules.get(app.id) ?? [] });
      }
      if (req.method === 'PUT') {
        return readJson(req).then((body) => {
          validateSamplingRules(body.rules);
          const rules = body.rules.map((rule, index) => ({
            id: rule.id || `rule-${app.id}-${index + 1}`,
            priority: rule.priority,
            ...(rule.service ? { service: rule.service } : {}),
            level_range: {
              min: normalizeLevel(rule.level_range.min),
              max: normalizeLevel(rule.level_range.max),
            },
            action: rule.action,
            ...(rule.action === 'SAMPLE' ? { ratio_ppm: rule.ratio_ppm } : {}),
          }));
          data.samplingRules.set(app.id, rules);
          json(res, 200, { rules });
        });
      }
    }
  }

  // GET|PUT /retention-policies
  if (resource === 'retention-policies' && segs.length === 1) {
    if (req.method === 'GET') return json(res, 200, { items: data.retentionPolicies });
    if (req.method === 'PUT') {
      return readJson(req).then((body) => {
        validateRetentionPolicies(body.items);
        data.retentionPolicies = body.items.map((item, index) => ({
          id: item.id || `rp-${index + 1}`,
          scope: item.scope ?? {},
          hot_days: item.hot_days,
          cold_days: item.cold_days,
          hot_min_level: normalizeLevel(item.hot_min_level),
        }));
        json(res, 200, { items: data.retentionPolicies });
      });
    }
  }
  throw new ApiError(404, 'NOT_FOUND', `unknown admin route ${url.pathname}`);
}

// ---- routing -------------------------------------------------------------

function systemInfo(data) {
  return {
    version: 'mock',
    node_id: 'coding-new-1',
    roles: ['collector', 'chunker', 'indexer', 'compactor', 'retention', 'query'],
    server_time_us: data.nowUs,
    bucket_tz: 'Asia/Shanghai',
    retention: {
      hot_days: HOT_DAYS,
      cold_days: RETENTION_DAYS,
      hot_min_level: HOT_MIN_LEVEL,
    },
    query: { seal_lag_seconds: RECENT_GAP_US / 1e6 },
    chunker: { segment_max_age_seconds: 300 },
  };
}

/**
 * GET /api/v1/storage/usage: deterministic numbers derived from the dataset's
 * hourly usage (compressed ~1:9 in the object store, hot tables hold ~4%).
 */
function storageUsage(data) {
  const ownerOf = new Map();
  for (const [appId, names] of data.appServices) for (const n of names) ownerOf.set(n, appId);
  const services = SERVICES.map((name) => {
    const raw = (data.usageByService.get(name) ?? []).reduce((acc, row) => acc + row.bytes, 0);
    const objectBytes = Math.round(raw / 9);
    const dbBytes = Math.round(raw * 0.04);
    return {
      service: name,
      object_bytes: objectBytes,
      object_raw_bytes: raw,
      object_segments: Math.max(1, Math.round(objectBytes / (48 * 1024 ** 2))),
      object_rows: Math.round(raw / 700),
      pending_delete_bytes: Math.round(objectBytes * 0.02),
      db_bytes: dbBytes,
      db_rows: Math.round(dbBytes / 420),
      total_bytes: objectBytes + Math.round(objectBytes * 0.02) + dbBytes,
    };
  });
  const group = (appId, name, list) => ({
    app_id: appId,
    name,
    object_bytes: list.reduce((a, x) => a + x.object_bytes, 0),
    pending_delete_bytes: list.reduce((a, x) => a + x.pending_delete_bytes, 0),
    object_segments: list.reduce((a, x) => a + x.object_segments, 0),
    db_bytes: list.reduce((a, x) => a + x.db_bytes, 0),
    total_bytes: list.reduce((a, x) => a + x.total_bytes, 0),
    services: [...list].sort((a, b) => b.total_bytes - a.total_bytes),
  });
  const apps = data.apps
    .map((app) => group(app.id, app.name, services.filter((x) => ownerOf.get(x.service) === app.id)))
    .sort((a, b) => b.total_bytes - a.total_bytes);
  const unattributed = group('', '', services.filter((x) => !ownerOf.has(x.service)));
  const sum = (key) => services.reduce((a, x) => a + x[key], 0);
  const hotLogBytes = Math.round(sum('db_bytes') * 0.93);
  const hotSpanBytes = sum('db_bytes') - hotLogBytes;
  const metaBytes = 6 * 1024 ** 2;
  const dbTotal = hotLogBytes + hotSpanBytes + metaBytes;
  const stored = sum('object_bytes');
  return {
    generated_us: Date.now() * 1000,
    totals: {
      database_bytes: dbTotal,
      object_store_bytes: stored + sum('pending_delete_bytes'),
      total_bytes: dbTotal + stored + sum('pending_delete_bytes'),
      redis_memory_bytes: 180 * 1024 ** 2,
    },
    redis: {
      available: true,
      used_bytes: 180 * 1024 ** 2,
      rss_bytes: 210 * 1024 ** 2,
      peak_bytes: 260 * 1024 ** 2,
      max_bytes: 1024 ** 3,
      keys: 5400,
      stream_bytes: 150 * 1024 ** 2,
      stream_entries: 42000,
      other_bytes: 30 * 1024 ** 2,
      streams: [
        { stream: 'buf', partition: 3, entries: 5200, bytes: 19 * 1024 ** 2 },
        { stream: 'buf', partition: 7, entries: 4800, bytes: 17 * 1024 ** 2 },
      ],
    },
    database: {
      available: true,
      dialect: 'mysql',
      total_bytes: dbTotal,
      data_bytes: Math.round(dbTotal * 0.7),
      index_bytes: dbTotal - Math.round(dbTotal * 0.7),
      hot_logs: { tables: 15, rows: Math.round(hotLogBytes / 420), total_bytes: hotLogBytes },
      hot_spans: { tables: 15, rows: Math.round(hotSpanBytes / 300), total_bytes: hotSpanBytes },
      meta: { tables: 9, rows: 4200, total_bytes: metaBytes },
      tables: [
        { name: 'log_hot_20250101', kind: 'hot_log', rows: 120000, data_bytes: Math.round(hotLogBytes / 15 * 0.7), index_bytes: Math.round(hotLogBytes / 15 * 0.3), total_bytes: Math.round(hotLogBytes / 15) },
        { name: 'chunk_manifest', kind: 'meta', rows: 3000, data_bytes: 3 * 1024 ** 2, index_bytes: 2 * 1024 ** 2, total_bytes: 5 * 1024 ** 2 },
      ],
    },
    object_store: {
      available: true,
      type: 's3',
      stored_bytes: stored,
      raw_bytes: sum('object_raw_bytes'),
      segments: sum('object_segments'),
      rows: sum('object_rows'),
      pending_delete_bytes: sum('pending_delete_bytes'),
      pending_delete_segments: 3,
      logs: { stored_bytes: Math.round(stored * 0.9), raw_bytes: Math.round(sum('object_raw_bytes') * 0.9), segments: 1, rows: 1 },
      spans: { stored_bytes: stored - Math.round(stored * 0.9), raw_bytes: sum('object_raw_bytes') - Math.round(sum('object_raw_bytes') * 0.9), segments: 1, rows: 1 },
    },
    apps,
    unattributed,
    warnings: [],
  };
}

async function route(req, res, url, data) {
  const path = url.pathname;
  if (path === '/api/v1/healthz' || path === '/api/v1/readyz') {
    return json(res, 200, { status: 'ok', version: 'mock' });
  }
  if (path === '/api/v1/system/info' && req.method === 'GET') {
    return json(res, 200, systemInfo(data));
  }
  if (path === '/api/v1/storage/usage' && req.method === 'GET') {
    return json(res, 200, storageUsage(data));
  }
  if (path === '/api/v1/metrics') {
    return text(res, 200, '# mock metrics\nmock_up 1\n', 'text/plain; version=0.0.4');
  }
  if (!path.startsWith('/api/v1/')) {
    throw new ApiError(404, 'NOT_FOUND', `unknown route ${path}`);
  }
  const segs = path.slice('/api/v1'.length).split('/').filter(Boolean);
  const resource = segs[0];

  if (resource === 'logs') {
    if (segs.length === 1 && req.method === 'GET') return json(res, 200, searchLogs(data, url));
    if (segs.length === 2 && segs[1] === 'stream' && req.method === 'GET') {
      return handleStream(req, res, url, data);
    }
    if (segs.length === 2 && req.method === 'GET') {
      return json(res, 200, getLog(data, segs[1], url.searchParams));
    }
    if (segs.length === 3 && segs[2] === 'context' && req.method === 'GET') {
      return json(res, 200, getLogContext(data, segs[1], url.searchParams));
    }
  }
  if (resource === 'traces') {
    if (segs.length === 1 && req.method === 'GET') return json(res, 200, listTraces(data, url));
    if (segs.length === 2 && req.method === 'GET') {
      return json(res, 200, getTrace(data, segs[1], url.searchParams));
    }
  }
  if (resource === 'services') {
    if (segs.length === 1 && req.method === 'GET') return json(res, 200, listServices(data, url));
    if (segs.length === 3 && segs[2] === 'instances' && req.method === 'GET') {
      return json(res, 200, listInstances(data, segs[1]));
    }
  }
  if (resource === 'stats' && segs[1] === 'overview' && req.method === 'GET') {
    return json(res, 200, statsOverview(data, url));
  }
  if (resource === 'ops') {
    if (segs[1] === 'chunks' && req.method === 'GET') return json(res, 200, listChunks(data, url));
    if (segs[1] === 'ddl-plan' && req.method === 'GET') return json(res, 200, ddlPlan(data, url));
  }
  if (resource === 'apps' || resource === 'retention-policies') {
    return handleAdmin(req, res, url, data, segs);
  }
  throw new ApiError(404, 'NOT_FOUND', `unknown route ${path}`);
}

/**
 * Create an in-memory mock API server.
 *
 * @param {{seed?: number, nowUs?: number}} [opts]
 */
export function createMockServer(opts = {}) {
  const data = createDataset(opts);
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', `http://${req.headers.host ?? '127.0.0.1'}`);
    res.setHeader('access-control-allow-origin', req.headers.origin ?? '*');
    res.setHeader('access-control-allow-methods', 'GET,POST,PATCH,PUT,DELETE,OPTIONS');
    res.setHeader('access-control-allow-headers', 'authorization,content-type');
    res.setHeader('access-control-max-age', '600');
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }
    try {
      if (url.pathname === '/healthz' || url.pathname === '/readyz') {
        json(res, 200, { status: 'ok', version: 'mock' });
        return;
      }
      if (url.pathname === '/metrics') {
        text(res, 200, '# mock metrics\nmock_up 1\n');
        return;
      }
      const publicPaths = new Set([
        '/api/v1/healthz',
        '/api/v1/readyz',
        '/api/v1/metrics',
      ]);
      if (url.pathname.startsWith('/api/v1/') && !publicPaths.has(url.pathname)) {
        authenticate(req, url);
      }
      await route(req, res, url, data);
    } catch (err) {
      if (res.headersSent) {
        // SSE streams: just end the response.
        res.end();
        return;
      }
      sendError(res, err);
    }
  });
  server.keepAliveTimeout = 65_000;

  let baseUrl = '';
  return {
    data,
    server,
    /** Listen on `port` (0 = random free port). Resolves with the bound port. */
    listen(port = 0, host = '127.0.0.1') {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          const addr = server.address();
          baseUrl = `http://${host}:${addr.port}`;
          resolve({ port: addr.port, url: baseUrl });
        });
      });
    },
    get url() {
      return baseUrl;
    },
    close() {
      return new Promise((resolve) => {
        server.close(() => resolve());
        // SSE connections keep the server open; force-destroy them.
        server.closeAllConnections?.();
      });
    },
  };
}
