// Deterministic mock dataset for the goLogs query/admin API.
//
// Everything is generated from a seeded PRNG and a fixed "now" so repeated
// runs and tests are reproducible. The dataset models what the real backends
// produce: eight services with instances, a few days of logs with stack traces
// and fields, traces with 5-30 spans, 31 days of hourly usage, and mutable
// admin data (apps, keys, sampling rules, retention policies).

export const LEVELS = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

const SERVICE_DEFS = [
  { name: 'gateway', lang: 'java', weight: 16, base: 'Spring Cloud Gateway' },
  { name: 'order-svc', lang: 'java', weight: 22, base: 'order service' },
  { name: 'pay-svc', lang: 'java', weight: 14, base: 'payment service' },
  { name: 'user-svc', lang: 'go', weight: 10, base: 'user service' },
  { name: 'inventory-svc', lang: 'go', weight: 9, base: 'inventory service' },
  { name: 'notification-svc', lang: 'python', weight: 6, base: 'notification service' },
  { name: 'search-svc', lang: 'go', weight: 13, base: 'search service' },
  { name: 'report-svc', lang: 'python', weight: 7, base: 'report service' },
];

const VERSIONS = {
  java: ['1.4.2', '1.4.0', '1.3.7'],
  go: ['2.1.0', '2.0.3', '1.9.5'],
  python: ['0.9.2', '0.8.6', '0.9.0'],
};
const SDKS = {
  java: 'golog-java/0.1.0',
  go: 'golog-go/0.1.0',
  python: 'golog-python/0.1.0',
};
const HOT_MIN_LEVEL = 'WARN';

const LEVEL_WEIGHTS = [
  ['DEBUG', 9],
  ['INFO', 68],
  ['WARN', 14],
  ['ERROR', 8],
  ['FATAL', 1],
];

const INFO_MSGS = [
  'order created order_id={n} amount={amt} channel=app',
  'order request timeout budget check passed budget=3000ms',
  'request completed path=/api/v1/orders status=200 duration={ms}ms',
  'payment succeeded trade_no={n} amount={amt}',
  'inventory reserved sku=SKU-{n} qty={qty}',
  'user profile loaded user_id=u-{n} cache_hit=true',
  'lucene query done hits={qty} took {ms}ms',
  'report job finished job=report-{n} rows={qty}',
  'notification sent channel=sms template=order_paid to=u-{n}',
  'kafka offset committed topic=order-events partition={p} offset={n}',
  'token refreshed user_id=u-{n} expires_in=7200s',
  'health check ok upstreams=4 latency={ms}ms',
  'cache warmed key=sku:{n} ttl=300s',
  'bulk import finished file=orders-{n}.csv accepted={qty} rejected=2',
];
const DEBUG_MSGS = [
  'sql execute SELECT * FROM orders WHERE id = ? params=[{n}] took {ms}ms',
  'cache lookup key=order:{n} hit=false',
  'http request POST http://pay-svc/internal/charge headers=traceparent',
  'connection acquired from pool size=8 idle=6 wait=0ms',
  'deserialized payload bytes={qty} type=OrderCreated',
  'span started name=db.query parent=root',
  'redis pipeline executed commands={qty}',
  'route matched path=/api/v1/orders pattern=/api/** filters=[auth,rate-limit]',
];
const WARN_MSGS = [
  'slow query detected duration={ms}ms threshold=200ms sql=SELECT orders',
  'retry attempt 2/3 for downstream pay-svc reason=timeout',
  'connection pool exhausted, waiting for connection size=8 pending=2',
  'lucene segment merge delayed by io wait 320ms',
  'quota nearing limit app=acme-mall used=87%',
  'order timeout while calling pay-svc, retrying',
  'stale cache entry order:{n} age=1850s, refreshing',
  'upstream 429 too many requests, backing off 500ms',
];
const ERROR_MSGS = [
  'create order failed',
  'query timed out',
  'connection refused while calling pay-svc',
  'upstream 502 bad gateway',
  'payment callback signature mismatch',
  'order payment timeout after retries',
  'deadlock detected, transaction rolled back',
  'failed to send notification: connection pool exhausted',
  'index not found: orders_v3',
];
const FATAL_MSGS = [
  'database unreachable, shutting down',
  'out of memory while parsing batch, exiting',
];

const ERROR_DETAILS = {
  'create order failed': {
    type: 'java.sql.SQLTimeoutException',
    message: 'query timed out after 3000ms',
    stack:
      'java.sql.SQLTimeoutException: query timed out after 3000ms\n\tat com.mysql.cj.jdbc.exceptions.SQLError.createSQLException(SQLError.java:129)\n\tat com.mysql.cj.jdbc.ClientPreparedStatement.executeInternal(ClientPreparedStatement.java:953)\n\tat com.acme.order.OrderRepository.find(OrderRepository.java:88)\n\tat com.acme.order.OrderService.create(OrderService.java:142)\n\tat com.acme.order.OrderController.post(OrderController.java:57)',
  },
  'query timed out': {
    type: 'context deadline exceeded',
    message: 'context deadline exceeded',
    stack:
      'context deadline exceeded\n\tat order/repo.(*Repository).Find (/app/order/repo/order.go:142)\n\tat order.(*Service).Create (/app/order/service.go:88)\n\tat http.HandlerFunc.ServeHTTP (/app/http/router.go:57)',
  },
  'connection refused while calling pay-svc': {
    type: 'java.net.ConnectException',
    message: 'Connection refused (pay-svc:8080)',
    stack:
      'java.net.ConnectException: Connection refused (pay-svc:8080)\n\tat sun.nio.ch.Net.pollConnect(Native Method)\n\tat org.apache.http.impl.execchain.RetryExec.execute(RetryExec.java:85)\n\tat com.acme.order.PayClient.charge(PayClient.java:64)',
  },
  'upstream 502 bad gateway': {
    type: 'HTTPError',
    message: 'HTTP 502 from gateway',
    stack:
      'HTTPError: HTTP 502 from gateway\n\tat gateway.client.call (/app/gateway/client.go:71)\n\tat gateway.Proxy.ServeHTTP (/app/gateway/proxy.go:130)',
  },
  'payment callback signature mismatch': {
    type: 'ValueError',
    message: 'invalid signature header',
    stack:
      'Traceback (most recent call last):\n  File "/app/pay/handler.py", line 88, in callback\n    verify(signature, payload)\n  File "/app/pay/sign.py", line 41, in verify\n    raise ValueError("invalid signature header")\nValueError: invalid signature header',
  },
  'deadlock detected, transaction rolled back': {
    type: 'python.db.OperationalError',
    message: 'Deadlock found when trying to get lock; try restarting transaction',
    stack:
      'Traceback (most recent call last):\n  File "/app/isvc/db.py", line 57, in reserve\n    cur.execute(sql, args)\nOperationalError: Deadlock found when trying to get lock; try restarting transaction',
  },
};

const LOGGERS = {
  java: ['com.acme.order.OrderService', 'com.acme.pay.PayService', 'org.springframework.web.GatewayFilter'],
  go: ['order/service', 'pay/client', 'user/handler', 'inventory/repo'],
  python: ['pay.handler', 'report.job', 'notification.sender'],
};
const THREADS = {
  java: ['http-nio-8080-exec-3', 'http-nio-8080-exec-7', 'scheduling-1'],
  go: ['worker-3', 'http-server-1', 'span-exporter'],
  python: ['ThreadPoolExecutor-2_1', 'MainThread'],
};

const TRACE_ROOT_NAMES = [
  'POST /api/v1/orders',
  'GET /api/v1/orders/{id}',
  'POST /api/v1/payments',
  'GET /api/v1/users/{id}',
  'POST /api/v1/search',
  'GET /api/v1/reports/{id}',
];

const SPAN_NAMES = [
  'handle request',
  'db query',
  'redis get',
  'http client',
  'kafka publish',
  'validate payload',
  'serialize response',
  'auth filter',
  'rate limit',
  'cache write',
  'index lookup',
  'charge card',
  'reserve stock',
  'send notification',
  'assemble report',
];

export const SERVICES = SERVICE_DEFS.map((s) => s.name);
export { HOT_MIN_LEVEL };

/** mulberry32 — small, fast, deterministic 32-bit PRNG. */
export function mulberry32(seed) {
  let a = seed >>> 0;
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function levelRank(level) {
  return { DEBUG: 10, INFO: 20, WARN: 30, ERROR: 40, FATAL: 50 }[level] ?? 0;
}

function pick(rng, arr) {
  return arr[Math.floor(rng() * arr.length)];
}

function pickWeighted(rng, pairs) {
  const total = pairs.reduce((sum, p) => sum + p[1], 0);
  let r = rng() * total;
  for (const [value, weight] of pairs) {
    r -= weight;
    if (r <= 0) return value;
  }
  return pairs[pairs.length - 1][0];
}

function fillTemplate(tpl, rng) {
  return tpl
    .replaceAll('{n}', String(10000 + Math.floor(rng() * 89999)))
    .replaceAll('{ms}', String(1 + Math.floor(rng() * 480)))
    .replaceAll('{amt}', (10 + rng() * 990).toFixed(2))
    .replaceAll('{qty}', String(1 + Math.floor(rng() * 400)))
    .replaceAll('{p}', String(Math.floor(rng() * 12)));
}

function spanCovers(span, tsUs) {
  return tsUs >= span.start_us && tsUs <= span.start_us + span.duration_us;
}

const hex = (rng, len) => {
  let out = '';
  for (let i = 0; i < len; i++) out += Math.floor(rng() * 16).toString(16);
  return out;
};

/** Snowflake-like 64-bit record id (string) derived from the receive time. */
function makeIdFactory(rng) {
  const epochMs = 1700000000000n;
  const node = BigInt(Math.floor(rng() * 1024));
  let seq = 0n;
  return function nextId(tsUs) {
    const ms = BigInt(Math.floor(tsUs / 1000)) - epochMs;
    seq = (seq + 1n) & 0xfffn;
    return ((ms << 22n) | (node << 12n) | seq).toString();
  };
}

function makeInstances(rng, svc, nowUs) {
  const count = svc.name === 'order-svc' ? 3 : 2;
  const instances = [];
  for (let i = 0; i < count; i++) {
    const suffix = `${hex(rng, 4)}-${hex(rng, 5)}`;
    instances.push({
      name: `${svc.name}-${suffix}`,
      host: `node-${10 + Math.floor(rng() * 90)}`,
      version: pick(rng, VERSIONS[svc.lang]),
      lang: svc.lang,
      sdk: SDKS[svc.lang],
      last_seen_us: nowUs - Math.floor(rng() * 30 * 60e6),
      log_count: 0,
    });
  }
  return instances;
}

/**
 * Build the whole in-memory dataset.
 *
 * @param {{seed?: number, nowUs?: number, historyHours?: number}} [opts]
 */
export function createDataset(opts = {}) {
  const seed = opts.seed ?? 20250101;
  const nowUs = opts.nowUs ?? Math.floor(Date.now() * 1000);
  const historyHours = opts.historyHours ?? 72;
  const rng = mulberry32(seed);
  const nextId = makeIdFactory(rng);

  const services = SERVICE_DEFS.map((def) => {
    const instances = makeInstances(rng, def, nowUs);
    return {
      name: def.name,
      lang: def.lang,
      weight: def.weight,
      instances,
      instanceCount: instances.length,
      last_seen_us: nowUs - Math.floor(rng() * 20 * 60e6),
    };
  });
  const instancesByService = new Map(services.map((s) => [s.name, s.instances]));
  const serviceByName = new Map(services.map((s) => [s.name, s]));

  // ---- traces ------------------------------------------------------------
  const traces = [];
  const traceCount = 36;
  for (let t = 0; t < traceCount; t++) {
    const traceId = hex(rng, 32).replace(/^0+/, 'a');
    const startUs =
      nowUs - Math.floor(rng() * historyHours * 3600e6) - Math.floor(rng() * 60e6);
    const rootService = pick(rng, ['gateway', 'order-svc']);
    const others = SERVICES.filter((s) => s !== rootService);
    const extraServices = Math.floor(rng() * 2) + 2; // 2-3 more => 3-4 total
    const usedServices = [rootService];
    for (let i = 0; i < extraServices; i++) {
      const pickIdx = Math.floor(rng() * others.length);
      usedServices.push(others[pickIdx]);
      others.splice(pickIdx, 1);
    }
    const spanTarget = 5 + Math.floor(rng() * 26); // 5-30
    const rootDuration = 20_000 + Math.floor(rng() * 2_900_000);
    const rootSpanId = hex(rng, 16).replace(/^0+/, 'b');
    const spans = [
      {
        span_id: rootSpanId,
        parent_span_id: '',
        service: rootService,
        instance: pick(rng, instancesByService.get(rootService)).name,
        name: pick(rng, TRACE_ROOT_NAMES),
        kind: 'SERVER',
        start_us: startUs,
        duration_us: rootDuration,
        status: 'UNSET',
        status_message: '',
        attrs: { 'http.method': 'POST', 'http.status_code': 200, 'net.peer.ip': '10.0.3.17' },
      },
    ];
    const parents = [spans[0]];
    while (spans.length < spanTarget) {
      const parent = parents[Math.floor(rng() * parents.length)];
      if (parent.duration_us < 8000) continue;
      const offset = Math.floor(rng() * Math.max(1, parent.duration_us * 0.6));
      const maxDur = parent.start_us + parent.duration_us - (parent.start_us + offset);
      const duration = Math.max(1200, Math.floor(rng() * Math.min(maxDur, parent.duration_us * 0.7)));
      const service = pick(rng, usedServices);
      const span = {
        span_id: hex(rng, 16).replace(/^0+/, 'c'),
        parent_span_id: parent.span_id,
        service,
        instance: pick(rng, instancesByService.get(service)).name,
        name: pick(rng, SPAN_NAMES),
        kind: service === parent.service ? 'INTERNAL' : 'CLIENT',
        start_us: parent.start_us + offset,
        duration_us: duration,
        status: 'UNSET',
        status_message: '',
        attrs: {
          'db.system': 'mysql',
          'db.statement': 'SELECT * FROM orders WHERE id = ?',
          'rpc.system': 'http',
        },
      };
      spans.push(span);
      if (duration > 8000) parents.push(span);
    }

    let traceStatus = 'UNSET';
    if (t === 3) {
      const errSpan = spans[Math.min(spans.length - 1, 3)];
      errSpan.status = 'ERROR';
      errSpan.status_message = 'SQLTimeoutException: query timed out after 3000ms';
      errSpan.attrs = { ...errSpan.attrs, 'error.type': 'java.sql.SQLTimeoutException' };
      spans[0].status = 'ERROR';
      spans[0].status_message = 'internal server error';
      traceStatus = 'ERROR';
    } else if (t % 5 === 0) {
      spans[0].status = 'OK';
      traceStatus = 'OK';
    }

    const trace = {
      trace_id: traceId,
      start_us: startUs,
      spans,
      status: traceStatus,
      root: spans[0],
    };

    // One deliberately incomplete trace: drop a parent span so its children
    // become orphan roots in the assembled view.
    if (t === 7) {
      const parentIds = new Set(spans.map((s) => s.parent_span_id).filter(Boolean));
      const victim = spans.find(
        (s) => s.span_id !== rootSpanId && parentIds.has(s.span_id),
      );
      if (victim) trace.spans = spans.filter((s) => s.span_id !== victim.span_id);
    }

    traces.push(trace);
  }
  // ---- deterministic multi-service trace -------------------------------
  // gateway -> order-svc -> inventory-svc (+ a db CLIENT span) and
  // order-svc -> user-svc; the payment call has NO downstream span, so it is
  // reported as an unreported remote call. The root span is OK while one
  // downstream span (inventory) is ERROR: the list must show the "contains
  // errors" state instead of a root ERROR badge.
  {
    const t0 = nowUs - 8 * 60e6 - 12_345;
    const inst = (name) => instancesByService.get(name)[0].name;
    const specialSpans = [
      {
        span_id: 'e1'.repeat(8),
        parent_span_id: '',
        service: 'gateway',
        instance: inst('gateway'),
        name: 'POST /api/v1/orders',
        kind: 'SERVER',
        start_us: t0,
        duration_us: 220_000,
        status: 'OK',
        status_message: '',
        attrs: { 'http.method': 'POST', 'http.status_code': 200, 'net.peer.ip': '10.0.3.17' },
      },
      {
        span_id: 'e2'.repeat(8),
        parent_span_id: 'e1'.repeat(8),
        service: 'gateway',
        instance: inst('gateway'),
        name: 'POST http://order-svc/api/v1/orders',
        kind: 'CLIENT',
        start_us: t0 + 1_000,
        duration_us: 210_000,
        status: 'OK',
        status_message: '',
        attrs: {
          'http.method': 'POST',
          'rpc.system': 'http',
          'net.peer.name': 'order-svc',
          'net.peer.port': 8080,
          'peer.service': 'order-svc',
        },
      },
      {
        span_id: 'e3'.repeat(8),
        parent_span_id: 'e2'.repeat(8),
        service: 'order-svc',
        instance: inst('order-svc'),
        name: 'POST /api/v1/orders',
        kind: 'SERVER',
        start_us: t0 + 3_000,
        duration_us: 210_000,
        status: 'OK',
        status_message: '',
        attrs: { 'http.method': 'POST', 'http.status_code': 200 },
      },
      {
        span_id: 'e4'.repeat(8),
        parent_span_id: 'e3'.repeat(8),
        service: 'order-svc',
        instance: inst('order-svc'),
        name: 'GET http://inventory-svc/internal/stock',
        kind: 'CLIENT',
        start_us: t0 + 10_000,
        duration_us: 90_000,
        status: 'OK',
        status_message: '',
        attrs: {
          'http.method': 'GET',
          'rpc.system': 'http',
          'net.peer.name': 'inventory-svc',
          'net.peer.port': 8080,
          'peer.service': 'inventory-svc',
        },
      },
      {
        span_id: 'e5'.repeat(8),
        parent_span_id: 'e4'.repeat(8),
        service: 'inventory-svc',
        instance: inst('inventory-svc'),
        name: 'GET /internal/stock',
        kind: 'SERVER',
        start_us: t0 + 12_000,
        duration_us: 85_000,
        status: 'ERROR',
        status_message: 'inventory service unavailable',
        attrs: {
          'http.method': 'GET',
          'http.status_code': 503,
          'error.type': 'HTTPError',
          'error.message': 'inventory service unavailable',
        },
      },
      {
        span_id: 'e6'.repeat(8),
        parent_span_id: 'e5'.repeat(8),
        service: 'inventory-svc',
        instance: inst('inventory-svc'),
        name: 'SELECT inventory FOR UPDATE',
        kind: 'CLIENT',
        start_us: t0 + 15_000,
        duration_us: 30_000,
        status: 'OK',
        status_message: '',
        attrs: {
          'db.system': 'mysql',
          'db.statement': 'SELECT * FROM inventory WHERE sku = ? FOR UPDATE',
        },
      },
      {
        span_id: 'e7'.repeat(8),
        parent_span_id: 'e3'.repeat(8),
        service: 'order-svc',
        instance: inst('order-svc'),
        name: 'GET http://user-svc/internal/auth',
        kind: 'CLIENT',
        start_us: t0 + 110_000,
        duration_us: 40_000,
        status: 'OK',
        status_message: '',
        attrs: {
          'http.method': 'GET',
          'rpc.system': 'http',
          'net.peer.name': 'user-svc',
          'net.peer.port': 8080,
          'peer.service': 'user-svc',
        },
      },
      {
        span_id: 'e8'.repeat(8),
        parent_span_id: 'e7'.repeat(8),
        service: 'user-svc',
        instance: inst('user-svc'),
        name: 'GET /internal/auth',
        kind: 'SERVER',
        start_us: t0 + 112_000,
        duration_us: 36_000,
        status: 'OK',
        status_message: '',
        attrs: { 'http.method': 'GET', 'http.status_code': 200 },
      },
      {
        span_id: 'e9'.repeat(8),
        parent_span_id: 'e3'.repeat(8),
        service: 'order-svc',
        instance: inst('order-svc'),
        name: 'POST http://pay-svc/internal/charge',
        kind: 'CLIENT',
        start_us: t0 + 160_000,
        duration_us: 50_000,
        status: 'OK',
        status_message: '',
        attrs: {
          'http.method': 'POST',
          'rpc.system': 'http',
          'net.peer.name': 'pay-svc',
          'net.peer.port': 8080,
          'peer.service': 'pay-svc',
        },
      },
    ];
    const specialTrace = {
      trace_id: 'deadbeefdeadbeefdeadbeefdeadbeef',
      start_us: t0,
      spans: specialSpans,
      status: 'OK',
      root: specialSpans[0],
    };
    traces.push(specialTrace);
  }

  const tracesById = new Map(traces.map((t) => [t.trace_id, t]));

  // ---- logs --------------------------------------------------------------
  const logs = [];
  const logsById = new Map();

  const addLog = (rec) => {
    const id = nextId(rec.ts_us);
    const record = {
      id,
      ts_us: rec.ts_us,
      recv_us: rec.ts_us + Math.floor(rng() * 3000),
      level: rec.level,
      service: rec.service,
      instance: rec.instance,
      trace_id: rec.trace_id ?? '',
      span_id: rec.span_id ?? '',
      logger: rec.logger,
      thread: rec.thread,
      caller: rec.caller,
      msg: rec.msg,
      fields: rec.fields ?? {},
      error: rec.error ?? null,
      flags: rec.flags ?? {},
    };
    logs.push(record);
    logsById.set(id, record);
    const svc = serviceByName.get(rec.service);
    if (svc) svc.last_seen_us = Math.max(svc.last_seen_us, rec.ts_us);
    return record;
  };

  const makeError = (msg) => {
    const detail = ERROR_DETAILS[msg];
    if (detail) return { ...detail };
    return {
      type: 'java.lang.RuntimeException',
      message: msg,
      stack: `java.lang.RuntimeException: ${msg}\n\tat com.acme.common.Filter.handle(Filter.java:88)\n\tat java.base/java.lang.Thread.run(Thread.java:833)`,
    };
  };

  const makeLog = (rng2, serviceName, tsUs, forcedLevel) => {
    const svc = serviceByName.get(serviceName);
    const instance = pick(rng2, instancesByService.get(serviceName));
    const level =
      forcedLevel ??
      pickWeighted(
        rng2,
        LEVEL_WEIGHTS.map(([lv, w]) => {
          // FATAL is very rare and only in a couple of services.
          if (lv === 'FATAL' && !['pay-svc', 'order-svc'].includes(serviceName)) return [lv, 0];
          return [lv, w];
        }),
      );
    const msg = fillTemplate(
      pick(
        rng2,
        level === 'DEBUG'
          ? DEBUG_MSGS
          : level === 'INFO'
            ? INFO_MSGS
            : level === 'WARN'
              ? WARN_MSGS
              : level === 'ERROR'
                ? ERROR_MSGS
                : FATAL_MSGS,
      ),
      rng2,
    );
    const error = level === 'ERROR' || level === 'FATAL' ? makeError(msg) : null;
    const fields = {
      order_id: 10000 + Math.floor(rng2() * 89999),
      user_id: `u-${1000 + Math.floor(rng2() * 8999)}`,
      latency_ms: 1 + Math.floor(rng2() * 900),
      path: pick(rng2, ['/api/v1/orders', '/api/v1/pay', '/api/v1/users', '/internal/health']),
      method: pick(rng2, ['GET', 'POST', 'PUT']),
      env: 'prod',
    };
    if (level === 'WARN') fields.threshold_ms = 200;
    const callerFile =
      svc.lang === 'java'
        ? `${pick(rng2, ['OrderService', 'PayService', 'GatewayFilter'])}.java`
        : svc.lang === 'go'
          ? `${pick(rng2, ['order', 'pay', 'handler'])}.go`
          : `${pick(rng2, ['handler', 'job', 'sender'])}.py`;
    return {
      ts_us: tsUs,
      level,
      service: serviceName,
      instance: instance.name,
      logger: pick(rng2, LOGGERS[svc.lang]),
      thread: pick(rng2, THREADS[svc.lang]),
      caller: `${callerFile}:${1 + Math.floor(rng2() * 300)}`,
      msg,
      fields,
      error,
    };
  };

  // Historical traffic: per hour/service density, busier during business hours.
  for (let h = historyHours; h >= 0; h--) {
    const hourStartUs = Math.floor((nowUs - h * 3600e6) / 3600e6) * 3600e6;
    if (hourStartUs >= nowUs) continue;
    const utcHour = new Date(hourStartUs / 1000).getUTCHours();
    const dayPart = utcHour >= 1 && utcHour <= 12 ? 1.35 : 0.65; // ~09:00-20:00 Asia/Shanghai
    for (const svc of services) {
      const base = (svc.weight / 12) * 22 * dayPart * (0.6 + rng() * 0.9);
      const count = Math.max(1, Math.round(base));
      for (let i = 0; i < count; i++) {
        const offset = Math.floor(rng() * 3600e6);
        const tsUs = hourStartUs + offset;
        if (tsUs >= nowUs) continue;
        const rec = makeLog(rng, svc.name, tsUs);
        // ~5% of logs belong to a generated trace.
        if (rng() < 0.05) {
          const trace = pick(rng, traces);
          const candidates = trace.spans.filter((s) => spanCovers(s, tsUs));
          if (candidates.length > 0) {
            const span = pick(rng, candidates);
            rec.trace_id = trace.trace_id;
            rec.span_id = span.span_id;
          }
        }
        addLog(rec);
      }
    }
  }


  // Logs linked to spans so "span related logs" is demonstrable.
  for (const trace of traces) {
    const picks = trace.spans.filter((_, idx) => idx === 0 || rng() < 0.12).slice(0, 3);
    for (const span of picks) {
      const tsUs = span.start_us + Math.floor(rng() * Math.max(1, span.duration_us));
      const level = span.status === 'ERROR' ? 'ERROR' : rng() < 0.2 ? 'WARN' : 'INFO';
      const rec = makeLog(rng, span.service, tsUs, level);
      rec.trace_id = trace.trace_id;
      rec.span_id = span.span_id;
      rec.instance = span.instance;
      addLog(rec);
    }
  }

  // Cross-service logs for the deterministic multi-service trace, so the span
  // panel demonstrates "related logs" across services.
  const specialTrace = traces.find((trace) => trace.trace_id === 'deadbeefdeadbeefdeadbeefdeadbeef');
  if (specialTrace) {
    // Separate PRNG: adding these logs must not shift the main seeded dataset.
    const specialRng = mulberry32(seed ^ 0x5eed);
    for (const span of specialTrace.spans) {
      const rec = makeLog(
        specialRng,
        span.service,
        span.start_us + Math.floor(span.duration_us / 2),
        span.status === 'ERROR' ? 'ERROR' : 'INFO',
      );
      rec.trace_id = specialTrace.trace_id;
      rec.span_id = span.span_id;
      rec.instance = span.instance;
      addLog(rec);
    }
  }

  // Recent traffic. Last 5 minutes only has WARN+ visible (S3 not sealed yet),
  // 5-12 minutes ago has INFO/DEBUG as well.
  for (const svc of services) {
    for (let i = 0; i < 4; i++) {
      const tsUs = nowUs - Math.floor(rng() * 5 * 60e6);
      const level = rng() < 0.55 ? 'WARN' : 'ERROR';
      addLog(makeLog(rng, svc.name, tsUs, level));
    }
    for (let i = 0; i < 7; i++) {
      const tsUs = nowUs - (5 + rng() * 7) * 60e6;
      addLog(makeLog(rng, svc.name, tsUs, rng() < 0.5 ? 'INFO' : 'DEBUG'));
    }
  }

  // Contract-test fixture: guarantee a keyword-searchable INFO log from
  // order-svc in the last hour, independent of the hour bucket boundary.
  addLog({
    ts_us: nowUs - 20 * 60e6,
    level: 'INFO',
    service: 'order-svc',
    instance: instancesByService.get('order-svc')[0].name,
    logger: 'order/service',
    thread: 'http-server-1',
    caller: 'order/service.go:88',
    msg: 'order request timeout budget check passed budget=3000ms',
    fields: { timeout_ms: 3000 },
  });

  logs.sort((a, b) => (b.ts_us - a.ts_us) || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0));

  // ---- usage_hourly (31 days) -------------------------------------------
  const usageByService = new Map();
  const usageHours = 31 * 24;
  for (const svc of services) {
    const series = [];
    for (let h = usageHours - 1; h >= 0; h--) {
      const hourStartUs = Math.floor(nowUs / 3600e6) * 3600e6 - h * 3600e6;
      const utcHour = new Date(hourStartUs / 1000).getUTCHours();
      const dayPart = utcHour >= 1 && utcHour <= 12 ? 1.4 : 0.6;
      const logCount = Math.round(
        (svc.weight / 12) * 2400 * dayPart * (0.85 + rng() * 0.3),
      );
      const warnCount = Math.round(logCount * (0.1 + rng() * 0.03));
      const errorCount = Math.round(logCount * (0.04 + rng() * 0.02));
      series.push({
        hour_start_us: hourStartUs,
        log_count: logCount,
        bytes: logCount * (620 + Math.floor(rng() * 380)),
        warn_count: warnCount,
        error_count: errorCount,
      });
    }
    usageByService.set(svc.name, series);
  }

  // ---- admin data (mutable) ---------------------------------------------
  const apps = [
    {
      id: '1001',
      name: 'acme-mall',
      status: 'ACTIVE',
      quota: { daily_bytes: 5 * 1024 ** 3, rate_bps: 2 * 1024 * 1024 },
      created_us: nowUs - 40 * 86400e6,
    },
    {
      id: '1002',
      name: 'acme-admin',
      status: 'ACTIVE',
      quota: { daily_bytes: null, rate_bps: null },
      created_us: nowUs - 120 * 86400e6,
    },
    {
      id: '1003',
      name: 'legacy-crm',
      status: 'DISABLED',
      quota: { daily_bytes: 1024 ** 3, rate_bps: null },
      created_us: nowUs - 200 * 86400e6,
    },
  ];

  // Application -> services it reports (mirrors the Catalog service table).
  const appServices = new Map([
    ['1001', ['gateway', 'order-svc', 'pay-svc', 'user-svc', 'inventory-svc']],
    ['1002', ['notification-svc', 'report-svc']],
    ['1003', ['search-svc']],
  ]);

  const keys = [
    {
      id: 'key-7f3a',
      app_id: '1001',
      prefix: 'gl_prod_7f3a',
      status: 'ACTIVE',
      created_us: nowUs - 30 * 86400e6,
      last_used_us: nowUs - 2 * 60e6,
    },
    {
      id: 'key-91bc',
      app_id: '1001',
      prefix: 'gl_prod_91bc',
      status: 'ACTIVE',
      created_us: nowUs - 10 * 86400e6,
      last_used_us: nowUs - 9 * 60e6,
    },
    {
      id: 'key-2de0',
      app_id: '1002',
      prefix: 'gl_prod_2de0',
      status: 'ACTIVE',
      created_us: nowUs - 60 * 86400e6,
      last_used_us: nowUs - 30 * 60e6,
    },
    {
      id: 'key-55aa',
      app_id: '1003',
      prefix: 'gl_prod_55aa',
      status: 'REVOKED',
      created_us: nowUs - 190 * 86400e6,
      revoked_us: nowUs - 5 * 86400e6,
    },
  ];

  const samplingRules = new Map([
    [
      '1001',
      [
        {
          id: 'rule-1',
          priority: 10,
          service: 'search-svc',
          level_range: { min: 'DEBUG', max: 'WARN' },
          action: 'SAMPLE',
          ratio_ppm: 100_000,
        },
        {
          id: 'rule-2',
          priority: 20,
          level_range: { min: 'DEBUG', max: 'INFO' },
          action: 'DROP',
        },
        {
          id: 'rule-3',
          priority: 30,
          level_range: { min: 'WARN', max: 'FATAL' },
          action: 'KEEP',
        },
      ],
    ],
    ['1002', []],
    [
      '1003',
      [
        {
          id: 'rule-4',
          priority: 10,
          level_range: { min: 'DEBUG', max: 'WARN' },
          action: 'SAMPLE',
          ratio_ppm: 10_000,
        },
      ],
    ],
  ]);

  const retentionPolicies = [
    { id: 'rp-global', scope: {}, hot_days: 15, cold_days: 180, hot_min_level: 'WARN' },
    {
      id: 'rp-app-1001',
      scope: { app_id: '1001' },
      hot_days: 30,
      cold_days: 90,
      hot_min_level: 'INFO',
    },
    {
      id: 'rp-service-report',
      scope: { service: 'report-svc' },
      hot_days: 7,
      cold_days: 60,
      hot_min_level: 'WARN',
    },
  ];

  return {
    nowUs,
    services,
    instancesByService,
    serviceByName,
    logs,
    logsById,
    traces,
    tracesById,
    usageByService,
    apps,
    appServices,
    keys,
    samplingRules,
    retentionPolicies,
  };
}
