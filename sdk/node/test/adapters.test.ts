import { createServer, request as httpRequest, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

import Fastify from 'fastify';
import pino from 'pino';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { GologClient } from '../src/client.js';
import { gologFastify } from '../src/fastify.js';
import { instrumentFetch, peerAttributes, sanitizeMessage, uninstrumentFetch, wrapFetch } from '../src/fetch.js';
import { gologMiddleware } from '../src/http.js';
import { createPinoStream, pinoLineToRecord, pinoMixin } from '../src/pino.js';
import { setClient } from '../src/registry.js';
import { withSpan } from '../src/span.js';
import { type TestServer, startServer } from './helpers.js';

let collector: TestServer;
let client: GologClient;

beforeEach(async () => {
  collector = await startServer();
  client = new GologClient({ endpoint: collector.url, apiKey: 'gl_test_key', service: 'adapter-test', flushIntervalMs: 20, minLevel: 'DEBUG' });
  setClient(client);
});

afterEach(async () => {
  uninstrumentFetch();
  setClient(undefined);
  await client.close(500);
  await collector.close();
});

/** Everything the collector received so far, flattened. */
async function drain(): Promise<{ logs: any[]; spans: any[] }> {
  await client.flush(2000);
  const logs: any[] = [];
  const spans: any[] = [];
  for (const r of collector.received) {
    if (!r.path.startsWith('/api/v1/ingest/')) continue;
    if (r.path.endsWith('/logs')) logs.push(...r.body.logs);
    else spans.push(...r.body.spans);
  }
  return { logs, spans };
}

describe('pino', () => {
  it('reports levels, fields, errors and the active trace context', async () => {
    const logger = pino({ level: 'debug', name: 'orders', mixin: pinoMixin }, createPinoStream());
    let traceId = '';
    await withSpan('op', async (span) => {
      traceId = span.traceId;
      logger.info({ orderId: 1, nested: { a: 1 }, password: 'x' }, 'created');
      logger.error({ err: new TypeError('bad input') }, 'failed');
    });
    logger.warn('outside');
    logger.trace('too quiet'); // below the pino level: never written
    const { logs } = await drain();

    const created = logs.find((l) => l.msg === 'created');
    expect(created).toMatchObject({ level: 'INFO', logger: 'orders', trace_id: traceId, fields: { orderId: 1, nested: '{"a":1}', password: '***' } });
    expect(created.fields.hostname).toBeUndefined();
    expect(created.fields.pid).toBeUndefined();
    const failed = logs.find((l) => l.msg === 'failed');
    expect(failed).toMatchObject({ level: 'ERROR', error: { type: 'TypeError', message: 'bad input' } });
    expect(failed.error.stack).toContain('bad input');
    expect(logs.find((l) => l.msg === 'outside')).toMatchObject({ level: 'WARN' });
    expect(logs.find((l) => l.msg === 'outside').trace_id).toBeUndefined();
    expect(logs.find((l) => l.msg === 'too quiet')).toBeUndefined();
  });

  it('maps pino numeric levels', () => {
    const level = (n: number) => pinoLineToRecord({ level: n, time: 1, msg: 'x' }).level;
    expect([10, 20, 30, 40, 50, 60].map(level)).toEqual(['DEBUG', 'DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL']);
    // unixTime (whole seconds) must not land in 1970.
    expect(pinoLineToRecord({ level: 30, time: 1735689600, msg: 'x' }).ts_us).toBe(1735689600 * 1e6);
    expect(pinoLineToRecord({ level: 30, time: 1735689600123, msg: 'x' }).ts_us).toBe(1735689600123 * 1000);
    // A user field named `v` is data, not bunyan metadata.
    expect(pinoLineToRecord({ level: 30, time: 1, msg: 'x', v: 2 }).fields).toEqual({ v: 2 });
    expect(pinoLineToRecord({ level: 'warn', time: '2026-01-01T00:00:00.000Z', msg: 'x' })).toMatchObject({ level: 'WARN', ts_us: Date.parse('2026-01-01T00:00:00.000Z') * 1000 });
  });

  it('ignores non-JSON lines and never throws', () => {
    const stream = createPinoStream();
    expect(() => stream.write('not json\n')).not.toThrow();
    expect(() => stream.write('[1,2]\n{"level":30,"msg":"ok","time":1}\n\n')).not.toThrow();
    setClient(undefined);
    expect(() => createPinoStream().write('{"level":30}')).not.toThrow();
  });
});

describe('fastify', () => {
  it('traces requests, propagates context into handlers and hooks, and names spans by route', async () => {
    const app = Fastify({ logger: { level: 'debug', stream: createPinoStream() } });
    await app.register(gologFastify, { ignorePaths: ['/health'] });
    app.get('/orders/:id', async (request) => {
      request.log.info('handler log');
      return { id: (request.params as { id: string }).id };
    });
    app.get('/health', async () => 'ok');
    app.get('/boom', async () => {
      throw new Error('handler failed');
    });

    const inbound = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
    const res = await app.inject({ method: 'GET', url: '/orders/42?token=secret', headers: { traceparent: inbound } });
    expect(res.statusCode).toBe(200);
    expect(res.headers['x-trace-id']).toBe('4bf92f3577b34da6a3ce929d0e0e4736');
    const health = await app.inject({ method: 'GET', url: '/health' });
    expect(health.headers['x-trace-id']).toBeUndefined();
    const boom = await app.inject({ method: 'GET', url: '/boom' });
    expect(boom.statusCode).toBe(500);
    await app.close();

    const { logs, spans } = await drain();
    const span = spans.find((s) => s.name === 'GET /orders/:id');
    expect(span).toMatchObject({
      kind: 'SERVER',
      trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
      parent_span_id: '00f067aa0ba902b7',
      attrs: { 'http.method': 'GET', 'http.target': '/orders/42', 'http.route': '/orders/:id', 'http.status_code': 200 },
    });
    expect(JSON.stringify(span)).not.toContain('secret');
    const handlerLog = logs.find((l) => l.msg === 'handler log');
    expect(handlerLog).toMatchObject({ trace_id: span.trace_id, span_id: span.span_id });
    expect(spans.some((s) => s.attrs?.['http.target'] === '/health')).toBe(false);
    const failed = spans.find((s) => s.name === 'GET /boom');
    expect(failed).toMatchObject({ status: 'ERROR', attrs: { 'http.status_code': 500, 'error.message': 'handler failed' } });
  });

  it('keeps the context after request body parsing on a real socket', async () => {
    const app = Fastify({ logger: { level: 'debug', stream: createPinoStream() } });
    await app.register(gologFastify);
    app.post('/echo', async (request) => {
      request.log.info('after body');
      return request.body;
    });
    const address = await app.listen({ port: 0, host: '127.0.0.1' });
    const res = await fetch(`${address}/echo`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ a: 1 }) });
    expect(await res.json()).toEqual({ a: 1 });
    const traceId = res.headers.get('x-trace-id');
    await app.close();

    const { logs, spans } = await drain();
    const span = spans.find((s) => s.name === 'POST /echo')!;
    expect(span.trace_id).toBe(traceId);
    expect(logs.find((l) => l.msg === 'after body')).toMatchObject({ trace_id: traceId, span_id: span.span_id });
  });
});

describe('http middleware', () => {
  let server: Server;
  let base: string;

  afterEach(async () => {
    server?.closeAllConnections();
    await new Promise((r) => server?.close(r));
  });

  async function listen(handler: Parameters<typeof createServer>[1] & {}): Promise<void> {
    const mw = gologMiddleware({ ignorePaths: [/^\/health/] });
    server = createServer((req, res) => mw(req, res, () => handler!(req, res)));
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  }

  it('creates SERVER spans, honours traceparent and keeps context across body events', async () => {
    await listen((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        // A callback fired from a stream event: the context must still be ours.
        client.info('body done', { len: Buffer.concat(chunks).length });
        res.statusCode = 503;
        res.end('x');
      });
    });
    const traceparent = '00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-00';
    const res = await fetch(`${base}/api/items?apikey=hunter2`, { method: 'POST', body: 'payload', headers: { traceparent } });
    expect(res.status).toBe(503);
    expect(res.headers.get('x-trace-id')).toBe('a'.repeat(32));
    await fetch(`${base}/health`);

    const { logs, spans } = await drain();
    expect(spans).toHaveLength(1); // /health ignored
    const span = spans[0];
    // Unsampled parent (flags 00) but 5xx: still reported thanks to alwaysReportErrorSpans.
    expect(span).toMatchObject({ kind: 'SERVER', name: 'POST', status: 'ERROR', status_message: 'HTTP 503', parent_span_id: 'bbbbbbbbbbbbbbbb', attrs: { 'http.target': '/api/items', 'http.status_code': 503 } });
    expect(JSON.stringify(span)).not.toContain('hunter2');
    expect(logs.find((l) => l.msg === 'body done')).toMatchObject({ trace_id: span.trace_id, span_id: span.span_id, fields: { len: 7 } });
  });

  it('uses the Express route template when present', async () => {
    const mw = gologMiddleware();
    server = createServer((req, res) =>
      mw(req, res, () => {
        (req as any).baseUrl = '/v1';
        (req as any).route = { path: '/users/:id' };
        res.end('ok');
      }),
    );
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as AddressInfo).port;
    await new Promise<void>((resolve) => {
      httpRequest({ port, host: '127.0.0.1', path: '/v1/users/9' }, (res) => {
        res.resume();
        res.on('end', resolve);
      }).end();
    });
    const { spans } = await drain();
    expect(spans[0]).toMatchObject({ name: 'GET /v1/users/:id', attrs: { 'http.route': '/v1/users/:id' } });
  });
});

describe('fetch', () => {
  it('creates CLIENT spans and injects traceparent', async () => {
    const calls = wrapFetch(globalThis.fetch, { peerService: 'inventory' });
    let outerTrace = '';
    await withSpan('caller', async (span) => {
      outerTrace = span.traceId;
      const res = await calls(`${collector.url}/api/stock?token=s3cr3t`, { method: 'GET', headers: { 'x-a': '1' } });
      await res.text();
    });
    const downstream = collector.received.find((r) => r.path.startsWith('/api/stock'))!;
    const traceparent = String(downstream.headers.traceparent);
    expect(traceparent).toMatch(new RegExp(`^00-${outerTrace}-[0-9a-f]{16}-01$`));
    expect(downstream.headers['x-a']).toBe('1');

    collector.received.length = 0;
    const { spans } = await drain();
    const span = spans.find((s) => s.kind === 'CLIENT')!;
    expect(span).toMatchObject({
      name: 'GET /api/stock',
      trace_id: outerTrace,
      attrs: { 'http.method': 'GET', 'http.target': '/api/stock', 'http.status_code': 202, 'net.peer.name': '127.0.0.1', 'peer.service': 'inventory' },
    });
    expect(span.attrs['net.peer.port']).toBeGreaterThan(0);
    expect(traceparent).toContain(span.span_id);
    expect(JSON.stringify(span)).not.toContain('s3cr3t');
  });

  it('records failures with a scrubbed message and rethrows', async () => {
    const calls = wrapFetch();
    await expect(calls('http://127.0.0.1:1/never?token=SECRET&k=v')).rejects.toThrow();
    const { spans } = await drain();
    const span = spans.find((s) => s.kind === 'CLIENT')!;
    expect(span.status).toBe('ERROR');
    expect(JSON.stringify(span)).not.toContain('SECRET');
  });

  it('accepts URL and Request inputs and the global patch', async () => {
    const restore = instrumentFetch();
    expect(globalThis.fetch).not.toBe(undefined);
    await (await fetch(new URL(`${collector.url}/a`))).text();
    await (await fetch(new Request(`${collector.url}/b`, { method: 'POST', body: 'x' }))).text();
    restore();
    const { spans } = await drain();
    expect(spans.map((s) => s.name).sort()).toEqual(['GET /a', 'POST /b']);
    // The SDK's own delivery (node:http) never produced a span of its own.
    expect(spans.every((s) => s.kind === 'CLIENT')).toBe(true);
  });

  it('passes through untouched without a client', async () => {
    setClient(undefined);
    const res = await wrapFetch()(`${collector.url}/plain`);
    await res.text();
    expect(collector.received.at(-1)!.headers.traceparent).toBeUndefined();
  });

  it('scrubs URLs out of messages and derives peer attributes', () => {
    expect(sanitizeMessage('connect failed for https://u:pw@Host.example:8443/p/q?token=1#frag now')).toBe('connect failed for https://u@host.example:8443/p/q now');
    expect(sanitizeMessage('GET /p?token=SECRET failed')).toBe('GET /p failed');
    expect(peerAttributes('https://API.Example.com:8443/x?y=1')).toEqual({ 'net.peer.name': 'api.example.com', 'net.peer.port': 8443 });
    expect(peerAttributes('http://[2001:db8::1]/x')).toEqual({ 'net.peer.name': '2001:db8::1' });
    expect(peerAttributes('/relative')).toEqual({});
  });
});
