import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { GologClient } from '../src/client.js';
import { HttpTransport, parseRetryAfter } from '../src/transport.js';
import { type TestServer, startServer, waitFor } from './helpers.js';

let server: TestServer;
beforeEach(async () => {
  server = await startServer();
});
afterEach(async () => {
  await server.close();
});

const BODY = '{"v":1,"batch_id":"B1","resource":{"service":"s","instance":"i"},"logs":[]}';

describe('HttpTransport', () => {
  it('posts gzip bodies with the protocol headers', async () => {
    const transport = new HttpTransport(server.url, 'gl_test_key', 'gzip');
    const result = await transport.post('/api/v1/ingest/logs', BODY, 'B1', 2000);
    transport.close();
    expect(result).toMatchObject({ status: 202, ok: true, rejected: 0 });
    const req = server.received[0]!;
    expect(req.path).toBe('/api/v1/ingest/logs');
    expect(req.headers.authorization).toBe('Bearer gl_test_key');
    expect(req.headers['content-type']).toBe('application/json; charset=utf-8');
    expect(req.headers['content-encoding']).toBe('gzip');
    expect(req.headers['x-golog-batch-id']).toBe('B1');
    expect(String(req.headers['user-agent'])).toMatch(/^golog-node\//);
    expect(req.body.batch_id).toBe('B1');
  });

  it('supports uncompressed bodies and a base path', async () => {
    const transport = new HttpTransport(server.url + '/gologs/', 'k', 'none');
    await transport.post('/api/v1/ingest/spans', BODY, 'B1', 2000);
    transport.close();
    expect(server.received[0]!.path).toBe('/gologs/api/v1/ingest/spans');
    expect(server.received[0]!.headers['content-encoding']).toBeUndefined();
    expect(server.received[0]!.rawBody.toString()).toBe(BODY);
  });

  it('reads rejected counts, reasons and Retry-After', async () => {
    const transport = new HttpTransport(server.url, 'k');
    server.respond(() => ({ status: 202, body: { accepted: 1, dropped: 0, rejected: [{ index: 0, reason: 'invalid_level' }] } }));
    expect((await transport.post('/p', BODY, 'B', 2000)).rejected).toBe(1);

    server.respond(() => ({ status: 429, headers: { 'Retry-After': '7', 'X-Golog-Reason': 'quota' } }));
    expect(await transport.post('/p', BODY, 'B', 2000)).toMatchObject({ status: 429, ok: false, retryAfter: 7, reason: 'quota' });

    server.respond(() => ({ status: 400, body: { error: { code: 'INVALID_JSON', message: 'nope' } } }));
    expect(await transport.post('/p', BODY, 'B', 2000)).toMatchObject({ status: 400, reason: 'INVALID_JSON nope' });
    transport.close();
  });

  it('reports network errors and timeouts as results, never throwing', async () => {
    const dead = new HttpTransport('http://127.0.0.1:1', 'k');
    const refused = await dead.post('/p', BODY, 'B', 2000);
    dead.close();
    expect(refused.ok).toBe(false);
    expect(refused.status).toBe(0);
    expect(refused.error).toBeTruthy();

    const transport = new HttpTransport(server.url, 'k');
    server.respond(() => ({ status: 202 }));
    const slow = new Promise<void>(() => undefined);
    void slow;
    // Abort: an already-aborted signal short-circuits.
    const ctl = new AbortController();
    ctl.abort();
    expect((await transport.post('/p', BODY, 'B', 2000, ctl.signal)).error).toBe('aborted');
    transport.close();
  });

  it('times out a server that never answers', async () => {
    const { createServer } = await import('node:http');
    const hang = createServer(() => undefined);
    await new Promise<void>((r) => hang.listen(0, '127.0.0.1', r));
    const port = (hang.address() as { port: number }).port;
    const transport = new HttpTransport(`http://127.0.0.1:${port}`, 'k');
    const t0 = Date.now();
    const result = await transport.post('/p', BODY, 'B', 80);
    transport.close();
    hang.closeAllConnections();
    hang.close();
    expect(result.error).toMatch(/timeout/);
    expect(Date.now() - t0).toBeLessThan(1000);
  });

  it('retries once when a reused kept-alive socket was already closed by the server', async () => {
    const { createServer } = await import('node:http');
    let requests = 0;
    const flaky = createServer((req, res) => {
      requests++;
      req.resume();
      req.on('end', () => {
        // 2nd request: the server "had already closed" this idle socket.
        if (requests === 2) req.socket.destroy();
        else res.writeHead(202, { 'Content-Type': 'application/json' }).end('{"accepted":1}');
      });
    });
    await new Promise<void>((r) => flaky.listen(0, '127.0.0.1', r));
    const port = (flaky.address() as { port: number }).port;
    const transport = new HttpTransport(`http://127.0.0.1:${port}`, 'k');
    expect((await transport.post('/p', BODY, 'B1', 2000)).ok).toBe(true);
    const second = await transport.post('/p', BODY, 'B2', 2000);
    transport.close();
    flaky.closeAllConnections();
    flaky.close();
    expect(second.ok).toBe(true);
    expect(requests).toBe(3);
  });
});

describe('parseRetryAfter', () => {
  it('parses seconds and HTTP dates', () => {
    expect(parseRetryAfter('3')).toBe(3);
    expect(parseRetryAfter('')).toBe(0);
    expect(parseRetryAfter(undefined)).toBe(0);
    expect(parseRetryAfter('garbage')).toBe(0);
    expect(parseRetryAfter('-5')).toBe(0);
    const future = new Date(Date.now() + 10_000).toUTCString();
    expect(parseRetryAfter(future)).toBeGreaterThan(5);
  });
});

describe('end to end against a real server', () => {
  it('delivers logs and spans with matching batch ids', async () => {
    const client = new GologClient({
      endpoint: server.url,
      apiKey: 'gl_test_key',
      service: 'e2e',
      instance: 'pod-9',
      version: '1.2.3',
      env: 'test',
      flushIntervalMs: 20,
    });
    await client.withSpan('work', async () => {
      client.warn('inside span', { n: 1 });
    });
    expect(await client.flush(2000)).toBe(true);
    await waitFor(() => server.received.length >= 2);
    await client.close(500);

    const logs = server.received.find((r) => r.path.endsWith('/logs'))!;
    const spans = server.received.find((r) => r.path.endsWith('/spans'))!;
    expect(logs.body.resource).toEqual({
      service: 'e2e',
      instance: 'pod-9',
      version: '1.2.3',
      env: 'test',
      host: expect.any(String),
      lang: 'node',
      sdk: expect.stringMatching(/^golog-node\//),
    });
    expect(logs.headers['x-golog-batch-id']).toBe(logs.body.batch_id);
    const span = spans.body.spans[0];
    expect(span).toMatchObject({ name: 'work', kind: 'INTERNAL' });
    expect(logs.body.logs[0]).toMatchObject({ level: 'WARN', msg: 'inside span', trace_id: span.trace_id, span_id: span.span_id, fields: { n: 1 } });
    expect(span.duration_us).toBeGreaterThanOrEqual(0);
  });
});
