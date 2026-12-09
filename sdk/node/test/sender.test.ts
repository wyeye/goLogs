import { afterEach, describe, expect, it } from 'vitest';

import { GologClient } from '../src/client.js';
import type { GologOptions } from '../src/config.js';
import { resolveConfig } from '../src/config.js';
import type { Hooks } from '../src/sender.js';
import { makeContext, runWithContext } from '../src/trace.js';
import { type StubPoster, sleep, stubPoster, waitFor } from './helpers.js';

const clients: GologClient[] = [];

function make(options: GologOptions, poster: StubPoster, hooks: Hooks = {}): GologClient {
  const config = resolveConfig(
    { endpoint: 'http://127.0.0.1:1', apiKey: 'gl_test_x', service: 'svc', instance: 'i-1', ...options },
    {},
  );
  const client = new GologClient(config, { monitorIntervalMs: 0, backoffBaseMs: 5, maxBackoffMs: 50, ...hooks }, poster);
  clients.push(client);
  return client;
}

afterEach(async () => {
  await Promise.all(clients.splice(0).map((c) => c.close(50)));
});

const rec = (msg: string, level = 'INFO') => ({ ts_us: Date.now() * 1000, level, msg });

describe('batching', () => {
  it('sends full batches immediately and the rest on flush', async () => {
    const poster = stubPoster();
    const client = make({ batchMaxRecords: 3, flushIntervalMs: 60_000 }, poster);
    for (let i = 0; i < 7; i++) client.emitLog(rec(`m${i}`));
    await waitFor(() => poster.calls.length === 2);
    expect(poster.calls.map((c) => c.body.logs.length)).toEqual([3, 3]);
    expect(await client.flush(1000)).toBe(true);
    expect(poster.calls.map((c) => c.body.logs.length)).toEqual([3, 3, 1]);
    expect(poster.calls[0]!.path).toBe('/api/v1/ingest/logs');
    expect(poster.calls[0]!.body.resource).toMatchObject({ service: 'svc', instance: 'i-1', lang: 'node' });
    expect(poster.calls[0]!.body.batch_id).toBe(poster.calls[0]!.batchId);
    expect(new Set(poster.calls.map((c) => c.batchId)).size).toBe(3);
    const s = client.stats();
    expect(s).toMatchObject({ enqueued: 7, sent_batches: 3, sent_records: 7, queued: 0 });
  });

  it('sends a partial batch after the flush interval', async () => {
    const poster = stubPoster();
    const client = make({ flushIntervalMs: 30 }, poster);
    const t0 = Date.now();
    client.emitLog(rec('only one'));
    expect(poster.calls).toHaveLength(0);
    await waitFor(() => poster.calls.length === 1);
    expect(Date.now() - t0).toBeGreaterThanOrEqual(25);
    expect(poster.calls[0]!.body.logs[0].msg).toBe('only one');
  });

  it('splits by byte size', async () => {
    const poster = stubPoster();
    const client = make({ batchMaxBytes: 400, flushIntervalMs: 60_000 }, poster);
    for (let i = 0; i < 6; i++) client.emitLog(rec('x'.repeat(100)));
    await client.flush(1000);
    expect(poster.calls.length).toBeGreaterThanOrEqual(2);
    expect(poster.calls.reduce((n, c) => n + c.body.logs.length, 0)).toBe(6);
  });

  it('keeps logs and spans on their own endpoints', async () => {
    const poster = stubPoster();
    const client = make({ flushIntervalMs: 60_000 }, poster);
    client.emitLog(rec('log'));
    client.withSpan('op', () => undefined);
    await client.flush(1000);
    const paths = poster.calls.map((c) => c.path).sort();
    expect(paths).toEqual(['/api/v1/ingest/logs', '/api/v1/ingest/spans']);
    const span = poster.calls.find((c) => c.path.endsWith('/spans'))!.body.spans[0];
    expect(span).toMatchObject({ name: 'op', kind: 'INTERNAL' });
  });
});

describe('queue', () => {
  it('drops INFO when full but lets WARN use the reserve', async () => {
    const poster = stubPoster();
    const client = make({ queueSize: 10, flushIntervalMs: 60_000, batchMaxRecords: 1000 }, poster);
    for (let i = 0; i < 10; i++) expect(client.emitLog(rec(`i${i}`))).toBe(true);
    expect(client.emitLog(rec('dropped'))).toBe(false);
    expect(client.emitLog(rec('reserved', 'WARN'))).toBe(true); // reserve = 1
    expect(client.emitLog(rec('no room', 'WARN'))).toBe(false);
    expect(client.stats()).toMatchObject({ enqueued: 11, dropped_queue: 2 });
  });

  it('reports the drop count on the next WARN record', async () => {
    const poster = stubPoster();
    const client = make({ queueSize: 2, flushIntervalMs: 60_000, batchMaxRecords: 1000 }, poster);
    client.emitLog(rec('a'));
    client.emitLog(rec('b'));
    client.emitLog(rec('c')); // dropped
    await client.flush(1000);
    client.emitLog({ ...rec('after', 'WARN'), fields: { k: 1 } });
    await client.flush(1000);
    const last = poster.calls.at(-1)!.body.logs[0];
    expect(last.fields).toEqual({ dropped: 1, k: 1 });
    // The marker is consumed.
    client.emitLog(rec('again', 'WARN'));
    await client.flush(1000);
    expect(poster.calls.at(-1)!.body.logs[0].fields).toBeUndefined();
  });

  it('filters by minLevel and honours enabled=false', async () => {
    const poster = stubPoster();
    const client = make({ minLevel: 'WARN', flushIntervalMs: 60_000 }, poster);
    expect(client.emitLog(rec('quiet', 'INFO'))).toBe(false);
    expect(client.emitLog(rec('loud', 'ERROR'))).toBe(true);
    const off = make({ enabled: false }, poster);
    expect(off.emitLog(rec('x', 'FATAL'))).toBe(false);
    expect(off.stats().enqueued).toBe(0);
  });
});

describe('status handling', () => {
  it('retries 5xx with the same batch id until success', async () => {
    const poster = stubPoster([{ status: 500 }, { status: 503 }, { status: 202, ok: true }]);
    const client = make({ flushIntervalMs: 10 }, poster);
    client.emitLog(rec('retry me'));
    await waitFor(() => client.stats().sent_batches === 1);
    expect(poster.calls).toHaveLength(3);
    expect(new Set(poster.calls.map((c) => c.batchId)).size).toBe(1);
    expect(client.stats()).toMatchObject({ retry_count: 2, dropped_retry: 0 });
  });

  it('retries network errors', async () => {
    const poster = stubPoster([{ error: 'ECONNREFUSED' }, { status: 202, ok: true }]);
    const client = make({ flushIntervalMs: 10 }, poster);
    client.emitLog(rec('x'));
    await waitFor(() => client.stats().sent_batches === 1);
    expect(client.stats().retry_count).toBe(1);
  });

  it('honours Retry-After on 429', async () => {
    const poster = stubPoster([{ status: 429, retryAfter: 0.12 }, { status: 202, ok: true }]);
    const client = make({ flushIntervalMs: 10 }, poster, { maxBackoffMs: 1000 });
    const t0 = Date.now();
    client.emitLog(rec('x'));
    await waitFor(() => client.stats().sent_batches === 1);
    expect(Date.now() - t0).toBeGreaterThanOrEqual(100);
  });

  it('drops 400 and other 4xx without retrying', async () => {
    for (const status of [400, 404, 422]) {
      const poster = stubPoster([{ status }]);
      const client = make({ flushIntervalMs: 5 }, poster);
      client.emitLog(rec('bad'));
      await waitFor(() => client.stats().dropped_rejected === 1);
      await sleep(40);
      expect(poster.calls).toHaveLength(1);
      expect(client.stats().retry_count).toBe(0);
    }
  });

  it('counts records the Collector rejected inside a 202', async () => {
    const poster = stubPoster([{ status: 202, ok: true, rejected: 2 }]);
    const client = make({ flushIntervalMs: 5 }, poster);
    client.emitLog(rec('x'));
    await waitFor(() => client.stats().sent_batches === 1);
    expect(client.stats().dropped_rejected).toBe(2);
    expect(client.stats().last_error).toContain('rejected');
  });

  it('pauses after 401 and resumes', async () => {
    const poster = stubPoster([{ status: 401, reason: 'bad key' }, { status: 202, ok: true }]);
    const client = make({ flushIntervalMs: 5 }, poster, { authPauseMs: 120 });
    client.emitLog(rec('first'));
    await waitFor(() => client.stats().dropped_rejected === 1);
    client.emitLog(rec('second'));
    await sleep(60);
    expect(poster.calls).toHaveLength(1); // paused
    await waitFor(() => poster.calls.length === 2, 1000);
    expect(poster.calls[1]!.body.logs[0].msg).toBe('second');
    expect(client.stats().last_error).toContain('paused');
  });

  it('splits a 413 batch in two', async () => {
    const poster = stubPoster([{ status: 413 }, { status: 202, ok: true }]);
    const client = make({ batchMaxRecords: 4, flushIntervalMs: 60_000 }, poster);
    for (let i = 0; i < 4; i++) client.emitLog(rec(`m${i}`));
    await waitFor(() => client.stats().sent_batches === 2);
    expect(poster.calls.map((c) => c.body.logs.length)).toEqual([4, 2, 2]);
    expect(new Set(poster.calls.map((c) => c.batchId)).size).toBe(3);
  });

  it('drops a single record the Collector finds too large', async () => {
    const poster = stubPoster([{ status: 413 }]);
    const client = make({ batchMaxRecords: 1, flushIntervalMs: 60_000 }, poster);
    client.emitLog(rec('huge'));
    await waitFor(() => client.stats().dropped_rejected === 1);
    expect(poster.calls).toHaveLength(1);
  });

  it('gives up after maxRetries', async () => {
    const poster = stubPoster([{ status: 500 }]);
    const client = make({ flushIntervalMs: 5, maxRetries: 2 }, poster);
    client.emitLog(rec('x'));
    await waitFor(() => client.stats().dropped_retry === 1);
    expect(poster.calls).toHaveLength(3); // first try + 2 retries
    expect(client.stats().last_error).toContain('after 2 retries');
  });

  it('gives up when the retry window is exhausted', async () => {
    const poster = stubPoster([{ status: 500 }]);
    const client = make({ flushIntervalMs: 5, maxRetries: 50, maxRetryAgeMs: 60 }, poster);
    client.emitLog(rec('x'));
    await waitFor(() => client.stats().dropped_retry === 1);
    expect(client.stats().last_error).toMatch(/older than|exceeds max retry age/);
  });
});

describe('lifecycle', () => {
  it('flush resolves false when the transport hangs', async () => {
    const poster = stubPoster();
    poster.post = () => new Promise(() => undefined);
    const client = make({ flushIntervalMs: 5 }, poster);
    client.emitLog(rec('x'));
    expect(await client.flush(40)).toBe(false);
  });

  it('flush gives pending retries one forced attempt without waiting for backoff', async () => {
    const poster = stubPoster([{ status: 500 }, { status: 202, ok: true }]);
    const client = make({ flushIntervalMs: 5 }, poster, { backoffBaseMs: 60_000, maxBackoffMs: 60_000 });
    client.emitLog(rec('x'));
    await waitFor(() => poster.calls.length === 1);
    client.emitLog(rec('y'));
    expect(await client.flush(1000)).toBe(true);
    // y was sent; the failed batch was retried once by the forced round.
    expect(poster.calls.length).toBeGreaterThanOrEqual(3);
  });

  it('close drains the queue, then drops new records', async () => {
    const poster = stubPoster();
    const client = make({ flushIntervalMs: 60_000 }, poster);
    for (let i = 0; i < 5; i++) client.emitLog(rec(`m${i}`));
    expect(await client.close(1000)).toBe(true);
    expect(poster.calls.reduce((n, c) => n + c.body.logs.length, 0)).toBe(5);
    expect(poster.closed).toBe(true);
    expect(client.emitLog(rec('late'))).toBe(false);
    expect(client.closed).toBe(true);
    expect(await client.close(10)).toBe(true); // idempotent
  });

  it('close terminates against a broken collector', async () => {
    const poster = stubPoster([{ status: 500 }]);
    const client = make({ flushIntervalMs: 5 }, poster);
    client.emitLog(rec('x'));
    const t0 = Date.now();
    await client.close(1000);
    expect(Date.now() - t0).toBeLessThan(500);
    expect(client.stats().dropped_retry).toBeGreaterThanOrEqual(0);
  });

  it('close abandons at the deadline when the transport hangs', async () => {
    const poster = stubPoster();
    poster.post = () => new Promise(() => undefined);
    const client = make({ flushIntervalMs: 5 }, poster);
    client.emitLog(rec('x'));
    client.emitLog(rec('y'));
    await sleep(20);
    const t0 = Date.now();
    const drained = await client.close(60);
    expect(Date.now() - t0).toBeLessThan(400);
    expect(drained).toBe(false);
  });
});

describe('emission', () => {
  it('attaches the current trace context', async () => {
    const poster = stubPoster();
    const client = make({ flushIntervalMs: 60_000 }, poster);
    const ctx = makeContext('4bf92f3577b34da6a3ce929d0e0e4736', '00f067aa0ba902b7');
    runWithContext(ctx, () => client.info('in context'));
    client.info('outside');
    await client.flush(1000);
    const [inCtx, outside] = poster.calls[0]!.body.logs;
    expect(inCtx).toMatchObject({ trace_id: ctx.traceId, span_id: ctx.spanId });
    expect(outside.trace_id).toBeUndefined();
  });

  it('direct API extracts errors and captures the caller for WARN+', async () => {
    const poster = stubPoster();
    const client = make({ flushIntervalMs: 60_000, minLevel: 'DEBUG' }, poster);
    client.debug('d');
    client.error('failed', { err: new RangeError('boom'), orderId: 7, password: 'hunter2' });
    await client.flush(1000);
    const [dbg, err] = poster.calls[0]!.body.logs;
    expect(dbg.caller).toBeUndefined();
    expect(err).toMatchObject({ level: 'ERROR', msg: 'failed', fields: { orderId: 7, password: '***' } });
    expect(err.error).toMatchObject({ type: 'RangeError', message: 'boom' });
    expect(err.error.stack).toContain('RangeError');
    expect(err.caller).toMatch(/^sender\.test\.ts:\d+$/);
  });

  it('never throws on hostile input', () => {
    const client = make({ flushIntervalMs: 60_000 }, stubPoster());
    const hostile: Record<string, unknown> = {};
    Object.defineProperty(hostile, 'bomb', {
      enumerable: true,
      get() {
        throw new Error('getter exploded');
      },
    });
    expect(() => client.info('x', hostile)).not.toThrow();
    expect(() => client.emitLog({ ts_us: NaN, level: 'bogus' as never })).not.toThrow();
    expect(client.stats().internal_errors).toBeGreaterThan(0);
  });
});
