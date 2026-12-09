import { describe, expect, it } from 'vitest';

import { sleep } from './helpers.js';
import { Span, startSpan, withSpan } from '../src/span.js';
import {
  currentContext,
  extract,
  formatTraceparent,
  inject,
  makeContext,
  newSpanId,
  newTraceId,
  parseTraceparent,
  runWithContext,
  sampledByRatio,
  validSpanId,
  validTraceId,
} from '../src/trace.js';
import { isValidBatchId, newBatchId } from '../src/ulid.js';

describe('ids', () => {
  it('are lowercase hex of the right length and non-zero', () => {
    for (let i = 0; i < 50; i++) {
      expect(validTraceId(newTraceId())).toBe(true);
      expect(validSpanId(newSpanId())).toBe(true);
    }
  });

  it('ULIDs are 26 chars, sortable and monotonic within a millisecond', () => {
    const a = newBatchId(1_700_000_000_000);
    const b = newBatchId(1_700_000_000_000);
    const c = newBatchId(1_700_000_000_001);
    expect(isValidBatchId(a)).toBe(true);
    expect(a < b).toBe(true);
    expect(b < c).toBe(true);
  });
});

describe('traceparent', () => {
  it('extracts from node headers (arrays, case) and Headers', () => {
    const tp = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
    expect(extract({ traceparent: tp })?.traceId).toBe('4bf92f3577b34da6a3ce929d0e0e4736');
    expect(extract({ TraceParent: [tp] })?.sampled).toBe(true);
    expect(extract(new Headers({ traceparent: tp, tracestate: 'a=b' }))?.tracestate).toBe('a=b');
    expect(extract({})).toBeUndefined();
    expect(extract(undefined)).toBeUndefined();
  });

  it('joins repeated tracestate headers and rejects a repeated traceparent', () => {
    const tp = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
    expect(extract({ traceparent: tp, tracestate: ['a=1', 'b=2'] })?.tracestate).toBe('a=1,b=2');
    expect(extract({ traceparent: [tp, tp] })).toBeUndefined();
  });

  it('accepts a higher version with trailing fields, rejects malformed ones', () => {
    expect(parseTraceparent('01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra')).toBeDefined();
    expect(parseTraceparent('00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra')).toBeUndefined();
    expect(parseTraceparent('01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01x')).toBeUndefined();
  });

  it('injects into plain objects and Headers, dropping a stale tracestate', () => {
    const ctx = makeContext('4bf92f3577b34da6a3ce929d0e0e4736', '00f067aa0ba902b7', false);
    const bag: Record<string, unknown> = { tracestate: 'stale=1' };
    inject(bag, ctx);
    expect(bag.traceparent).toBe(formatTraceparent(ctx));
    expect(bag.tracestate).toBeUndefined();
    const headers = new Headers();
    inject(headers, makeContext(ctx.traceId, ctx.spanId, true, 'k=v'));
    expect(headers.get('traceparent')).toMatch(/-01$/);
    expect(headers.get('tracestate')).toBe('k=v');
    const none: Record<string, unknown> = {};
    inject(none, undefined);
    expect(none).toEqual({});
  });

  it('samples deterministically by trace id', () => {
    const id = '0000000000000000ffffffffffffffff';
    expect(sampledByRatio(id, 1)).toBe(true);
    expect(sampledByRatio(id, 0)).toBe(false);
    expect(sampledByRatio('ffffffffffffffff0000000000000001', 0.5)).toBe(false);
    expect(sampledByRatio('00000000000000000000000000000001', 0.5)).toBe(true);
  });
});

describe('context propagation', () => {
  it('flows through awaits, timers and promises', async () => {
    const ctx = makeContext(newTraceId(), newSpanId());
    await runWithContext(ctx, async () => {
      expect(currentContext()).toBe(ctx);
      await sleep(5);
      expect(currentContext()).toBe(ctx);
      await Promise.all([sleep(1).then(() => currentContext()), new Promise((r) => setTimeout(() => r(currentContext()), 2))]).then((seen) => {
        expect(seen).toEqual([ctx, ctx]);
      });
    });
    expect(currentContext()).toBeUndefined();
  });

  it('keeps concurrent requests apart', async () => {
    const seen: string[] = [];
    await Promise.all(
      ['a', 'b', 'c'].map((tag) =>
        runWithContext(makeContext(newTraceId(), newSpanId(), true, tag), async () => {
          await sleep(Math.random() * 10);
          seen.push(currentContext()!.tracestate + '=' + tag);
        }),
      ),
    );
    expect(seen.sort()).toEqual(['a=a', 'b=b', 'c=c']);
  });
});

describe('spans', () => {
  it('nest through withSpan, including async work', async () => {
    let outer!: Span;
    let inner!: Span;
    await withSpan('outer', async (s) => {
      outer = s;
      await sleep(2);
      inner = startSpan('inner');
      expect(currentContext()?.spanId).toBe(outer.spanId);
      inner.end();
    });
    expect(inner.traceId).toBe(outer.traceId);
    expect(inner.parentSpanId).toBe(outer.spanId);
    expect(outer.parentSpanId).toBe('');
    expect(outer.ended && inner.ended).toBe(true);
  });

  it('records exceptions and rethrows (sync and async)', async () => {
    let span!: Span;
    expect(() =>
      withSpan('boom', (s) => {
        span = s;
        throw new TypeError('bad');
      }),
    ).toThrow('bad');
    expect(span.status).toBe('ERROR');
    expect(span.hasAttribute('error.type')).toBe(true);
    await expect(
      withSpan('boom2', async (s) => {
        span = s;
        throw new Error('async bad');
      }),
    ).rejects.toThrow('async bad');
    expect(span.status).toBe('ERROR');
    expect(span.ended).toBe(true);
  });

  it('null parent starts a new root trace; end is idempotent', () => {
    const root = startSpan('r', { parent: null });
    const child = withSpan('c', (s) => s, { parent: null });
    expect(child.traceId).not.toBe(root.traceId);
    root.end();
    root.end();
    root.setAttribute('late', 1);
    expect(root.hasAttribute('late')).toBe(false);
  });

  it('follows the sampling decision of the parent', () => {
    const parent = makeContext(newTraceId(), newSpanId(), false);
    expect(startSpan('x', { parent }).sampled).toBe(false);
  });
});
