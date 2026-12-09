import { describe, expect, it } from 'vitest';

import { encodeLog, encodeSpan, normalizeLog } from '../src/encode.js';
import {
  MAX_FIELDS,
  MAX_FIELDS_BYTES,
  MAX_MSG_BYTES,
  MAX_STACK_BYTES,
  buildError,
  canonicalValue,
  compactJson,
  finalizeFields,
  sanitizeSurrogates,
  truncateMiddle,
  truncateUtf8,
} from '../src/fields.js';
import { canonicalLevel, canonicalNumeric } from '../src/level.js';

describe('truncation', () => {
  it('never splits a UTF-8 rune', () => {
    const text = '中'.repeat(100); // 3 bytes each
    const cut = truncateUtf8(text, 10);
    expect(Buffer.byteLength(cut)).toBeLessThanOrEqual(10);
    expect(cut).toBe('中中中');
    expect(truncateUtf8('😀😀', 5)).toBe('😀');
    expect(truncateUtf8('abc', 0)).toBe('');
    expect(truncateUtf8('abc', 3)).toBe('abc');
  });

  it('keeps head and tail of long stacks', () => {
    const stack = 'HEAD' + 'x'.repeat(100_000) + 'TAIL';
    const cut = truncateMiddle(stack, MAX_STACK_BYTES);
    expect(Buffer.byteLength(cut)).toBeLessThanOrEqual(MAX_STACK_BYTES);
    expect(cut.startsWith('HEAD')).toBe(true);
    expect(cut.endsWith('TAIL')).toBe(true);
    expect(cut).toContain('(truncated)');
  });

  it('replaces lone surrogates', () => {
    expect(sanitizeSurrogates('a\ud800b')).toBe('a\ufffdb');
    expect(sanitizeSurrogates('ok 😀')).toBe('ok 😀');
    const body = encodeLog({ ts_us: 1, level: 'INFO', msg: 'bad \udc00 text' }, []);
    expect(body).not.toMatch(/\\ud/i);
  });

  it('truncates msg to 32 KiB', () => {
    const rec = normalizeLog({ ts_us: 1, level: 'INFO', msg: 'm'.repeat(MAX_MSG_BYTES + 10) }, []);
    expect(Buffer.byteLength(rec.msg as string)).toBe(MAX_MSG_BYTES);
  });
});

describe('fields', () => {
  it('masks keys case-insensitively, including dotted suffixes', () => {
    const out = finalizeFields({ Password: 'p', 'http.authorization': 'a', user: 'u', tokens: 't' }, ['password', 'authorization', 'token']);
    expect(out).toEqual({ Password: '***', 'http.authorization': '***', user: 'u', tokens: 't' });
  });

  it('keeps scalar types and stringifies nested values', () => {
    const out = finalizeFields({ n: 1, f: 1.5, b: true, z: null, s: 'x', o: { a: 1 }, a: [1, 'x'], d: new Date(0), big: 10n, nan: NaN });
    expect(out).toEqual({ n: 1, f: 1.5, b: true, z: null, s: 'x', o: '{"a":1}', a: '[1,"x"]', d: '1970-01-01T00:00:00.000Z', big: '10', nan: 'NaN' });
  });

  it('treats prototype-looking keys as plain data', () => {
    const evil = JSON.parse('{"__proto__": "p", "constructor": "c", "toString": "t", "hasOwnProperty": 1}');
    const out = finalizeFields(evil);
    expect(Object.keys(out).sort()).toEqual(['__proto__', 'constructor', 'hasOwnProperty', 'toString']);
    expect(JSON.stringify(out)).toBe('{"__proto__":"p","constructor":"c","toString":"t","hasOwnProperty":1}');
    // ...and cannot be used to dodge the 64 field limit.
    const many: Record<string, unknown> = { constructor: 0 };
    for (let i = 0; i < 80; i++) many['k' + i] = i;
    expect(Object.keys(finalizeFields(many))).toHaveLength(MAX_FIELDS);
  });

  it('skips undefined values and over-long keys', () => {
    const out = finalizeFields({ keep: 1, gone: undefined, ['k'.repeat(65)]: 'x' });
    expect(out).toEqual({ keep: 1 });
  });

  it('limits count and total size', () => {
    const many: Record<string, number> = {};
    for (let i = 0; i < 100; i++) many[`k${i}`] = i;
    expect(Object.keys(finalizeFields(many))).toHaveLength(MAX_FIELDS);
    const big: Record<string, string> = {};
    for (let i = 0; i < 20; i++) big[`k${i}`] = 'v'.repeat(2000);
    const out = finalizeFields(big);
    expect(Buffer.byteLength(JSON.stringify(out))).toBeLessThan(MAX_FIELDS_BYTES + 200);
    expect(Object.keys(out).length).toBeLessThan(20);
  });

  it('never throws on circular structures', () => {
    const a: Record<string, unknown> = { name: 'a' };
    a.self = a;
    expect(compactJson(a)).toBe('{"name":"a","self":"[Circular]"}');
    const shared = { x: 1 };
    expect(compactJson({ l: shared, r: shared })).toBe('{"l":{"x":1},"r":{"x":1}}');
    expect(canonicalValue(a)).toContain('[Circular]');
    const m = new Map<string, unknown>();
    m.set('me', m);
    expect(() => canonicalValue(m)).not.toThrow();
  });

  it('renders Map, Set, Error, symbols and functions', () => {
    expect(canonicalValue(new Map([['a', 1]]))).toBe('{"a":1}');
    expect(canonicalValue(new Set([1, 2]))).toBe('[1,2]');
    expect(canonicalValue(new Error('boom'))).toBe('Error: boom');
    expect(canonicalValue(Symbol('s'))).toBe('Symbol(s)');
    expect(canonicalValue(Buffer.from('hi'))).toBe('hi');
  });
});

describe('errors', () => {
  it('captures type, message, stack and the cause chain', () => {
    class DbError extends Error {}
    const err = new DbError('query timed out', { cause: new Error('socket closed') });
    const info = buildError(err)!;
    expect(info.type).toBe('DbError');
    expect(info.message).toBe('query timed out');
    expect(info.stack).toContain('query timed out');
    expect(info.stack).toContain('Caused by: Error: socket closed');
  });

  it('handles thrown non-errors', () => {
    expect(buildError('oops')).toEqual({ type: 'string', message: 'oops' });
    expect(buildError({ message: 'm', code: 'E1' })).toMatchObject({ type: 'E1', message: 'm' });
    expect(buildError(undefined)).toBeUndefined();
    expect(buildError(42)).toEqual({ type: 'number', message: '42' });
  });

  it('survives a cause cycle', () => {
    const a = new Error('a');
    const b = new Error('b', { cause: a });
    (a as { cause?: unknown }).cause = b;
    expect(() => buildError(a)).not.toThrow();
  });
});

describe('levels', () => {
  it('maps names, aliases and numbers', () => {
    expect(canonicalLevel('warning')).toBe('WARN');
    expect(canonicalLevel('TRACE')).toBe('DEBUG');
    expect(canonicalLevel('critical')).toBe('FATAL');
    expect(canonicalLevel(25)).toBe('INFO');
    expect(canonicalLevel(100)).toBe('FATAL');
    expect(canonicalNumeric('30')).toBe(30);
    expect(() => canonicalLevel('nope')).toThrow(TypeError);
    expect(() => canonicalLevel('')).toThrow(TypeError);
  });
});

describe('span normalization', () => {
  it('rejects invalid ids and clamps durations', () => {
    expect(() => encodeSpan({ trace_id: 'x', span_id: 'y', start_us: 1, duration_us: 1 }, [])).toThrow();
    const rec = JSON.parse(
      encodeSpan({ trace_id: '4bf92f3577b34da6a3ce929d0e0e4736', span_id: '00f067aa0ba902b7', name: 'n', start_us: 5, duration_us: -9, kind: 'bogus', status: 'weird' }, []),
    );
    expect(rec).toMatchObject({ duration_us: 0, kind: 'INTERNAL' });
    expect(rec.status).toBeUndefined();
  });
});
