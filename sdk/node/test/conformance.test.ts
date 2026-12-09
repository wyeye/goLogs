import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import { LOGS_PATH, PROTOCOL_VERSION, SPANS_PATH, encodeBodyFromRecords } from '../src/encode.js';
import type { LogRecord, SpanRecord } from '../src/encode.js';
import { canonicalLevel } from '../src/level.js';
import { formatTraceparent, parseTraceparent } from '../src/trace.js';

const vectors = JSON.parse(
  readFileSync(fileURLToPath(new URL('../../testdata/protocol/serialization.json', import.meta.url)), 'utf8'),
);

/** Apply the tolerant comparison of the vectors' omission_rules. */
function normalize(doc: any): any {
  for (const span of doc.spans ?? []) {
    span.status ??= 'UNSET';
    span.kind ??= 'INTERNAL';
  }
  return doc;
}

describe('protocol conformance vectors', () => {
  it('are found', () => {
    expect(vectors.cases.length).toBeGreaterThan(0);
  });

  for (const c of vectors.cases) {
    it(c.name, () => {
      const kind = c.kind === 'logs' ? 'log' : 'span';
      const body = encodeBodyFromRecords(kind, c.records as Array<LogRecord | SpanRecord>, c.batch_id, c.resource);
      const actual = normalize(JSON.parse(body));
      expect(actual).toEqual(normalize(JSON.parse(JSON.stringify(c.expected_body))));
      expect(actual.v).toBe(PROTOCOL_VERSION);
    });
  }

  it('uses the documented paths', () => {
    expect(LOGS_PATH).toBe('/api/v1/ingest/logs');
    expect(SPANS_PATH).toBe('/api/v1/ingest/spans');
  });

  it('maps framework levels like the other SDKs', () => {
    const { logback_log4j2, python_logging_numeric, go_slog_numeric } = vectors.level_mapping;
    for (const [from, to] of Object.entries<string>(logback_log4j2)) expect(canonicalLevel(from)).toBe(to);
    for (const [from, to] of Object.entries<string>(python_logging_numeric)) expect(canonicalLevel(Number(from))).toBe(to);
    for (const [from, to] of Object.entries<string>(go_slog_numeric)) {
      // slog levels are negative/small; the SDK maps the canonical scale, so shift like the Go SDK does.
      const n = Number(from);
      const shifted = n <= -1 ? 10 : n === 0 ? 20 : n <= 4 ? 30 : n <= 8 ? 40 : 50;
      expect(canonicalLevel(shifted)).toBe(to);
    }
  });

  it('parses valid and rejects invalid traceparent headers', () => {
    for (const v of vectors.traceparent.valid) {
      const ctx = parseTraceparent(v.header);
      expect(ctx).toMatchObject({ traceId: v.trace_id, spanId: v.span_id, sampled: v.sampled });
      expect(formatTraceparent(ctx!)).toBe(v.header);
    }
    for (const header of vectors.traceparent.invalid) expect(parseTraceparent(header)).toBeUndefined();
  });

  it('omits empty optional fields', () => {
    const doc = JSON.parse(
      encodeBodyFromRecords('log', [{ ts_us: 1, level: 'INFO', msg: '' }], 'b', { service: 's', instance: 'i', lang: '', sdk: '' }),
    );
    expect(doc.logs[0]).toEqual({ ts_us: 1, level: 'INFO', msg: '' });
    expect(doc.resource).toEqual({ service: 's', instance: 'i' });
  });

  it('serializes nested values as compact JSON strings', () => {
    const doc = JSON.parse(
      encodeBodyFromRecords('log', [{ ts_us: 1, level: 'WARN', msg: 'm', fields: { obj: { a: [1, 2] }, arr: [{ x: 1 }] } }], 'b', {
        service: 's',
        instance: 'i',
      }),
    );
    expect(doc.logs[0].fields).toEqual({ obj: '{"a":[1,2]}', arr: '[{"x":1}]' });
  });
});
