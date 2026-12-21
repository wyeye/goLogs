import { describe, expect, it } from 'vitest';
import type { Span } from '../api/types';
import { computeTicks, layoutWaterfall, serviceColor } from './waterfall';

const baseSpan: Span = {
  span_id: 'root',
  parent_span_id: '',
  service: 'gateway',
  instance: 'gw-1',
  name: 'root',
  kind: 'SERVER',
  start_us: 1_000_000,
  duration_us: 1000,
  self_us: 0,
  offset_us: 0,
  depth: 0,
  status: 'UNSET',
  attrs: {},
};

const span = (overrides: Partial<Span>): Span => ({ ...baseSpan, ...overrides });

describe('layoutWaterfall', () => {
  const spans: Span[] = [
    span({ span_id: 'root', name: 'root', start_us: 1000, duration_us: 1000 }),
    span({
      span_id: 'child',
      parent_span_id: 'root',
      name: 'child',
      start_us: 1200,
      duration_us: 100,
    }),
    span({
      span_id: 'grandchild',
      parent_span_id: 'child',
      name: 'grandchild',
      start_us: 1220,
      duration_us: 10,
      status: 'ERROR',
    }),
    span({ span_id: 'tiny', parent_span_id: 'root', name: 'tiny', start_us: 1500, duration_us: 1 }),
    span({
      span_id: 'orphan',
      parent_span_id: 'missing-parent',
      name: 'orphan',
      start_us: 1600,
      duration_us: 50,
    }),
  ];

  it('computes offsets, widths, depths and self-time-aware layout', () => {
    const layout = layoutWaterfall(spans, { widthPx: 800, minSpanPx: 2 });
    expect(layout.totalUs).toBe(1000);
    expect(layout.rows.map((row) => row.span.span_id)).toEqual([
      'root',
      'child',
      'grandchild',
      'tiny',
      'orphan',
    ]);
    const byId = new Map(layout.rows.map((row) => [row.span.span_id, row]));
    expect(byId.get('root')).toMatchObject({ depth: 0, leftPx: 0, widthPx: 800 });
    expect(byId.get('child')).toMatchObject({ depth: 1, leftPx: 160, widthPx: 80 });
    expect(byId.get('grandchild')).toMatchObject({ depth: 2, leftPx: 176, widthPx: 8, isError: true });
    // A 1µs span would be 0.8px wide: clamp to the minimum width.
    expect(byId.get('tiny')?.widthPx).toBe(2);
    // Missing parent => orphan root at depth 0.
    expect(byId.get('orphan')).toMatchObject({ depth: 0, orphan: true });
    expect(byId.get('child')?.orphan).toBe(false);
  });

  it('hides descendants of collapsed spans', () => {
    const layout = layoutWaterfall(spans, { collapsed: new Set(['root']) });
    // The orphan is a separate root, so it stays visible.
    expect(layout.rows.map((row) => row.span.span_id)).toEqual(['root', 'orphan']);
    expect(layout.hiddenCount).toBe(3);
    expect(layout.rows[0]?.collapsed).toBe(true);
  });

  it('produces axis ticks inside the trace duration', () => {
    const layout = layoutWaterfall(spans, { widthPx: 800 });
    expect(layout.ticks.length).toBeGreaterThan(1);
    expect(layout.ticks[0]?.offsetUs).toBe(0);
    for (const tick of layout.ticks) {
      expect(tick.offsetUs).toBeLessThanOrEqual(layout.totalUs);
      expect(tick.leftPx).toBeGreaterThanOrEqual(0);
      expect(tick.leftPx).toBeLessThanOrEqual(800);
    }
  });

  it('handles empty input', () => {
    const layout = layoutWaterfall([]);
    expect(layout.rows).toHaveLength(0);
    expect(layout.totalUs).toBeGreaterThan(0);
  });

  it('turns self-parents and cycles into deterministic orphan roots', () => {
    const cyclic: Span[] = [
      span({ span_id: 'self', parent_span_id: 'self', start_us: 1000, duration_us: 10 }),
      span({ span_id: 'a', parent_span_id: 'b', start_us: 1010, duration_us: 30 }),
      span({ span_id: 'b', parent_span_id: 'a', start_us: 1020, duration_us: 20 }),
      span({ span_id: 'child-of-a', parent_span_id: 'a', start_us: 1015, duration_us: 5 }),
      span({ span_id: 'normal', parent_span_id: '', start_us: 1005, duration_us: 40 }),
    ];
    const layout = layoutWaterfall(cyclic, { widthPx: 800 });
    const ids = layout.rows.map((row) => row.span.span_id);
    expect(new Set(ids).size).toBe(cyclic.length);
    expect(ids.sort()).toEqual(['a', 'b', 'child-of-a', 'normal', 'self']);

    const byId = new Map(layout.rows.map((row) => [row.span.span_id, row]));
    for (const id of ['self', 'a', 'b']) {
      expect(byId.get(id)).toMatchObject({ depth: 0, orphan: true });
    }
    expect(byId.get('child-of-a')).toMatchObject({ depth: 1, orphan: false });
    expect(byId.get('normal')?.orphan).toBe(false);
  });

  it('lays out very deep chains without overflowing the call stack', () => {
    const count = 12_000;
    const deep: Span[] = Array.from({ length: count }, (_, index) =>
      span({
        span_id: `s${index}`,
        parent_span_id: index === 0 ? '' : `s${index - 1}`,
        start_us: 1_000 + index,
        duration_us: 1,
      }),
    );
    const layout = layoutWaterfall(deep, { widthPx: 800 });
    expect(layout.rows).toHaveLength(count);
    expect(layout.rows[0]?.span.span_id).toBe('s0');
    expect(layout.rows[layout.rows.length - 1]?.span.span_id).toBe(`s${count - 1}`);
    expect(layout.rows[layout.rows.length - 1]?.depth).toBe(count - 1);
  });
});

describe('computeTicks', () => {
  it('chooses nice steps and at most the requested tick count', () => {
    const { stepUs, ticks } = computeTicks(1000, 6);
    expect(stepUs).toBe(200);
    expect(ticks).toEqual([0, 200, 400, 600, 800, 1000]);
    expect(computeTicks(5_000_000, 6).ticks.length).toBeLessThanOrEqual(7);
  });

  it('scales to hours/days and keeps long traces to a handful of ticks', () => {
    const dayUs = 24 * 3_600 * 1_000_000;
    for (const total of [30 * 60_000_000, 6 * 3_600 * 1_000_000, 7 * dayUs, 90 * dayUs]) {
      const { stepUs, ticks } = computeTicks(total, 6);
      expect(stepUs).toBeGreaterThan(60_000_000);
      expect(ticks.length).toBeLessThanOrEqual(12);
    }
    expect(computeTicks(7 * dayUs, 6).stepUs).toBe(2 * dayUs);
  });
});

describe('serviceColor', () => {
  it('is stable per service and varies across services', () => {
    expect(serviceColor('gateway')).toBe(serviceColor('gateway'));
    const colors = new Set(['gateway', 'order-svc', 'pay-svc', 'user-svc'].map(serviceColor));
    expect(colors.size).toBeGreaterThan(1);
  });

  it('lays out 50k spans without overflowing the argument stack', () => {
    const count = 50_000;
    const start = 1_000_000;
    const many: Span[] = [span({ span_id: 'root', start_us: start, duration_us: count })];
    for (let index = 0; index < count - 1; index += 1) {
      many.push(
        span({
          span_id: `s${index}`,
          parent_span_id: 'root',
          start_us: start + index,
          duration_us: 1,
        }),
      );
    }
    const layout = layoutWaterfall(many, { widthPx: 800 });
    expect(layout.rows).toHaveLength(count);
    expect(layout.totalUs).toBe(count);
  });
});
