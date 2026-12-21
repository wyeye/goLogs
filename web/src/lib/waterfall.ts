// Pure waterfall layout math for the trace detail page.
//
// Spans arrive pre-ordered (preorder) with depth from the API, but we rebuild
// the tree from parent links anyway: it makes orphan handling and collapse
// behaviour exact and testable without a DOM.

import type { Span } from '../api/types';
import { formatDurationUs } from './time';

export const SERVICE_PALETTE = [
  '#2563eb',
  '#0d9488',
  '#7c3aed',
  '#ea580c',
  '#db2777',
  '#65a30d',
  '#0891b2',
  '#9333ea',
  '#b45309',
  '#4b5563',
];

/** Stable colour per service. */
export function serviceColor(service: string): string {
  let hash = 0;
  for (let i = 0; i < service.length; i++) {
    hash = (hash * 31 + service.charCodeAt(i)) >>> 0;
  }
  return SERVICE_PALETTE[hash % SERVICE_PALETTE.length];
}

export interface WaterfallRow {
  span: Span;
  depth: number;
  /** Fraction of the trace duration where the span starts. */
  offsetRatio: number;
  /** Fraction of the trace duration the span covers (>= minimum width). */
  widthRatio: number;
  leftPx: number;
  widthPx: number;
  orphan: boolean;
  hasChildren: boolean;
  collapsed: boolean;
  color: string;
  isError: boolean;
}

export interface AxisTick {
  offsetUs: number;
  leftPx: number;
  label: string;
}

export interface WaterfallLayout {
  totalUs: number;
  widthPx: number;
  rows: WaterfallRow[];
  ticks: AxisTick[];
  hiddenCount: number;
}

export interface LayoutOptions {
  widthPx?: number;
  minSpanPx?: number;
  collapsed?: ReadonlySet<string>;
  totalUs?: number;
}

const SECOND_US = 1_000_000;
const MINUTE_US = 60 * SECOND_US;
const HOUR_US = 60 * MINUTE_US;
const DAY_US = 24 * HOUR_US;

const NICE_STEPS_US = [
  1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000,
  200_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000, 15_000_000, 30_000_000,
  60_000_000,
  // Long traces (minutes/hours/days): keep the axis at ~maxTicks labels instead
  // of generating thousands of 60s/1s ticks.
  2 * MINUTE_US, 5 * MINUTE_US, 10 * MINUTE_US, 15 * MINUTE_US, 30 * MINUTE_US,
  HOUR_US, 2 * HOUR_US, 3 * HOUR_US, 6 * HOUR_US, 12 * HOUR_US, DAY_US, 2 * DAY_US,
  7 * DAY_US, 30 * DAY_US, 90 * DAY_US, 365 * DAY_US,
];

/** Choose a "nice" tick step and ticks covering the trace duration. */
export function computeTicks(totalUs: number, maxTicks = 6): { stepUs: number; ticks: number[] } {
  const safeTotal = Math.max(1, totalUs);
  const stepUs =
    NICE_STEPS_US.find((step) => safeTotal / step <= maxTicks) ??
    NICE_STEPS_US[NICE_STEPS_US.length - 1];
  const ticks: number[] = [];
  for (let t = 0; t <= safeTotal; t += stepUs) ticks.push(t);
  return { stepUs, ticks };
}

/**
 * Layout spans into indented rows with absolute pixel positions and axis ticks.
 *
 * - children are hidden when their ancestor is collapsed,
 * - spans whose parent is missing become orphan roots at depth 0,
 * - every bar is at least `minSpanPx` wide and stays inside the chart.
 */
export function layoutWaterfall(spans: Span[], options: LayoutOptions = {}): WaterfallLayout {
  const widthPx = options.widthPx ?? 800;
  const minSpanPx = options.minSpanPx ?? 2;
  const collapsed = options.collapsed ?? new Set<string>();

  if (spans.length === 0) {
    return { totalUs: 1, widthPx, rows: [], ticks: [], hiddenCount: 0 };
  }

  const byId = new Map(spans.map((span) => [span.span_id, span]));
  // Avoid Math.min/max(...array) spreads: a 50k-span trace overflows the
  // JavaScript argument stack.
  let traceStart = Infinity;
  let traceEnd = -Infinity;
  for (const span of spans) {
    if (span.start_us < traceStart) traceStart = span.start_us;
    const end = span.start_us + span.duration_us;
    if (end > traceEnd) traceEnd = end;
  }
  const totalUs = Math.max(1, options.totalUs ?? traceEnd - traceStart);

  // Effective parent per span. Missing parents and self-parents become roots;
  // they are marked orphan so the UI explains why the tree is incomplete.
  const parentOf = new Map<string, string>();
  const orphans = new Set<string>();
  for (const span of spans) {
    const parentId = span.parent_span_id;
    if (!parentId) {
      parentOf.set(span.span_id, '');
    } else if (span.span_id === parentId || !byId.has(parentId)) {
      parentOf.set(span.span_id, '');
      orphans.add(span.span_id);
    } else {
      parentOf.set(span.span_id, parentId);
    }
  }

  // Detect cycles iteratively and detach every member deterministically, so no
  // span can silently disappear (a cycle has no root) and the layout never
  // recurses forever. Self-parents were already detached above.
  const state = new Map<string, 1 | 2>();
  for (const span of spans) {
    if (state.get(span.span_id) === 2) continue;
    const path: string[] = [];
    let current: string | undefined = span.span_id;
    while (current !== undefined && state.get(current) !== 2) {
      if (state.get(current) === 1) {
        const cycleStart = path.indexOf(current);
        for (const member of path.slice(cycleStart)) {
          parentOf.set(member, '');
          orphans.add(member);
        }
        break;
      }
      state.set(current, 1);
      path.push(current);
      const parent = parentOf.get(current);
      current = parent ? parent : undefined;
    }
    for (const member of path) state.set(member, 2);
  }

  const childrenOf = new Map<string, Span[]>();
  for (const span of spans) {
    const parentId = parentOf.get(span.span_id) ?? '';
    const list = childrenOf.get(parentId);
    if (list) list.push(span);
    else childrenOf.set(parentId, [span]);
  }
  for (const list of childrenOf.values()) {
    list.sort((a, b) => a.start_us - b.start_us || a.span_id.localeCompare(b.span_id));
  }

  const rows: WaterfallRow[] = [];
  let hiddenCount = 0;
  const roots = childrenOf.get('') ?? [];
  // Iterative preorder walk: deep traces must not overflow the call stack.
  const stack: { span: Span; depth: number }[] = [];
  for (let i = roots.length - 1; i >= 0; i--) stack.push({ span: roots[i] as Span, depth: 0 });
  while (stack.length > 0) {
    const { span, depth } = stack.pop() as { span: Span; depth: number };
    const children = childrenOf.get(span.span_id) ?? [];
    const isCollapsed = collapsed.has(span.span_id) && children.length > 0;
    const offset = Math.max(0, span.start_us - traceStart);
    // Bars may legitimately extend past the trace end due to clock skew; clamp.
    const duration = Math.max(1, Math.min(span.duration_us, totalUs - offset));
    const offsetRatio = Math.min(1, offset / totalUs);
    const rawWidthPx = (duration / totalUs) * widthPx;
    const barWidth = Math.max(minSpanPx, Math.min(rawWidthPx, widthPx));
    const leftPx = Math.min((offsetRatio * widthPx), Math.max(0, widthPx - barWidth));
    rows.push({
      span,
      depth,
      offsetRatio: leftPx / widthPx,
      widthRatio: barWidth / widthPx,
      leftPx,
      widthPx: barWidth,
      orphan: orphans.has(span.span_id),
      hasChildren: children.length > 0,
      collapsed: isCollapsed,
      color: serviceColor(span.service),
      isError: span.status === 'ERROR',
    });
    if (isCollapsed) {
      hiddenCount += countDescendants(span.span_id, childrenOf);
      continue;
    }
    for (let i = children.length - 1; i >= 0; i--) {
      stack.push({ span: children[i] as Span, depth: depth + 1 });
    }
  }

  const { ticks: tickOffsets } = computeTicks(totalUs);
  const ticks: AxisTick[] = tickOffsets
    .filter((offset) => offset <= totalUs)
    .map((offset) => ({
      offsetUs: offset,
      leftPx: (offset / totalUs) * widthPx,
      label: formatDurationUs(offset),
    }));

  return { totalUs, widthPx, rows, ticks, hiddenCount };
}

function countDescendants(spanId: string, childrenOf: Map<string, Span[]>): number {
  let count = 0;
  const stack = [spanId];
  while (stack.length > 0) {
    const current = stack.pop() as string;
    for (const child of childrenOf.get(current) ?? []) {
      count += 1;
      stack.push(child.span_id);
    }
  }
  return count;
}
