// Small helpers for the hand-rolled SVG bar chart (no chart library).

export interface NiceScale {
  /** Rounded axis maximum (>= the raw maximum). */
  max: number;
  /** Distance between two gridlines. */
  step: number;
  /** Gridline values from 0 to max (inclusive). */
  ticks: number[];
}

const NICE_STEPS = [1, 2, 2.5, 5, 10];

/**
 * Round a raw maximum up to a "nice" value with about `intervals` gridlines.
 * e.g. 1234 -> {max: 1500, step: 500, ticks: [0, 500, 1000, 1500]}
 */
export function niceScale(rawMax: number, intervals = 3): NiceScale {
  const safe = Number.isFinite(rawMax) && rawMax > 0 ? rawMax : 1;
  if (safe <= 3) {
    const max = Math.max(1, Math.ceil(safe));
    return { max, step: 1, ticks: Array.from({ length: max + 1 }, (_, value) => value) };
  }
  const rough = safe / Math.max(1, intervals);
  const magnitude = 10 ** Math.floor(Math.log10(rough));
  let step = magnitude;
  for (const candidate of NICE_STEPS) {
    step = candidate * magnitude;
    if (rough <= step) break;
  }
  const max = Math.ceil(safe / step) * step;
  const ticks: number[] = [];
  for (let value = 0; value <= max + step / 1_000; value += step) {
    ticks.push(Number(value.toFixed(6)));
  }
  return { max, step, ticks };
}

/**
 * Pick up to `count` evenly spread indices for x-axis labels. Always contains
 * the first and last bucket.
 */
export function chartLabelIndices(length: number, count = 6): number[] {
  if (length <= 0) return [];
  const wanted = Math.min(count, length);
  if (wanted === 1) return [0];
  const indices: number[] = [];
  for (let i = 0; i < wanted; i++) {
    indices.push(Math.round((i * (length - 1)) / (wanted - 1)));
  }
  return [...new Set(indices)];
}
