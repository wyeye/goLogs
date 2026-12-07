import { describe, expect, it } from 'vitest';
import { chartLabelIndices, niceScale } from './chart';

describe('niceScale', () => {
  it('rounds a raw maximum up to a nice axis with 3-4 gridlines', () => {
    const scale = niceScale(1234, 3);
    expect(scale.max).toBe(1500);
    expect(scale.step).toBe(500);
    expect(scale.ticks).toEqual([0, 500, 1000, 1500]);
    expect(scale.ticks.length).toBeGreaterThanOrEqual(3);
    expect(scale.ticks.length).toBeLessThanOrEqual(4);
  });

  it('keeps small integer counts on whole-number gridlines', () => {
    expect(niceScale(0)).toEqual({ max: 1, step: 1, ticks: [0, 1] });
    expect(niceScale(2)).toEqual({ max: 2, step: 1, ticks: [0, 1, 2] });
  });

  it('never returns a zero maximum', () => {
    expect(niceScale(0.2).max).toBeGreaterThan(0);
  });
});

describe('chartLabelIndices', () => {
  it('returns about six evenly spread labels including the ends', () => {
    expect(chartLabelIndices(24)).toEqual([0, 5, 9, 14, 18, 23]);
    expect(chartLabelIndices(24).length).toBe(6);
  });

  it('handles short series', () => {
    expect(chartLabelIndices(0)).toEqual([]);
    expect(chartLabelIndices(1)).toEqual([0]);
    expect(chartLabelIndices(3)).toEqual([0, 1, 2]);
  });
});
