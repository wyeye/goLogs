import { describe, expect, it } from 'vitest';
import {
  isWidestTraceWindow,
  traceHref,
  traceWindowForLog,
  widenTraceWindow,
  windowSeconds,
} from './traceWindow';
import { HOUR_MS, TRACE_CONTEXT_MS, TRACE_MAX_WINDOW_MS } from './time';

describe('traceWindowForLog', () => {
  it('uses log time ±15 minutes (api.md §7)', () => {
    const tsUs = 1_735_689_600_123_000;
    const window = traceWindowForLog(tsUs);
    expect(window.toMs - window.fromMs).toBe(2 * TRACE_CONTEXT_MS);
    const center = (window.fromMs + window.toMs) / 2;
    expect(Math.abs(center - tsUs / 1000)).toBeLessThanOrEqual(1);
  });
});

describe('traceHref', () => {
  it('encodes the trace id and the absolute window in the URL', () => {
    const href = traceHref('4bf92f3577b34da6a3ce929d0e0e4736', 1_735_689_600_000_000);
    expect(href.startsWith('/traces/4bf92f3577b34da6a3ce929d0e0e4736?')).toBe(true);
    const url = new URL(href, 'http://localhost');
    expect(Number(url.searchParams.get('to')) - Number(url.searchParams.get('from'))).toBe(
      2 * TRACE_CONTEXT_MS,
    );
  });
});

describe('widenTraceWindow', () => {
  it('extends to the 24h maximum, centred on the current window', () => {
    const fromMs = 1_000_000;
    const toMs = 1_000_000 + 30 * 60_000;
    const widened = widenTraceWindow({ fromMs, toMs });
    expect(widened.toMs - widened.fromMs).toBe(TRACE_MAX_WINDOW_MS);
    expect((widened.fromMs + widened.toMs) / 2).toBeCloseTo((fromMs + toMs) / 2, 0);
    expect(isWidestTraceWindow(widened)).toBe(true);
  });

  it('keeps an already-wide window untouched', () => {
    const window = { fromMs: 0, toMs: TRACE_MAX_WINDOW_MS };
    expect(widenTraceWindow(window)).toEqual(window);
  });

  it('reports window width in seconds', () => {
    expect(windowSeconds({ fromMs: 0, toMs: HOUR_MS })).toBe(3600);
  });
});
