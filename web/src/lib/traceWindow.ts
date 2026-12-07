// Log -> trace navigation math (docs/api.md §7):
// open the trace with a window of log time ±15 minutes; allow widening to the
// API's 24h maximum, centred on the current window.

import { TRACE_CONTEXT_MS, TRACE_MAX_WINDOW_MS } from './time';

export interface AbsoluteWindow {
  fromMs: number;
  toMs: number;
}

/** Window around a log event: log time ±15 minutes. */
export function traceWindowForLog(tsUs: number): AbsoluteWindow {
  const tsMs = tsUs / 1000;
  return { fromMs: Math.round(tsMs - TRACE_CONTEXT_MS), toMs: Math.round(tsMs + TRACE_CONTEXT_MS) };
}

/** Link to the trace page opened from a log row. */
export function traceHref(traceId: string, tsUs: number): string {
  const window = traceWindowForLog(tsUs);
  const params = new URLSearchParams({
    from: String(window.fromMs),
    to: String(window.toMs),
  });
  return `/traces/${encodeURIComponent(traceId)}?${params.toString()}`;
}

/** Grow a window to the 24h maximum, centred on its current centre. */
export function widenTraceWindow(window: AbsoluteWindow): AbsoluteWindow {
  const width = window.toMs - window.fromMs;
  if (width >= TRACE_MAX_WINDOW_MS) return window;
  const center = (window.fromMs + window.toMs) / 2;
  const fromMs = Math.round(center - TRACE_MAX_WINDOW_MS / 2);
  const toMs = Math.round(center + TRACE_MAX_WINDOW_MS / 2);
  return { fromMs, toMs };
}

/** Whether the window is already the maximum width. */
export function isWidestTraceWindow(window: AbsoluteWindow): boolean {
  return window.toMs - window.fromMs >= TRACE_MAX_WINDOW_MS;
}

/** Width in seconds, for `TIME_RANGE_TOO_LARGE` messages. */
export function windowSeconds(window: AbsoluteWindow): number {
  return Math.round((window.toMs - window.fromMs) / 1000);
}
