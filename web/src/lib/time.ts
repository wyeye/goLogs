// Time helpers: absolute windows, formatting and range validation.
// URL parameters always hold absolute epoch milliseconds (docs/api.md §1, §7).

import dayjs from 'dayjs';
import utc from 'dayjs/plugin/utc';

dayjs.extend(utc);

export const MINUTE_MS = 60_000;
export const HOUR_MS = 3_600_000;
export const DAY_MS = 86_400_000;
export const DEFAULT_WINDOW_MS = 15 * MINUTE_MS;
export const TRACE_CONTEXT_MS = 15 * MINUTE_MS;
export const TRACE_MAX_WINDOW_MS = 24 * HOUR_MS;

export type QuickRange = '15m' | '1h' | '6h' | '24h';

export interface QuickRangeDef {
  key: QuickRange;
  ms: number;
  labelKey: string;
}

export const QUICK_RANGES: QuickRangeDef[] = [
  { key: '15m', ms: 15 * MINUTE_MS, labelKey: 'Last 15 minutes' },
  { key: '1h', ms: HOUR_MS, labelKey: 'Last 1 hour' },
  { key: '6h', ms: 6 * HOUR_MS, labelKey: 'Last 6 hours' },
  { key: '24h', ms: DAY_MS, labelKey: 'Last 24 hours' },
];

/** Convert a relative quick range to an absolute window. */
export function rangeForQuick(kind: QuickRange, nowMs: number = Date.now()): {
  fromMs: number;
  toMs: number;
} {
  const def = QUICK_RANGES.find((r) => r.key === kind);
  const ms = def ? def.ms : DEFAULT_WINDOW_MS;
  return { fromMs: nowMs - ms, toMs: nowMs };
}

/** Local time with milliseconds, e.g. `2025-01-01 10:00:01.234` (row cells). */
export function formatLocalTime(tsUs: number): string {
  return dayjs(tsUs / 1000).format('YYYY-MM-DD HH:mm:ss.SSS');
}

/** Local time without milliseconds, e.g. `2025-01-01 10:00:01` (window headers). */
export function formatLocalWindowTime(tsUs: number): string {
  return dayjs(tsUs / 1000).format('YYYY-MM-DD HH:mm:ss');
}

/** Local date + time to the minute, e.g. `01-02 10:00` (chart bucket labels). */
export function formatLocalShortDateTime(tsUs: number): string {
  return dayjs(tsUs / 1000).format('MM-DD HH:mm');
}

/** Local wall-clock time, e.g. `10:00` (compact axis labels). */
export function formatLocalClock(tsUs: number): string {
  return dayjs(tsUs / 1000).format('HH:mm');
}

/**
 * Short timezone label computed from the browser offset for `atMs`,
 * e.g. `UTC+8` or `UTC+5:30`. Shown once per window header, never per row.
 */
export function timezoneLabel(atMs: number = Date.now()): string {
  const offsetMinutes = -new Date(atMs).getTimezoneOffset();
  const sign = offsetMinutes < 0 ? '-' : '+';
  const absolute = Math.abs(offsetMinutes);
  const hours = String(Math.floor(absolute / 60)).padStart(2, '0');
  const minutes = absolute % 60;
  return minutes === 0 ? `UTC${sign}${hours}` : `UTC${sign}${hours}:${String(minutes).padStart(2, '0')}`;
}

export type RelativeTimeParts =
  | { kind: 'never' }
  | { kind: 'now' }
  | { kind: 'minutes'; count: number }
  | { kind: 'hours'; count: number }
  | { kind: 'days'; count: number };

/** Relative bucket for a past timestamp (used by the admin key table). */
export function relativeTimeParts(
  tsUs: number | null | undefined,
  nowUs: number = Date.now() * 1000,
): RelativeTimeParts {
  if (!tsUs || !Number.isFinite(tsUs)) return { kind: 'never' };
  const seconds = Math.max(0, (nowUs - tsUs) / 1_000_000);
  if (seconds < 60) return { kind: 'now' };
  if (seconds < 3_600) return { kind: 'minutes', count: Math.floor(seconds / 60) };
  if (seconds < 86_400) return { kind: 'hours', count: Math.floor(seconds / 3_600) };
  return { kind: 'days', count: Math.floor(seconds / 86_400) };
}

/** Short local time, e.g. `10:00:01.234`. */
export function formatLocalTimeShort(tsUs: number): string {
  return dayjs(tsUs / 1000).format('HH:mm:ss.SSS');
}

/** Local date time without ms, for datetime-local inputs. */
export function formatLocalMinute(tsUs: number): string {
  return dayjs(tsUs / 1000).format('YYYY-MM-DD HH:mm');
}

/** UTC time with milliseconds for tooltips (stable YYYY-MM-DD format). */
export function formatUtcTime(tsUs: number): string {
  return `${dayjs.utc(tsUs / 1000).format('YYYY-MM-DD HH:mm:ss.SSS')} UTC`;
}

const numberFormatter = new Intl.NumberFormat('en-US');

export function formatCount(value: number): string {
  return Number.isFinite(value) ? numberFormatter.format(value) : '-';
}

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return '-';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 ** 3) return `${(bytes / 1024 ** 2).toFixed(1)} MB`;
  return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
}

/** Human readable duration from epoch microseconds. */
export function formatDurationUs(us: number): string {
  if (!Number.isFinite(us) || us < 0) return '-';
  if (us < 1000) return `${Math.round(us)}µs`;
  if (us < 1_000_000) {
    const ms = us / 1000;
    return `${ms < 10 ? ms.toFixed(2) : ms < 100 ? ms.toFixed(1) : Math.round(ms)}ms`;
  }
  if (us < 60_000_000) return `${(us / 1_000_000).toFixed(2)}s`;
  if (us >= 3_600_000_000) {
    const hours = Math.floor(us / 3_600_000_000);
    const minutes = Math.floor((us % 3_600_000_000) / 60_000_000);
    return `${hours}h${minutes}m`;
  }
  const totalSeconds = us / 1_000_000;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds - minutes * 60;
  return `${minutes}m${seconds.toFixed(0)}s`;
}

/** Human readable duration from milliseconds. */
export function formatDurationMs(ms: number): string {
  return formatDurationUs(ms * 1000);
}

/** `datetime-local` input value (local timezone, minute precision) for ms. */
export function toDateTimeLocal(ms: number): string {
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return '';
  const local = new Date(ms - date.getTimezoneOffset() * MINUTE_MS);
  return local.toISOString().slice(0, 16);
}

/** Parse a `datetime-local` value (browser local timezone) to epoch ms. */
export function parseDateTimeLocal(value: string): number | null {
  if (!value) return null;
  const ms = new Date(value).getTime();
  return Number.isNaN(ms) ? null : ms;
}

export type RangeErrorCode = 'required' | 'invalid' | 'order' | 'too_large';

export interface RangeValidation {
  ok: boolean;
  error?: RangeErrorCode;
  fromMs?: number;
  toMs?: number;
  maxWindowMs?: number;
}

/** Validate an absolute custom range (used by the picker and tests). */
export function validateRange(
  fromMs: number | null,
  toMs: number | null,
  maxWindowMs?: number,
): RangeValidation {
  if (fromMs === null || toMs === null) return { ok: false, error: 'required' };
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs)) return { ok: false, error: 'invalid' };
  if (fromMs >= toMs) return { ok: false, error: 'order', fromMs, toMs };
  if (maxWindowMs && toMs - fromMs > maxWindowMs) {
    return { ok: false, error: 'too_large', fromMs, toMs, maxWindowMs };
  }
  return { ok: true, fromMs, toMs };
}

/** Extract `from`/`to` (epoch ms) from URL params. Invalid values are null. */
export function readRangeFromSearch(search: URLSearchParams): {
  fromMs: number | null;
  toMs: number | null;
} {
  const parse = (value: string | null): number | null => {
    if (!value) return null;
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  };
  return { fromMs: parse(search.get('from')), toMs: parse(search.get('to')) };
}
