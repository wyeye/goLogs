import { describe, expect, it } from 'vitest';
import {
  HOUR_MS,
  MINUTE_MS,
  formatBytes,
  formatCount,
  formatDurationMs,
  formatDurationUs,
  formatLocalClock,
  formatLocalShortDateTime,
  formatLocalTime,
  formatLocalWindowTime,
  formatUtcTime,
  parseDateTimeLocal,
  rangeForQuick,
  readRangeFromSearch,
  relativeTimeParts,
  timezoneLabel,
  toDateTimeLocal,
  validateRange,
} from './time';

describe('rangeForQuick', () => {
  it.each([
    ['15m', 15 * MINUTE_MS],
    ['1h', HOUR_MS],
    ['6h', 6 * HOUR_MS],
    ['24h', 24 * HOUR_MS],
  ] as const)('resolves %s to an absolute window', (kind, ms) => {
    const now = 1_700_000_000_000;
    const range = rangeForQuick(kind, now);
    expect(range.toMs).toBe(now);
    expect(range.fromMs).toBe(now - ms);
  });
});

describe('validateRange', () => {
  it('requires both ends', () => {
    expect(validateRange(null, 1).error).toBe('required');
    expect(validateRange(1, null).error).toBe('required');
  });

  it('rejects inverted ranges', () => {
    expect(validateRange(2000, 1000).error).toBe('order');
    expect(validateRange(1000, 1000).error).toBe('order');
  });

  it('enforces the max window', () => {
    expect(validateRange(0, 3 * HOUR_MS, HOUR_MS).error).toBe('too_large');
    expect(validateRange(0, HOUR_MS, HOUR_MS).ok).toBe(true);
  });

  it('accepts valid ranges', () => {
    const result = validateRange(1000, 2000);
    expect(result).toMatchObject({ ok: true, fromMs: 1000, toMs: 2000 });
  });
});

describe('datetime-local helpers', () => {
  it('round-trips local minute values', () => {
    const ms = new Date(2025, 0, 2, 3, 4).getTime();
    const input = toDateTimeLocal(ms);
    expect(input).toBe('2025-01-02T03:04');
    expect(parseDateTimeLocal(input)).toBe(ms);
  });

  it('returns null for garbage', () => {
    expect(parseDateTimeLocal('')).toBeNull();
    expect(parseDateTimeLocal('not-a-date')).toBeNull();
  });
});

describe('formatting', () => {
  it('formats durations across units', () => {
    expect(formatDurationUs(500)).toBe('500µs');
    expect(formatDurationUs(1_234)).toBe('1.23ms');
    expect(formatDurationUs(4_500_000)).toBe('4.50s');
    expect(formatDurationUs(90_000_000)).toBe('1m30s');
    expect(formatDurationUs(3_600_000_000)).toBe('1h0m');
    expect(formatDurationMs(15 * MINUTE_MS)).toBe('15m0s');
  });

  it('formats bytes and counts with Intl', () => {
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(2048)).toBe('2.0 KB');
    expect(formatBytes(5 * 1024 ** 2)).toBe('5.0 MB');
    expect(formatCount(1234567)).toBe('1,234,567');
  });

  it('formats UTC time with milliseconds', () => {
    expect(formatUtcTime(1_735_689_601_234_000)).toBe('2025-01-01 00:00:01.234 UTC');
  });

  it('formats local row/window/axis times with 24-hour digits', () => {
    const tsUs = 1_735_689_601_234_000;
    const date = new Date(tsUs / 1000);
    const pad = (value: number): string => String(value).padStart(2, '0');
    const day = `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
    const clock = `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
    expect(formatLocalTime(tsUs)).toBe(`${day} ${clock}.234`);
    expect(formatLocalWindowTime(tsUs)).toBe(`${day} ${clock}`);
    expect(formatLocalShortDateTime(tsUs)).toBe(
      `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(
        date.getMinutes(),
      )}`,
    );
    expect(formatLocalClock(tsUs)).toBe(`${pad(date.getHours())}:${pad(date.getMinutes())}`);
    expect(formatLocalTime(tsUs)).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$/);
  });

  it('derives a short timezone label from the browser offset', () => {
    expect(timezoneLabel(1_735_689_601_234_000)).toMatch(/^UTC[+-]\d{2}(:\d{2})?$/);
    const offset = -new Date(1_735_689_601_234_000).getTimezoneOffset();
    const hours = String(Math.floor(Math.abs(offset) / 60)).padStart(2, '0');
    expect(timezoneLabel(1_735_689_601_234_000)).toContain(
      `${offset < 0 ? '-' : '+'}${hours}`,
    );
  });

  it('buckets relative times for the admin key table', () => {
    const now = 1_735_689_600_000_000;
    expect(relativeTimeParts(undefined, now)).toEqual({ kind: 'never' });
    expect(relativeTimeParts(null, now)).toEqual({ kind: 'never' });
    expect(relativeTimeParts(now - 10_000_000, now)).toEqual({ kind: 'now' });
    expect(relativeTimeParts(now - 3 * 60_000_000, now)).toEqual({ kind: 'minutes', count: 3 });
    expect(relativeTimeParts(now - 5 * 3_600_000_000, now)).toEqual({
      kind: 'hours',
      count: 5,
    });
    expect(relativeTimeParts(now - 2 * 86_400_000_000, now)).toEqual({ kind: 'days', count: 2 });
  });

  it('reads ranges from URL params', () => {
    const search = new URLSearchParams({ from: '1000', to: '2000' });
    expect(readRangeFromSearch(search)).toEqual({ fromMs: 1000, toMs: 2000 });
    expect(readRangeFromSearch(new URLSearchParams({ from: 'x' }))).toEqual({
      fromMs: null,
      toMs: null,
    });
  });
});
