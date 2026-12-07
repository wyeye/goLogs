import { describe, expect, it } from 'vitest';
import type { SystemInfo } from '../api/types';
import { searchDelayMinutes } from './systemInfo';

const info = (overrides: Partial<SystemInfo> = {}): SystemInfo => ({
  version: 'dev',
  node_id: 'coding-new-1',
  roles: ['collector', 'query'],
  server_time_us: 1_796_479_279_867_000,
  bucket_tz: 'Asia/Shanghai',
  retention: { hot_days: 15, cold_days: 180, hot_min_level: 'WARN' },
  query: { seal_lag_seconds: 300 },
  chunker: { segment_max_age_seconds: 300 },
  ...overrides,
});

describe('searchDelayMinutes', () => {
  it('rounds the seal lag plus segment age up to minutes', () => {
    expect(searchDelayMinutes(info())).toBe(10);
    expect(
      searchDelayMinutes(
        info({ query: { seal_lag_seconds: 301 }, chunker: { segment_max_age_seconds: 0 } }),
      ),
    ).toBe(6);
  });

  it('returns null when either timing is unavailable', () => {
    expect(searchDelayMinutes(undefined)).toBeNull();
    expect(searchDelayMinutes(info({ query: undefined }))).toBeNull();
    expect(searchDelayMinutes(info({ chunker: undefined }))).toBeNull();
    expect(searchDelayMinutes(info({ query: { seal_lag_seconds: -1 } }))).toBeNull();
  });
});
