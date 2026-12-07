// Derived, non-blocking console information from GET /api/v1/system/info.

import type { SystemInfo } from '../api/types';

/**
 * Minutes until cold (below hot_min_level) data becomes searchable:
 * ceil((seal_lag_seconds + segment_max_age_seconds) / 60). Returns null when
 * the server does not report both timings.
 */
export function searchDelayMinutes(info: SystemInfo | undefined | null): number | null {
  const seal = info?.query?.seal_lag_seconds;
  const segment = info?.chunker?.segment_max_age_seconds;
  if (
    typeof seal !== 'number' ||
    typeof segment !== 'number' ||
    !Number.isFinite(seal) ||
    !Number.isFinite(segment) ||
    seal < 0 ||
    segment < 0
  ) {
    return null;
  }
  return Math.ceil((seal + segment) / 60);
}
