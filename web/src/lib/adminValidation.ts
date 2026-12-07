// Client-side validation of admin forms against the domain invariants in
// docs/domain-model.md §2. The mock/real API validates again; this gives
// immediate, per-field feedback.

import type { Level, LevelRange, RetentionPolicy, SamplingAction, SamplingRule } from '../api/types';

export const LEVELS: Level[] = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

const RANK: Record<Level, number> = {
  DEBUG: 10,
  INFO: 20,
  WARN: 30,
  ERROR: 40,
  FATAL: 50,
};

export function levelRank(level: Level): number {
  return RANK[level] ?? 0;
}

export function isLevel(value: string): value is Level {
  return (LEVELS as string[]).includes(value);
}

export interface Violation {
  index: number;
  field: string;
  message: string;
}

/** Sampling rules: priority unique per service scope, ratio range, WARN+ never DROP. */
export function validateSamplingRules(rules: SamplingRule[]): Violation[] {
  const violations: Violation[] = [];
  // The backend uniqueness constraint is (application, service, priority); an
  // unset service is the global scope ("").
  const prioritiesByService = new Map<string, Set<number>>();
  rules.forEach((rule, index) => {
    if (!Number.isInteger(rule.priority) || rule.priority < 0) {
      violations.push({
        index,
        field: 'priority',
        message: 'priority must be a non-negative integer',
      });
    } else {
      const service = rule.service ?? '';
      const priorities = prioritiesByService.get(service) ?? new Set<number>();
      if (priorities.has(rule.priority)) {
        violations.push({
          index,
          field: 'priority',
          message: 'priority must be unique',
        });
      } else {
        priorities.add(rule.priority);
        prioritiesByService.set(service, priorities);
      }
    }
    if (!['KEEP', 'DROP', 'SAMPLE'].includes(rule.action)) {
      violations.push({ index, field: 'action', message: 'action must be KEEP|DROP|SAMPLE' });
    }
    const rangeValid =
      isLevel(rule.level_range.min) &&
      isLevel(rule.level_range.max) &&
      levelRank(rule.level_range.min) <= levelRank(rule.level_range.max);
    if (!rangeValid) {
      violations.push({
        index,
        field: 'level_range',
        message: 'level_range.min must be <= level_range.max',
      });
    } else if (rule.action === 'DROP' && levelRank(rule.level_range.max) >= RANK.WARN) {
      violations.push({
        index,
        field: 'level_range',
        message: 'WARN and above must not be dropped',
      });
    }
    if (rule.action === 'SAMPLE') {
      const ratio = rule.ratio_ppm;
      if (typeof ratio !== 'number' || !Number.isInteger(ratio) || ratio <= 0 || ratio >= 1_000_000) {
        violations.push({
          index,
          field: 'ratio_ppm',
          message: 'SAMPLE requires 0 < ratio_ppm < 1000000',
        });
      }
    }
  });
  return violations;
}

/** Retention policies: 1 <= hot_days <= cold_days, valid hot_min_level. */
export function validateRetentionPolicies(items: RetentionPolicy[]): Violation[] {
  const violations: Violation[] = [];
  items.forEach((item, index) => {
    if (!Number.isInteger(item.hot_days) || item.hot_days < 1) {
      violations.push({ index, field: 'hot_days', message: 'hot_days must be >= 1' });
    }
    if (!Number.isInteger(item.cold_days) || item.cold_days < 1) {
      violations.push({ index, field: 'cold_days', message: 'cold_days must be >= 1' });
    }
    if (
      Number.isInteger(item.hot_days) &&
      Number.isInteger(item.cold_days) &&
      item.hot_days > item.cold_days
    ) {
      violations.push({
        index,
        field: 'cold_days',
        message: '1 <= hot_days <= cold_days is required',
      });
    }
    if (!isLevel(item.hot_min_level)) {
      violations.push({
        index,
        field: 'hot_min_level',
        message: 'hot_min_level must be a valid level',
      });
    }
  });
  return violations;
}

/** Quota values must be null (unlimited) or > 0. */
export function validateQuotaValue(value: number | null | undefined): string | null {
  if (value === null || value === undefined) return null;
  if (!Number.isFinite(value) || value <= 0) return 'quota must be null (unlimited) or > 0';
  return null;
}

export type QuotaMode = 'unlimited' | 'limited';

export interface ParsedQuota {
  /** null = unlimited; never 0/negative/NaN. */
  value: number | null;
  error: string | null;
}

/**
 * Translate the explicit "unlimited / limited" control + numeric input into an
 * API quota. Unlimited always submits null; limited requires a positive value
 * (empty or zero-ish input is rejected instead of being sent as 0/null).
 */
export function quotaFromInput(
  mode: QuotaMode,
  raw: string,
  toBytes: (value: number) => number,
): ParsedQuota {
  if (mode === 'unlimited') return { value: null, error: null };
  const trimmed = raw.trim();
  const parsed = Number(trimmed);
  if (!trimmed || !Number.isFinite(parsed) || parsed <= 0) {
    return { value: null, error: 'quota must be null (unlimited) or > 0' };
  }
  const value = toBytes(parsed);
  const error = validateQuotaValue(value);
  return error ? { value: null, error } : { value, error: null };
}

/** GB input -> integer bytes (the API field is int64, not a float). */
export function quotaBytesFromGb(value: number): number {
  return Math.round(value * 1024 ** 3);
}

/** MB/s input -> integer bytes/s (the API field is int64, not a float). */
export function quotaBpsFromMb(value: number): number {
  return Math.round(value * 1024 ** 2);
}

/** App name: 1-64 chars of [A-Za-z0-9._-] (domain-model §2). */
export function validateAppName(name: string): string | null {
  if (!/^[A-Za-z0-9._-]{1,64}$/.test(name.trim())) {
    return 'name must be 1-64 chars of [A-Za-z0-9._-]';
  }
  return null;
}

/** Default rule for the "add rule" button. */
export function newSamplingRule(priority: number): SamplingRule {
  const level_range: LevelRange = { min: 'DEBUG', max: 'INFO' };
  const action: SamplingAction = 'DROP';
  return { priority, level_range, action };
}

/** Default retention row. */
export function newRetentionPolicy(): RetentionPolicy {
  return {
    scope: {},
    hot_days: 15,
    cold_days: 180,
    hot_min_level: 'WARN',
  };
}
