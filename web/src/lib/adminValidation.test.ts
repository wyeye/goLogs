import { describe, expect, it } from 'vitest';
import type { RetentionPolicy, SamplingRule } from '../api/types';
import {
  newRetentionPolicy,
  newSamplingRule,
  quotaBpsFromMb,
  quotaBytesFromGb,
  quotaFromInput,
  validateAppName,
  validateQuotaValue,
  validateRetentionPolicies,
  validateSamplingRules,
} from './adminValidation';

const rule = (overrides: Partial<SamplingRule>): SamplingRule => ({
  priority: 10,
  level_range: { min: 'DEBUG', max: 'INFO' },
  action: 'DROP',
  ...overrides,
});

describe('validateSamplingRules', () => {
  it('accepts a valid rule set', () => {
    expect(
      validateSamplingRules([
        rule({ priority: 10, service: 'search-svc', action: 'SAMPLE', ratio_ppm: 100_000 }),
        rule({ priority: 20, level_range: { min: 'DEBUG', max: 'INFO' }, action: 'DROP' }),
        rule({ priority: 30, level_range: { min: 'WARN', max: 'FATAL' }, action: 'KEEP' }),
      ]),
    ).toEqual([]);
  });

  it('rejects duplicate priorities within the same service scope', () => {
    const violations = validateSamplingRules([rule({ priority: 5 }), rule({ priority: 5 })]);
    expect(violations).toContainEqual({
      index: 1,
      field: 'priority',
      message: 'priority must be unique',
    });
  });

  it('allows the same priority for different services (backend key is service, priority)', () => {
    expect(
      validateSamplingRules([
        rule({ priority: 5, service: 'order-svc' }),
        rule({ priority: 5, service: 'pay-svc' }),
        rule({ priority: 5 }),
        rule({ priority: 10, service: 'order-svc' }),
      ]),
    ).toEqual([]);
  });

  it('rejects DROP rules that cover WARN and above', () => {
    const violations = validateSamplingRules([
      rule({ level_range: { min: 'INFO', max: 'ERROR' }, action: 'DROP' }),
    ]);
    expect(violations.some((violation) => violation.message === 'WARN and above must not be dropped')).toBe(
      true,
    );
    // KEEP over WARN+ is fine.
    expect(
      validateSamplingRules([rule({ level_range: { min: 'WARN', max: 'FATAL' }, action: 'KEEP' })]),
    ).toEqual([]);
  });

  it('requires 0 < ratio_ppm < 1000000 for SAMPLE', () => {
    for (const ratio of [0, -1, 1_000_000, undefined]) {
      const violations = validateSamplingRules([
        rule({ action: 'SAMPLE', ratio_ppm: ratio as number | undefined }),
      ]);
      expect(violations.some((violation) => violation.field === 'ratio_ppm')).toBe(true);
    }
    expect(validateSamplingRules([rule({ action: 'SAMPLE', ratio_ppm: 1 })])).toEqual([]);
  });

  it('rejects inverted level ranges and unknown actions', () => {
    const violations = validateSamplingRules([
      rule({ level_range: { min: 'ERROR', max: 'INFO' } }),
      rule({ priority: 20, action: 'NOPE' as SamplingRule['action'] }),
    ]);
    expect(violations.some((violation) => violation.message.includes('<= '))).toBe(true);
    expect(violations.some((violation) => violation.field === 'action')).toBe(true);
  });
});

describe('validateRetentionPolicies', () => {
  const policy = (overrides: Partial<RetentionPolicy>): RetentionPolicy => ({
    ...newRetentionPolicy(),
    ...overrides,
  });

  it('accepts 1 <= hot_days <= cold_days', () => {
    expect(validateRetentionPolicies([policy({ hot_days: 15, cold_days: 180 })])).toEqual([]);
    expect(validateRetentionPolicies([policy({ hot_days: 1, cold_days: 1 })])).toEqual([]);
  });

  it('rejects hot_days > cold_days', () => {
    const violations = validateRetentionPolicies([policy({ hot_days: 90, cold_days: 30 })]);
    expect(violations.some((violation) => violation.message.includes('hot_days <= cold_days'))).toBe(
      true,
    );
  });

  it('rejects hot_days < 1 and bad levels', () => {
    const violations = validateRetentionPolicies([
      policy({ hot_days: 0, cold_days: 0, hot_min_level: 'NOPE' as RetentionPolicy['hot_min_level'] }),
    ]);
    expect(violations.some((violation) => violation.field === 'hot_days')).toBe(true);
    expect(violations.some((violation) => violation.field === 'hot_min_level')).toBe(true);
  });
});

describe('app/quota validation', () => {
  it('validates app names', () => {
    expect(validateAppName('acme-mall')).toBeNull();
    expect(validateAppName('')).not.toBeNull();
    expect(validateAppName('bad name!')).not.toBeNull();
  });

  it('validates quota values', () => {
    expect(validateQuotaValue(null)).toBeNull();
    expect(validateQuotaValue(1)).toBeNull();
    expect(validateQuotaValue(0)).not.toBeNull();
    expect(validateQuotaValue(-5)).not.toBeNull();
  });

  it('only submits a quota when the limited mode has a positive value', () => {
    expect(quotaFromInput('unlimited', '', quotaBytesFromGb)).toEqual({ value: null, error: null });
    expect(quotaFromInput('unlimited', '5', quotaBytesFromGb)).toEqual({
      value: null,
      error: null,
    });
    expect(quotaFromInput('limited', '', quotaBytesFromGb).value).toBeNull();
    expect(quotaFromInput('limited', '   ', quotaBytesFromGb).error).not.toBeNull();
    expect(quotaFromInput('limited', '0', quotaBytesFromGb).error).not.toBeNull();
    expect(quotaFromInput('limited', '-1', quotaBytesFromGb).error).not.toBeNull();
    expect(quotaFromInput('limited', 'nope', quotaBytesFromGb).error).not.toBeNull();
    expect(quotaFromInput('limited', '2', quotaBytesFromGb)).toEqual({
      value: 2 * 1024 ** 3,
      error: null,
    });
  });

  it('converts fractional GB/MB inputs to integer API values', () => {
    const daily = quotaBytesFromGb(0.1);
    const rate = quotaBpsFromMb(0.1);
    expect(daily).toBe(107_374_182);
    expect(rate).toBe(104_858);
    expect(Number.isInteger(daily)).toBe(true);
    expect(Number.isInteger(rate)).toBe(true);
    expect(quotaBytesFromGb(1)).toBe(1024 ** 3);
    expect(quotaBpsFromMb(2)).toBe(2 * 1024 ** 2);
  });

  it('provides sane defaults for new rows', () => {
    expect(newSamplingRule(30)).toMatchObject({ priority: 30, action: 'DROP' });
    expect(newRetentionPolicy()).toMatchObject({ hot_days: 15, cold_days: 180 });
  });
});
