import { describe, expect, it } from 'vitest';

import { defaultInstance, optionsFromEnv, parseDuration, resolveConfig } from '../src/config.js';

const base = { endpoint: 'http://127.0.0.1:8080', apiKey: 'gl_dev_abc', service: 'svc' };

describe('resolveConfig', () => {
  it('applies the documented defaults', () => {
    const c = resolveConfig(base, {});
    expect(c).toMatchObject({
      minLevel: 20,
      batchMaxRecords: 500,
      batchMaxBytes: 1 << 20,
      flushIntervalMs: 1000,
      queueSize: 10000,
      compress: 'gzip',
      timeoutMs: 5000,
      maxRetries: 5,
      maxRetryAgeMs: 120_000,
      traceSampleRatio: 1,
      alwaysReportErrorSpans: true,
      enabled: true,
      captureCaller: 'auto',
      flushOnExit: true,
      lang: 'node',
    });
    expect(c.maskKeys).toEqual(['password', 'passwd', 'secret', 'token', 'authorization', 'card']);
    expect(c.instance).toBe(defaultInstance());
    expect(Object.isFrozen(c)).toBe(true);
  });

  it('rejects unusable configuration', () => {
    expect(() => resolveConfig({ ...base, endpoint: '' }, {})).toThrow(/endpoint is required/);
    expect(() => resolveConfig({ ...base, endpoint: 'ftp://x' }, {})).toThrow(/http:\/\/ or https:\/\//);
    expect(() => resolveConfig({ ...base, endpoint: 'http://' }, {})).toThrow(/invalid endpoint/);
    expect(() => resolveConfig({ ...base, apiKey: '' }, {})).toThrow(/apiKey is required/);
    expect(() => resolveConfig({ ...base, apiKey: 'a\nb' }, {})).toThrow(/printable ASCII/);
    expect(() => resolveConfig({ ...base, apiKey: 'gl_dev_ключ' }, {})).toThrow(/printable ASCII/);
    expect(() => resolveConfig({ ...base, service: '' }, {})).toThrow(/service is required/);
    expect(() => resolveConfig({ ...base, service: 'bad name' }, {})).toThrow(/service must be/);
    expect(() => resolveConfig({ ...base, service: '..' }, {})).toThrow(/service must be/);
    expect(() => resolveConfig({ ...base, instance: 'i'.repeat(129) }, {})).toThrow(/instance/);
    expect(() => resolveConfig({ ...base, minLevel: 'loud' }, {})).toThrow(/invalid level/);
  });

  it('clamps and normalizes values', () => {
    const c = resolveConfig({ ...base, traceSampleRatio: 7, batchMaxRecords: 0, queueSize: -3, compress: 'none', minLevel: 'warning', maskKeys: ' a , ,b ' }, {});
    expect(c).toMatchObject({ traceSampleRatio: 1, batchMaxRecords: 1, queueSize: 1, compress: 'none', minLevel: 30 });
    expect(c.maskKeys).toEqual(['a', 'b']);
    expect(resolveConfig({ ...base, traceSampleRatio: -1 }, {}).traceSampleRatio).toBe(0);
  });

  it('lets explicit options win over the environment', () => {
    const env = { GOLOG_ENDPOINT: 'http://from-env:1', GOLOG_API_KEY: 'envkey', GOLOG_SERVICE: 'env-svc', GOLOG_MIN_LEVEL: 'ERROR' };
    expect(resolveConfig({}, env)).toMatchObject({ endpoint: 'http://from-env:1', service: 'env-svc', minLevel: 40 });
    expect(resolveConfig({ service: 'explicit', minLevel: 'DEBUG', apiKey: undefined }, env)).toMatchObject({ service: 'explicit', minLevel: 10, apiKey: 'envkey' });
  });
});

describe('environment variables', () => {
  it('map to the documented options', () => {
    const env: NodeJS.ProcessEnv = {
      GOLOG_ENDPOINT: 'https://logs.example.com/gologs',
      GOLOG_API_KEY: 'gl_prod_x',
      GOLOG_SERVICE: 'order-svc',
      GOLOG_INSTANCE: 'pod-1',
      GOLOG_ENV: 'prod',
      GOLOG_VERSION: '1.2.3',
      GOLOG_MIN_LEVEL: 'DEBUG',
      GOLOG_BATCH_MAX_RECORDS: '100',
      GOLOG_BATCH_MAX_BYTES: '2048',
      GOLOG_FLUSH_INTERVAL: '250ms',
      GOLOG_QUEUE_SIZE: '50',
      GOLOG_COMPRESS: 'none',
      GOLOG_TIMEOUT: '2s',
      GOLOG_MAX_RETRIES: '2',
      GOLOG_MAX_RETRY_AGE: '1m',
      GOLOG_TRACE_SAMPLE_RATIO: '0.25',
      GOLOG_ALWAYS_REPORT_ERROR_SPANS: 'false',
      GOLOG_MASK_KEYS: 'pin, otp',
      GOLOG_ENABLED: 'off',
      GOLOG_CAPTURE_CALLER: 'always',
      GOLOG_HOST: 'node-3',
    };
    expect(resolveConfig({}, env)).toMatchObject({
      endpoint: 'https://logs.example.com/gologs',
      apiKey: 'gl_prod_x',
      service: 'order-svc',
      instance: 'pod-1',
      env: 'prod',
      version: '1.2.3',
      minLevel: 10,
      batchMaxRecords: 100,
      batchMaxBytes: 2048,
      flushIntervalMs: 250,
      queueSize: 50,
      compress: 'none',
      timeoutMs: 2000,
      maxRetries: 2,
      maxRetryAgeMs: 60_000,
      traceSampleRatio: 0.25,
      alwaysReportErrorSpans: false,
      maskKeys: ['pin', 'otp'],
      enabled: false,
      captureCaller: true,
      host: 'node-3',
    });
  });

  it('ignores empty and unparsable values', () => {
    const opts = optionsFromEnv({ GOLOG_SERVICE: '  ', GOLOG_QUEUE_SIZE: 'lots', GOLOG_TIMEOUT: 'soon', GOLOG_TRACE_SAMPLE_RATIO: 'x' });
    expect(opts).toEqual({});
  });

  it('parses durations', () => {
    expect(parseDuration('500ms')).toBe(500);
    expect(parseDuration('1.5s')).toBe(1500);
    expect(parseDuration('2')).toBe(2000); // bare number = seconds, like the other SDKs
    expect(parseDuration('3m')).toBe(180_000);
    expect(parseDuration('1h')).toBe(3_600_000);
    expect(parseDuration('fast')).toBeUndefined();
    expect(parseDuration('-1s')).toBeUndefined();
  });
});
