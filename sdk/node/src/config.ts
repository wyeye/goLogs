/** SDK configuration (docs/sdk-design.md §1.2). */

import { hostname as osHostname } from 'node:os';

import { DEFAULT_MASK_KEYS } from './fields.js';
import { type LevelInput, canonicalNumeric } from './level.js';
import { LANG, SDK_RESOURCE } from './version.js';

export const ENV_PREFIX = 'GOLOG_';

const SERVICE_RE = /^[A-Za-z0-9._-]{1,128}$/;

export type CaptureCaller = boolean | 'auto';

/**
 * User-facing options. Every field maps 1:1 to a `GOLOG_*` environment
 * variable (`endpoint` -> `GOLOG_ENDPOINT`, `batchMaxRecords` ->
 * `GOLOG_BATCH_MAX_RECORDS`, ...). Durations are in **milliseconds** here; in
 * environment variables they accept `500ms`, `1s`, `2m`, `1h` or a bare number
 * of seconds.
 */
export interface GologOptions {
  endpoint?: string;
  apiKey?: string;
  service?: string;
  /** Defaults to `<hostname>-<pid>`. */
  instance?: string;
  env?: string;
  version?: string;
  /** Records below this level are not reported. Default `INFO`. */
  minLevel?: LevelInput;
  batchMaxRecords?: number;
  batchMaxBytes?: number;
  flushIntervalMs?: number;
  queueSize?: number;
  compress?: 'gzip' | 'none';
  timeoutMs?: number;
  maxRetries?: number;
  maxRetryAgeMs?: number;
  traceSampleRatio?: number;
  alwaysReportErrorSpans?: boolean;
  maskKeys?: readonly string[] | string;
  enabled?: boolean;
  captureCaller?: CaptureCaller | string;
  host?: string;
  /** Flush pending records on `beforeExit` (default true). */
  flushOnExit?: boolean;
}

/** Fully validated configuration. */
export interface Config {
  readonly endpoint: string;
  readonly apiKey: string;
  readonly service: string;
  readonly instance: string;
  readonly env: string;
  readonly version: string;
  readonly minLevel: number;
  readonly batchMaxRecords: number;
  readonly batchMaxBytes: number;
  readonly flushIntervalMs: number;
  readonly queueSize: number;
  readonly compress: 'gzip' | 'none';
  readonly timeoutMs: number;
  readonly maxRetries: number;
  readonly maxRetryAgeMs: number;
  readonly traceSampleRatio: number;
  readonly alwaysReportErrorSpans: boolean;
  readonly maskKeys: readonly string[];
  readonly enabled: boolean;
  readonly captureCaller: CaptureCaller;
  readonly host: string;
  readonly lang: string;
  readonly sdk: string;
  readonly flushOnExit: boolean;
}

export function hostName(): string {
  try {
    return osHostname() || 'unknown';
  } catch {
    return 'unknown';
  }
}

/** The default `instance`: `<hostname>-<pid>`. */
export function defaultInstance(): string {
  return `${hostName()}-${process.pid}`;
}

function parseBool(value: unknown, fallback: boolean): boolean {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value !== 0;
  const text = String(value).trim().toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(text)) return true;
  if (['0', 'false', 'no', 'off'].includes(text)) return false;
  return fallback;
}

function parseList(value: unknown): readonly string[] {
  if (value === undefined || value === null) return DEFAULT_MASK_KEYS;
  const items = typeof value === 'string' ? value.split(',') : Array.from(value as Iterable<unknown>, String);
  return items.map((item) => item.trim()).filter((item) => item !== '');
}

function parseCaptureCaller(value: unknown): CaptureCaller {
  if (value === undefined || value === null) return 'auto';
  if (typeof value === 'boolean') return value;
  const text = String(value).trim().toLowerCase();
  if (['1', 'true', 'yes', 'on', 'always', 'all'].includes(text)) return true;
  if (['0', 'false', 'no', 'off', 'never', 'none'].includes(text)) return false;
  return 'auto';
}

function clampRatio(value: unknown): number {
  const ratio = Number(value);
  if (!Number.isFinite(ratio)) return 1;
  return Math.min(1, Math.max(0, ratio));
}

function posInt(value: unknown, fallback: number, min: number): number {
  const n = Math.trunc(Number(value));
  return Number.isFinite(n) ? Math.max(min, n) : fallback;
}

/**
 * Parse an environment duration: `500ms`, `1.5s`, `2m`, `1h`, or a bare number
 * of seconds. Returns milliseconds, or `undefined` when unparsable.
 */
export function parseDuration(text: string): number | undefined {
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h)?\s*$/i.exec(text);
  if (!match) return undefined;
  const n = Number(match[1]);
  switch ((match[2] ?? 's').toLowerCase()) {
    case 'ms':
      return n;
    case 'm':
      return n * 60_000;
    case 'h':
      return n * 3_600_000;
    default:
      return n * 1000;
  }
}

/** Read the `GOLOG_*` environment variables into options. */
export function optionsFromEnv(env: NodeJS.ProcessEnv = process.env, prefix: string = ENV_PREFIX): GologOptions {
  const get = (name: string): string | undefined => {
    const value = env[prefix + name];
    return value === undefined ? undefined : value;
  };
  const nonEmpty = (name: string): string | undefined => {
    const value = get(name);
    return value !== undefined && value.trim() !== '' ? value : undefined;
  };
  const out: GologOptions = {};
  const strings: Array<[keyof GologOptions, string]> = [
    ['endpoint', 'ENDPOINT'],
    ['apiKey', 'API_KEY'],
    ['service', 'SERVICE'],
    ['instance', 'INSTANCE'],
    ['env', 'ENV'],
    ['version', 'VERSION'],
    ['minLevel', 'MIN_LEVEL'],
    ['host', 'HOST'],
  ];
  for (const [key, name] of strings) {
    const value = nonEmpty(name);
    if (value !== undefined) (out as Record<string, unknown>)[key] = value;
  }
  const ints: Array<[keyof GologOptions, string]> = [
    ['batchMaxRecords', 'BATCH_MAX_RECORDS'],
    ['batchMaxBytes', 'BATCH_MAX_BYTES'],
    ['queueSize', 'QUEUE_SIZE'],
    ['maxRetries', 'MAX_RETRIES'],
  ];
  for (const [key, name] of ints) {
    const value = nonEmpty(name);
    if (value !== undefined && Number.isFinite(Number(value))) (out as Record<string, unknown>)[key] = Math.trunc(Number(value));
  }
  const durations: Array<[keyof GologOptions, string]> = [
    ['flushIntervalMs', 'FLUSH_INTERVAL'],
    ['timeoutMs', 'TIMEOUT'],
    ['maxRetryAgeMs', 'MAX_RETRY_AGE'],
  ];
  for (const [key, name] of durations) {
    const value = nonEmpty(name);
    const ms = value === undefined ? undefined : parseDuration(value);
    if (ms !== undefined) (out as Record<string, unknown>)[key] = ms;
  }
  const ratio = nonEmpty('TRACE_SAMPLE_RATIO');
  if (ratio !== undefined && Number.isFinite(Number(ratio))) out.traceSampleRatio = Number(ratio);
  const compress = get('COMPRESS');
  if (compress !== undefined) out.compress = compress.trim().toLowerCase() === 'none' ? 'none' : 'gzip';
  const maskKeys = get('MASK_KEYS');
  if (maskKeys !== undefined) out.maskKeys = maskKeys;
  const enabled = get('ENABLED');
  if (enabled !== undefined) out.enabled = parseBool(enabled, true);
  const always = get('ALWAYS_REPORT_ERROR_SPANS');
  if (always !== undefined) out.alwaysReportErrorSpans = parseBool(always, true);
  const caller = get('CAPTURE_CALLER');
  if (caller !== undefined) out.captureCaller = caller;
  return out;
}

/**
 * Build and validate a {@link Config}. Explicit `options` win over the
 * environment. Throws `Error` for an unusable configuration.
 */
export function resolveConfig(options: GologOptions = {}, env: NodeJS.ProcessEnv = process.env): Config {
  const defined = Object.fromEntries(Object.entries(options).filter(([, v]) => v !== undefined && v !== null));
  const o: GologOptions = { ...optionsFromEnv(env), ...defined };

  const endpoint = String(o.endpoint ?? '').trim();
  const apiKey = String(o.apiKey ?? '').trim();
  const service = String(o.service ?? '').trim();
  if (!endpoint) throw new Error('golog: endpoint is required (GOLOG_ENDPOINT)');
  if (!/^https?:\/\//i.test(endpoint)) throw new Error('golog: endpoint must start with http:// or https://');
  try {
    new URL(endpoint);
  } catch {
    throw new Error(`golog: invalid endpoint ${JSON.stringify(endpoint)}`);
  }
  if (!apiKey) throw new Error('golog: apiKey is required (GOLOG_API_KEY)');
  if (!/^[\x21-\x7e]+$/.test(apiKey)) throw new Error('golog: apiKey must be printable ASCII without whitespace');
  if (!service) throw new Error('golog: service is required (GOLOG_SERVICE)');
  if (!SERVICE_RE.test(service) || service === '.' || service === '..') {
    throw new Error(`golog: service must be 1..128 characters of [A-Za-z0-9._-], got ${JSON.stringify(service)}`);
  }
  const instance = String(o.instance ?? '').trim() || defaultInstance();
  if (instance.length > 128) throw new Error('golog: instance must be at most 128 characters');

  return Object.freeze({
    endpoint,
    apiKey,
    service,
    instance,
    env: String(o.env ?? '').trim(),
    version: String(o.version ?? '').trim(),
    minLevel: canonicalNumeric(o.minLevel ?? 'INFO'),
    batchMaxRecords: posInt(o.batchMaxRecords, 500, 1),
    batchMaxBytes: posInt(o.batchMaxBytes, 1 << 20, 1),
    flushIntervalMs: Math.max(1, Number(o.flushIntervalMs ?? 1000) || 1000),
    queueSize: posInt(o.queueSize, 10000, 1),
    compress: o.compress === 'none' ? 'none' : 'gzip',
    timeoutMs: Math.max(1, Number(o.timeoutMs ?? 5000) || 5000),
    maxRetries: posInt(o.maxRetries, 5, 0),
    maxRetryAgeMs: Math.max(0, Number(o.maxRetryAgeMs ?? 120_000) || 0),
    traceSampleRatio: clampRatio(o.traceSampleRatio ?? 1),
    alwaysReportErrorSpans: parseBool(o.alwaysReportErrorSpans, true),
    maskKeys: Object.freeze([...parseList(o.maskKeys)]),
    enabled: parseBool(o.enabled, true),
    captureCaller: parseCaptureCaller(o.captureCaller),
    host: String(o.host ?? '').trim() || hostName(),
    lang: LANG,
    sdk: SDK_RESOURCE,
    flushOnExit: parseBool(o.flushOnExit, true),
  });
}
