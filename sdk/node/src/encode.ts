/**
 * Canonical record encoding for protocol v1 request bodies.
 *
 * Implements docs/protocol.md §2/§3 and the omission rules of the cross-language
 * vectors (sdk/testdata/protocol/serialization.json):
 *
 * - empty optional strings are omitted (`trace_id`, `span_id`, `parent_span_id`,
 *   `logger`, `thread`, `caller`, `status_message`, `resource.version/env/...`);
 * - empty `fields`/`attrs` are omitted;
 * - `msg` is always present; `status` is omitted when `UNSET`; `kind` is always
 *   sent explicitly (`INTERNAL` included).
 */

import {
  type ErrorInfo,
  type FieldValue,
  type FieldsInput,
  MAX_CALLER_BYTES,
  MAX_LOGGER_BYTES,
  MAX_MSG_BYTES,
  MAX_NAME_BYTES,
  MAX_STACK_BYTES,
  MAX_STATUS_MESSAGE_BYTES,
  MAX_THREAD_BYTES,
  finalizeFields,
  sanitizeSurrogates,
  truncateMiddle,
  truncateUtf8,
} from './fields.js';
import { type LevelInput, canonicalLevel } from './level.js';
import { validSpanId, validTraceId } from './trace.js';
import { LANG, SDK_RESOURCE } from './version.js';

export const PROTOCOL_VERSION = 1;
export const LOGS_PATH = '/api/v1/ingest/logs';
export const SPANS_PATH = '/api/v1/ingest/spans';

export const SPAN_KINDS = ['INTERNAL', 'SERVER', 'CLIENT', 'PRODUCER', 'CONSUMER'] as const;
export const SPAN_STATUSES = ['UNSET', 'OK', 'ERROR'] as const;
export type SpanKind = (typeof SPAN_KINDS)[number];
export type SpanStatus = (typeof SPAN_STATUSES)[number];

/** The per-batch `resource` block (docs/protocol.md §2.1). */
export interface Resource {
  service: string;
  instance: string;
  version?: string;
  env?: string;
  host?: string;
  lang?: string;
  sdk?: string;
}

export function defaultResource(partial: Pick<Resource, 'service' | 'instance'> & Partial<Resource>): Resource {
  return { lang: LANG, sdk: SDK_RESOURCE, ...partial };
}

function resourceToObject(resource: Resource): Record<string, string> {
  const out: Record<string, string> = { service: resource.service, instance: resource.instance };
  for (const key of ['version', 'env', 'host', 'lang', 'sdk'] as const) {
    const value = resource[key];
    if (value) out[key] = value;
  }
  return out;
}

/** The SDK-internal (canonical) form of a log record. */
export interface LogRecord {
  /** Event time, UTC epoch microseconds. */
  ts_us: number;
  level: LevelInput;
  msg?: string | null;
  trace_id?: string;
  span_id?: string;
  logger?: string;
  thread?: string;
  caller?: string;
  fields?: FieldsInput;
  error?: ErrorInfo | null;
}

/** The SDK-internal (canonical) form of a span record. */
export interface SpanRecord {
  trace_id: string;
  span_id: string;
  parent_span_id?: string;
  name?: string | null;
  kind?: string;
  start_us: number;
  duration_us: number;
  status?: string;
  status_message?: string;
  attrs?: FieldsInput;
}

function optionalString(value: unknown, maxBytes: number): string {
  if (value === undefined || value === null) return '';
  const text = typeof value === 'string' ? value : String(value);
  return maxBytes > 0 ? truncateUtf8(text, maxBytes) : text;
}

function microseconds(value: unknown): number {
  const n = Math.trunc(Number(value));
  return Number.isFinite(n) ? n : 0;
}

/** Return the canonical wire form of one log record. */
export function normalizeLog(record: LogRecord, maskKeys: readonly string[]): Record<string, unknown> {
  let message = record.msg;
  if (message === undefined || message === null) message = '';
  else if (typeof message !== 'string') message = String(message);
  const out: Record<string, unknown> = {
    ts_us: microseconds(record.ts_us),
    level: canonicalLevel(record.level ?? 'INFO'),
    msg: truncateUtf8(message, MAX_MSG_BYTES),
  };

  const traceId = optionalString(record.trace_id, 32);
  const spanId = optionalString(record.span_id, 16);
  if (traceId && validTraceId(traceId)) {
    out.trace_id = traceId;
    if (spanId && validSpanId(spanId)) out.span_id = spanId;
  }
  const loggerName = optionalString(record.logger, MAX_LOGGER_BYTES);
  if (loggerName) out.logger = loggerName;
  const thread = optionalString(record.thread, MAX_THREAD_BYTES);
  if (thread) out.thread = thread;
  const caller = optionalString(record.caller, MAX_CALLER_BYTES);
  if (caller) out.caller = caller;

  if (record.fields) {
    const cleaned = finalizeFields(record.fields, maskKeys);
    if (Object.keys(cleaned).length > 0) out.fields = cleaned;
  }

  const error = record.error;
  if (error && typeof error === 'object') {
    const cleaned: Record<string, string> = {};
    if (error.type) cleaned.type = truncateUtf8(String(error.type), MAX_NAME_BYTES);
    if (error.message) cleaned.message = truncateUtf8(String(error.message), MAX_MSG_BYTES);
    if (error.stack) cleaned.stack = truncateMiddle(String(error.stack), MAX_STACK_BYTES);
    if (Object.keys(cleaned).length > 0) out.error = cleaned;
  }
  return out;
}

/** Return the canonical wire form of one span record. Throws on invalid ids. */
export function normalizeSpan(record: SpanRecord, maskKeys: readonly string[]): Record<string, unknown> {
  const traceId = optionalString(record.trace_id, 32);
  const spanId = optionalString(record.span_id, 16);
  if (!(validTraceId(traceId) && validSpanId(spanId))) {
    throw new TypeError('span needs a valid trace_id and span_id');
  }
  let status = String(record.status || 'UNSET').toUpperCase();
  if (!(SPAN_STATUSES as readonly string[]).includes(status)) status = 'UNSET';
  let kind = String(record.kind || 'INTERNAL').toUpperCase();
  if (!(SPAN_KINDS as readonly string[]).includes(kind)) kind = 'INTERNAL';
  const out: Record<string, unknown> = {
    trace_id: traceId,
    span_id: spanId,
    name: truncateUtf8(record.name === undefined || record.name === null ? '' : String(record.name), MAX_NAME_BYTES),
    kind,
    start_us: microseconds(record.start_us),
    duration_us: Math.max(0, microseconds(record.duration_us)),
  };
  const parent = optionalString(record.parent_span_id, 16);
  if (parent && validSpanId(parent)) out.parent_span_id = parent;
  if (status !== 'UNSET') out.status = status;
  const statusMessage = optionalString(record.status_message, MAX_STATUS_MESSAGE_BYTES);
  if (statusMessage) out.status_message = statusMessage;
  if (record.attrs) {
    const cleaned = finalizeFields(record.attrs, maskKeys);
    if (Object.keys(cleaned).length > 0) out.attrs = cleaned;
  }
  return out;
}

/** Encode one canonical log record as a JSON string. */
export function encodeLog(record: LogRecord, maskKeys: readonly string[]): string {
  return JSON.stringify(normalizeLog(record, maskKeys));
}

/** Encode one canonical span record as a JSON string. */
export function encodeSpan(record: SpanRecord, maskKeys: readonly string[]): string {
  return JSON.stringify(normalizeSpan(record, maskKeys));
}

export type BatchKind = 'log' | 'span';

/** The request body prefix up to (and including) the opening `[` of the items. */
export function bodyPrefix(kind: BatchKind, batchId: string, resource: Resource): string {
  const itemsKey = kind === 'span' ? 'spans' : 'logs';
  return (
    `{"v":${PROTOCOL_VERSION},"batch_id":${JSON.stringify(sanitizeSurrogates(batchId))}` +
    `,"resource":${JSON.stringify(resourceToObject(resource))},"${itemsKey}":[`
  );
}

/** Assemble a request body from already encoded items. */
export function buildBody(kind: BatchKind, batchId: string, resource: Resource, items: readonly string[]): string {
  return bodyPrefix(kind, batchId, resource) + items.join(',') + ']}';
}

/**
 * Normalize `records` and encode a complete request body. The protocol
 * conformance tests feed the vectors' `records` through this and compare with
 * their `expected_body`.
 */
export function encodeBodyFromRecords(
  kind: BatchKind,
  records: ReadonlyArray<LogRecord | SpanRecord>,
  batchId: string,
  resource: Resource,
  maskKeys: readonly string[] = [],
): string {
  const items = records.map((record) =>
    kind === 'span' ? encodeSpan(record as SpanRecord, maskKeys) : encodeLog(record as LogRecord, maskKeys),
  );
  return buildBody(kind, batchId, resource, items);
}

export type { FieldValue };
