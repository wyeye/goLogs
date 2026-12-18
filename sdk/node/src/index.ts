/**
 * goLogs Node.js SDK.
 *
 * A dependency-free client for the goLogs Collector (protocol v1): a bounded,
 * batching, retrying reporting pipeline, an `AsyncLocalStorage` based tracing
 * API and optional adapters (`@wyeye/golog-sdk/pino`, `@wyeye/golog-sdk/fastify`,
 * `@wyeye/golog-sdk/http`, `@wyeye/golog-sdk/fetch`).
 *
 * ```ts
 * import * as golog from '@wyeye/golog-sdk';
 * golog.init({ endpoint: 'https://logs.example.com', apiKey: 'gl_prod_xxx', service: 'order-svc' });
 * await golog.withSpan('create_order', async () => {
 *   golog.defaultClient()!.error('create order failed', { orderId: 1 });
 * });
 * await golog.shutdown();
 * ```
 *
 * The SDK never blocks the caller and never throws from logging paths
 * (docs/sdk-design.md §1).
 */

export { GologClient, defaultClient, flush, init, shutdown, stats } from './client.js';
export type { LogFields } from './client.js';
export { ENV_PREFIX, defaultInstance, optionsFromEnv, parseDuration, resolveConfig } from './config.js';
export type { CaptureCaller, Config, GologOptions } from './config.js';
export {
  LOGS_PATH,
  PROTOCOL_VERSION,
  SPANS_PATH,
  SPAN_KINDS,
  SPAN_STATUSES,
  buildBody,
  encodeBodyFromRecords,
  encodeLog,
  encodeSpan,
  normalizeLog,
  normalizeSpan,
} from './encode.js';
export type { BatchKind, LogRecord, Resource, SpanKind, SpanRecord, SpanStatus } from './encode.js';
export {
  DEFAULT_MASK_KEYS,
  MAX_FIELDS,
  MAX_FIELDS_BYTES,
  MAX_FIELD_KEY_BYTES,
  MAX_MSG_BYTES,
  MAX_STACK_BYTES,
  buildError,
  finalizeFields,
} from './fields.js';
export type { ErrorInfo, FieldValue } from './fields.js';
export { DEBUG, ERROR, FATAL, INFO, LEVEL_NAMES, WARN, canonicalLevel, canonicalNumeric, pinoLevelToCanonical } from './level.js';
export type { LevelInput, LevelName } from './level.js';
export { getClient, setClient } from './registry.js';
export type { Hooks, SenderConfig } from './sender.js';
export { Span, startSpan, withSpan } from './span.js';
export type { SpanOptions, SpanSink } from './span.js';
export type { Counters, StatsSnapshot } from './stats.js';
export {
  TRACEPARENT_HEADER,
  TRACESTATE_HEADER,
  TRACE_ID_HEADER,
  currentContext,
  extract,
  formatTraceparent,
  inject,
  newSpanId,
  newTraceId,
  parseTraceparent,
  runWithContext,
} from './trace.js';
export type { HeadersLike, MutableHeaders, TraceContext } from './trace.js';
export { HttpTransport } from './transport.js';
export type { Poster, Result } from './transport.js';
export { isValidBatchId, newBatchId } from './ulid.js';
export { LANG, SDK_NAME, SDK_RESOURCE, VERSION } from './version.js';
