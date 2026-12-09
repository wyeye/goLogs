/** W3C Trace Context handling and the current tracing context (AsyncLocalStorage). */

import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';

export const TRACEPARENT_HEADER = 'traceparent';
export const TRACESTATE_HEADER = 'tracestate';
export const TRACE_ID_HEADER = 'X-Trace-Id';

const HEX_LOWER = /^[0-9a-f]+$/;
const ZERO_TRACE_ID = '0'.repeat(32);
const ZERO_SPAN_ID = '0'.repeat(16);

export function validTraceId(value: unknown): value is string {
  return typeof value === 'string' && value.length === 32 && value !== ZERO_TRACE_ID && HEX_LOWER.test(value);
}

export function validSpanId(value: unknown): value is string {
  return typeof value === 'string' && value.length === 16 && value !== ZERO_SPAN_ID && HEX_LOWER.test(value);
}

function randomHex(nbytes: number): string {
  for (;;) {
    const value = randomBytes(nbytes).toString('hex');
    if (/[^0]/.test(value)) return value;
  }
}

/** A random, non-zero 128-bit trace id in lowercase hex. */
export function newTraceId(): string {
  return randomHex(16);
}

/** A random, non-zero 64-bit span id in lowercase hex. */
export function newSpanId(): string {
  return randomHex(8);
}

/** The cross-process tracing context (docs/protocol.md §7). */
export interface TraceContext {
  readonly traceId: string;
  /** Empty when only the trace is known. */
  readonly spanId: string;
  readonly sampled: boolean;
  /** Raw W3C `tracestate` value, propagated opaquely. */
  readonly tracestate: string;
}

export function makeContext(traceId: string, spanId = '', sampled = true, tracestate = ''): TraceContext {
  return { traceId, spanId, sampled, tracestate };
}

export function isValidContext(context: TraceContext): boolean {
  if (!validTraceId(context.traceId)) return false;
  return context.spanId === '' || validSpanId(context.spanId);
}

/** Render `context` as a W3C `traceparent` value (`''` when invalid). */
export function formatTraceparent(context: TraceContext): string {
  if (!isValidContext(context)) return '';
  const spanId = context.spanId || ZERO_SPAN_ID;
  if (spanId === ZERO_SPAN_ID) return '';
  return `00-${context.traceId}-${spanId}-${context.sampled ? '01' : '00'}`;
}

/**
 * Parse a W3C `traceparent` header value.
 *
 * `version(2)-trace_id(32)-parent_id(16)-flags(2)`; lowercase hex only and
 * neither id may be all zero. Version `00` is exactly 55 characters; a higher
 * version (except `ff`) is accepted and trailing fields are ignored.
 */
export function parseTraceparent(value: unknown): TraceContext | undefined {
  if (typeof value !== 'string' || value.length < 55) return undefined;
  if (value[2] !== '-' || value[35] !== '-' || value[52] !== '-') return undefined;
  const versionHex = value.slice(0, 2);
  if (!HEX_LOWER.test(versionHex)) return undefined;
  const version = parseInt(versionHex, 16);
  if (version === 0xff) return undefined;
  if (version === 0 && value.length !== 55) return undefined;
  if (version > 0 && value.length > 55 && value[55] !== '-') return undefined;
  const traceId = value.slice(3, 35);
  const spanId = value.slice(36, 52);
  if (!validTraceId(traceId) || !validSpanId(spanId)) return undefined;
  const flags = value.slice(53, 55);
  if (!HEX_LOWER.test(flags)) return undefined;
  return makeContext(traceId, spanId, (parseInt(flags, 16) & 1) === 1);
}

const storage = new AsyncLocalStorage<TraceContext | undefined>();

/** The current tracing context, or `undefined`. */
export function currentContext(): TraceContext | undefined {
  return storage.getStore();
}

/** Run `fn` with `context` as the current tracing context. */
export function runWithContext<T>(context: TraceContext | undefined, fn: () => T): T {
  return storage.run(context, fn);
}

/** The underlying storage (adapters bind callbacks to it). */
export function contextStorage(): AsyncLocalStorage<TraceContext | undefined> {
  return storage;
}

/** Decide root sampling deterministically from the trace id (head sampling). */
export function sampledByRatio(traceId: string, ratio: number): boolean {
  if (ratio >= 1) return true;
  if (ratio <= 0) return false;
  const value = parseInt(traceId.slice(0, 13), 16); // 52 bits: exact in a double
  if (!Number.isFinite(value)) return true;
  return value / 0x10000000000000 < ratio;
}

type HeaderValue = string | readonly string[] | number | undefined | null;

/** Anything header-like: a plain object (node `IncomingHttpHeaders`) or `Headers`. */
export type HeadersLike =
  | { get(name: string): string | null }
  | Record<string, HeaderValue>
  | Iterable<[string, string]>;

function headerValue(headers: HeadersLike | undefined | null, name: string): string | undefined {
  if (!headers) return undefined;
  const lowered = name.toLowerCase();
  const maybeGet = (headers as { get?: unknown }).get;
  if (typeof maybeGet === 'function') {
    const value = (headers as { get(n: string): string | null }).get(name);
    return value === null || value === undefined ? undefined : String(value);
  }
  if (typeof (headers as { [Symbol.iterator]?: unknown })[Symbol.iterator] === 'function') {
    for (const pair of headers as Iterable<[string, string]>) {
      if (String(pair[0]).toLowerCase() === lowered) return String(pair[1]);
    }
    return undefined;
  }
  const record = headers as Record<string, HeaderValue>;
  let raw: HeaderValue = record[lowered];
  if (raw === undefined) {
    for (const key of Object.keys(record)) {
      if (key.toLowerCase() === lowered) {
        raw = record[key];
        break;
      }
    }
  }
  if (raw === undefined || raw === null) return undefined;
  // Repeated headers are combined with commas (RFC 9110); a repeated `traceparent` then fails to parse, as W3C requires.
  if (Array.isArray(raw)) return raw.length > 0 ? raw.join(',') : undefined;
  return String(raw);
}

/**
 * Extract a valid {@link TraceContext} from `traceparent`. An existing
 * `tracestate` is carried along opaquely.
 */
export function extract(headers: HeadersLike | undefined | null): TraceContext | undefined {
  const parsed = parseTraceparent(headerValue(headers, TRACEPARENT_HEADER));
  if (!parsed) return undefined;
  const tracestate = headerValue(headers, TRACESTATE_HEADER);
  return tracestate ? makeContext(parsed.traceId, parsed.spanId, parsed.sampled, tracestate) : parsed;
}

/** A mutable header bag: a plain object or a `Headers` instance. */
export type MutableHeaders = Record<string, unknown> | { set(name: string, value: string): void; delete(name: string): void };

/**
 * Write the `traceparent` header for `context` (default: current). Nothing
 * happens when there is no valid context. Returns `headers` for chaining.
 */
export function inject<H extends MutableHeaders>(headers: H, context: TraceContext | undefined = currentContext()): H {
  if (!headers || !context) return headers;
  const value = formatTraceparent(context);
  if (!value) return headers;
  const h = headers as { set?: unknown; delete?: unknown };
  if (typeof h.set === 'function' && typeof h.delete === 'function') {
    const bag = headers as { set(n: string, v: string): void; delete(n: string): void };
    bag.set(TRACEPARENT_HEADER, value);
    if (context.tracestate) bag.set(TRACESTATE_HEADER, context.tracestate);
    else bag.delete(TRACESTATE_HEADER);
  } else {
    const record = headers as Record<string, unknown>;
    record[TRACEPARENT_HEADER] = value;
    if (context.tracestate) record[TRACESTATE_HEADER] = context.tracestate;
    else delete record[TRACESTATE_HEADER];
  }
  return headers;
}

/** `[traceId, parentSpanId, sampled]` for a new span below `parent`. */
export function contextFromParent(parent: TraceContext | undefined, ratio: number): [string, string, boolean] {
  if (parent && validTraceId(parent.traceId)) {
    return [parent.traceId, validSpanId(parent.spanId) ? parent.spanId : '', parent.sampled];
  }
  const traceId = newTraceId();
  return [traceId, '', sampledByRatio(traceId, ratio)];
}
