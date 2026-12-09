/**
 * Canonical field values, masking and protocol limits.
 *
 * Implements docs/protocol.md §1.1 (`msg`/`error.stack`/`fields` limits) and
 * docs/sdk-design.md §1.2/§1.7 (`mask_keys`).
 */

// Protocol limits (docs/protocol.md §1.1).
export const MAX_MSG_BYTES = 32 * 1024;
export const MAX_STACK_BYTES = 32 * 1024;
export const MAX_FIELDS = 64;
export const MAX_FIELD_KEY_BYTES = 64;
export const MAX_FIELDS_BYTES = 16 * 1024;
export const MAX_NAME_BYTES = 255;
export const MAX_STATUS_MESSAGE_BYTES = 512;
export const MAX_CALLER_BYTES = 255;
export const MAX_LOGGER_BYTES = 255;
export const MAX_THREAD_BYTES = 128;

export const MASKED_VALUE = '***';

export const DEFAULT_MASK_KEYS: readonly string[] = [
  'password',
  'passwd',
  'secret',
  'token',
  'authorization',
  'card',
];

/** A canonical `fields`/`attrs` value: scalars keep their JSON type. */
export type FieldValue = string | number | boolean | null;

const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g;
const ANY_SURROGATE = /[\uD800-\uDFFF]/;

/**
 * Replace lone surrogate code units with U+FFFD. `JSON.stringify` would emit
 * them as `\udXXX` escapes, which are not valid UTF-8 text for the Collector.
 */
export function sanitizeSurrogates(value: string): string {
  if (value === '' || !ANY_SURROGATE.test(value)) return value;
  return value.replace(LONE_SURROGATE, '\uFFFD');
}

/** Cut `value` to at most `maxBytes` UTF-8 bytes without splitting a rune. */
export function truncateUtf8(value: string, maxBytes: number): string {
  if (maxBytes <= 0) return '';
  value = sanitizeSurrogates(value);
  // UTF-8 never needs fewer bytes than UTF-16 code units / 3, never more than 3x.
  if (value.length * 3 <= maxBytes) return value;
  const data = Buffer.from(value, 'utf8');
  if (data.length <= maxBytes) return value;
  let cut = maxBytes;
  while (cut > 0 && (data[cut]! & 0xc0) === 0x80) cut--;
  return data.subarray(0, cut).toString('utf8');
}

const TRUNCATION_MARKER = '\n... (truncated) ...\n';

/**
 * Cut `value` to `maxBytes`, keeping the head and the tail (stack traces keep
 * the exception line at the top and the application frames at the bottom).
 */
export function truncateMiddle(value: string, maxBytes: number): string {
  value = sanitizeSurrogates(value);
  if (value.length * 3 <= maxBytes) return value;
  const data = Buffer.from(value, 'utf8');
  if (data.length <= maxBytes) return value;
  const marker = Buffer.from(TRUNCATION_MARKER, 'ascii');
  const headBudget = Math.floor((maxBytes - marker.length) * 0.7);
  const tailBudget = maxBytes - marker.length - headBudget;
  if (headBudget <= 0 || tailBudget <= 0) return truncateUtf8(value, maxBytes);
  let headEnd = headBudget;
  while (headEnd > 0 && (data[headEnd]! & 0xc0) === 0x80) headEnd--;
  let tailStart = data.length - tailBudget;
  while (tailStart < data.length && (data[tailStart]! & 0xc0) === 0x80) tailStart++;
  return data.subarray(0, headEnd).toString('utf8') + TRUNCATION_MARKER + data.subarray(tailStart).toString('utf8');
}

function nonFinite(n: number): string {
  if (Number.isNaN(n)) return 'NaN';
  return n > 0 ? '+Inf' : '-Inf';
}

/**
 * `JSON.stringify` replacer that never throws: circular references become
 * `"[Circular]"`, bigint/NaN/Infinity become strings, Map/Set/Error are
 * rendered structurally.
 */
function makeReplacer(): (this: unknown, key: string, value: unknown) => unknown {
  const stack: unknown[] = [];
  return function replacer(this: unknown, _key: string, value: unknown): unknown {
    if (typeof value === 'bigint') return value.toString();
    if (typeof value === 'number' && !Number.isFinite(value)) return nonFinite(value);
    if (typeof value === 'string') return sanitizeSurrogates(value);
    if (typeof value === 'function' || typeof value === 'symbol') return String(value);
    if (typeof value !== 'object' || value === null) return value;
    // Keep `stack` equal to the chain of ancestors of `this`.
    while (stack.length > 0 && stack[stack.length - 1] !== this) stack.pop();
    if (stack.includes(value)) return '[Circular]';
    stack.push(value);
    let converted: unknown = value;
    if (value instanceof Map) converted = Object.fromEntries(value);
    else if (value instanceof Set) converted = Array.from(value);
    else if (value instanceof Error) {
      converted = { name: value.name, message: value.message, ...(value as unknown as Record<string, unknown>) };
    } else if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
      return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('utf8');
    }
    // Children see the converted object as `this`, so it must be the stack top.
    if (converted !== value) stack.push(converted);
    return converted;
  };
}

/** Serialize `value` as compact JSON; never throws. */
export function compactJson(value: unknown): string {
  try {
    const out = JSON.stringify(value, makeReplacer());
    return out === undefined ? 'null' : out;
  } catch {
    try {
      return String(value);
    } catch {
      return '[unserializable]';
    }
  }
}

/**
 * Convert an arbitrary attribute value into a canonical field value.
 *
 * Scalars keep their JSON type; nested objects/arrays are serialized to a
 * compact JSON string; anything else is rendered with `String()`
 * (docs/protocol.md §2.2).
 */
export function canonicalValue(value: unknown): FieldValue {
  if (value === null || value === undefined) return null;
  switch (typeof value) {
    case 'boolean':
      return value;
    case 'string':
      return sanitizeSurrogates(value);
    case 'number':
      return Number.isFinite(value) ? value : nonFinite(value);
    case 'bigint':
      return value.toString();
    case 'symbol':
    case 'function':
      return String(value);
    default:
      break;
  }
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? 'Invalid Date' : value.toISOString();
  if (value instanceof Error) return sanitizeSurrogates(String(value));
  if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
    return sanitizeSurrogates(Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('utf8'));
  }
  if (value instanceof URL) return value.href;
  return compactJson(value);
}

function isMasked(key: string, maskKeys: readonly string[]): boolean {
  const lowered = key.toLowerCase();
  for (const raw of maskKeys) {
    const mask = raw.trim().toLowerCase();
    if (mask === '') continue;
    if (lowered === mask || lowered.endsWith('.' + mask)) return true;
  }
  return false;
}

function encodedSize(key: string, value: FieldValue): number {
  return Buffer.byteLength(JSON.stringify(key)) + 1 + Buffer.byteLength(JSON.stringify(value));
}

export type FieldsInput = Record<string, unknown> | Map<string, unknown> | undefined | null;

/**
 * Apply masking and the `fields` limits, preserving insertion order:
 *
 * - keys longer than 64 bytes are dropped;
 * - keys matching `maskKeys` (case-insensitive exact or dotted suffix) get `***`;
 * - `undefined` values are skipped;
 * - at most 64 fields and 16 KiB of serialized key/value bytes are kept.
 */
export function finalizeFields(
  fields: FieldsInput,
  maskKeys: readonly string[] = DEFAULT_MASK_KEYS,
): Record<string, FieldValue> {
  // Null prototype: keys such as `__proto__`/`constructor` are plain data, they must
  // neither be swallowed nor count as "already present".
  const out = Object.create(null) as Record<string, FieldValue>;
  if (!fields) return out;
  const entries: Iterable<[string, unknown]> = fields instanceof Map ? fields.entries() : Object.entries(fields);
  let count = 0;
  let total = 0;
  for (const [rawKey, rawValue] of entries) {
    if (rawValue === undefined) continue;
    const key = sanitizeSurrogates(String(rawKey));
    if (Buffer.byteLength(key) > MAX_FIELD_KEY_BYTES) continue;
    const value: FieldValue = isMasked(key, maskKeys) ? MASKED_VALUE : canonicalValue(rawValue);
    const size = encodedSize(key, value);
    if (count >= MAX_FIELDS || total + size > MAX_FIELDS_BYTES) continue;
    if (!(key in out)) count++;
    out[key] = value;
    total += size;
  }
  return out;
}

/** The protocol `error` object. */
export interface ErrorInfo {
  type?: string;
  message?: string;
  stack?: string;
}

const MAX_CAUSE_DEPTH = 5;

function errorTypeName(err: Error): string {
  const ctorName = (err.constructor as { name?: string } | undefined)?.name ?? '';
  // A subclass that forgot to set `name` still reports its class name.
  if (err.name && err.name !== 'Error') return err.name;
  return ctorName || err.name || 'Error';
}

/** Render an error and its `cause` chain as one stack string. */
function stackWithCauses(err: Error): string {
  const parts: string[] = [];
  const seen = new Set<unknown>();
  let current: unknown = err;
  for (let depth = 0; depth <= MAX_CAUSE_DEPTH && current instanceof Error && !seen.has(current); depth++) {
    seen.add(current);
    const text = current.stack || `${current.name}: ${current.message}`;
    parts.push(depth === 0 ? text : 'Caused by: ' + text);
    current = (current as { cause?: unknown }).cause;
  }
  return parts.join('\n');
}

/**
 * Build a protocol `error` object from anything that was thrown. `Error`s
 * report their class name, message and stack (including the `cause` chain).
 */
export function buildError(thrown: unknown): ErrorInfo | undefined {
  if (thrown === null || thrown === undefined) return undefined;
  const out: ErrorInfo = {};
  if (thrown instanceof Error) {
    out.type = truncateUtf8(errorTypeName(thrown), MAX_NAME_BYTES);
    if (thrown.message) out.message = truncateUtf8(thrown.message, MAX_MSG_BYTES);
    const stack = stackWithCauses(thrown);
    if (stack) out.stack = truncateMiddle(stack, MAX_STACK_BYTES);
  } else if (typeof thrown === 'string') {
    out.type = 'string';
    if (thrown) out.message = truncateUtf8(thrown, MAX_MSG_BYTES);
  } else if (typeof thrown === 'object') {
    const obj = thrown as Record<string, unknown>;
    const type = obj.type ?? obj.name ?? obj.code;
    out.type = truncateUtf8(typeof type === 'string' && type ? type : 'object', MAX_NAME_BYTES);
    const message = obj.message ?? compactJson(thrown);
    out.message = truncateUtf8(String(message), MAX_MSG_BYTES);
    if (typeof obj.stack === 'string' && obj.stack) out.stack = truncateMiddle(obj.stack, MAX_STACK_BYTES);
  } else {
    out.type = typeof thrown;
    out.message = truncateUtf8(String(thrown), MAX_MSG_BYTES);
  }
  return out.type || out.message || out.stack ? out : undefined;
}
