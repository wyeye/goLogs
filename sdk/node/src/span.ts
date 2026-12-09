/** Spans and the `withSpan` helper. */

import { type SpanKind, type SpanStatus, SPAN_KINDS, SPAN_STATUSES, encodeSpan } from './encode.js';
import { MAX_STATUS_MESSAGE_BYTES, canonicalValue, truncateUtf8, buildError } from './fields.js';
import { ERROR as ERROR_LEVEL, INFO as INFO_LEVEL } from './level.js';
import { getClient } from './registry.js';
import {
  type TraceContext,
  contextFromParent,
  currentContext,
  makeContext,
  newSpanId,
  runWithContext,
  validTraceId,
} from './trace.js';

/** What a span needs from the client that reports it. */
export interface SpanSink {
  readonly traceSampleRatio: number;
  readonly alwaysReportErrorSpans: boolean;
  readonly maskKeys: readonly string[];
  readonly enabled: boolean;
  submit(kind: 'log' | 'span', level: number, data: string): boolean;
}

export interface SpanOptions {
  /** Default `INTERNAL`. */
  kind?: SpanKind;
  attributes?: Record<string, unknown>;
  /**
   * Parent context. `undefined` (default) uses the current context, `null`
   * starts a new root trace.
   */
  parent?: TraceContext | null;
  /** Report through this client instead of the default one. */
  client?: SpanSink;
}

function nowUs(): number {
  return Date.now() * 1000;
}

/**
 * An in-flight operation of a trace. Create spans with {@link startSpan} /
 * {@link withSpan}; call {@link Span.end} exactly once (further calls are
 * no-ops). The span is reported when it ends and is sampled (or failed while
 * `alwaysReportErrorSpans` is on).
 */
export class Span {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string;
  readonly kind: SpanKind;
  readonly sampled: boolean;

  private _name: string;
  private _status: SpanStatus = 'UNSET';
  private _statusMessage = '';
  private _ended = false;
  private readonly tracestate: string;
  private readonly startUs = nowUs();
  private readonly startMono = performance.now();
  private readonly attrs: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  private recorded: unknown;

  constructor(
    private readonly sink: SpanSink | undefined,
    name: string,
    options: Omit<SpanOptions, 'client'> = {},
  ) {
    const kind = options.kind ?? 'INTERNAL';
    if (!(SPAN_KINDS as readonly string[]).includes(kind)) throw new TypeError(`invalid span kind ${String(kind)}`);
    this.kind = kind;
    const parent = options.parent === undefined ? currentContext() : (options.parent ?? undefined);
    const [traceId, parentSpanId, sampled] = contextFromParent(parent, sink?.traceSampleRatio ?? 1);
    this.traceId = traceId;
    this.parentSpanId = parentSpanId;
    this.spanId = newSpanId();
    this.sampled = sampled;
    // Only a valid parent contributes tracestate: an invalid context starts a
    // brand new trace, which must not inherit an unrelated state.
    this.tracestate = parent && validTraceId(parent.traceId) ? parent.tracestate : '';
    this._name = name ?? '';
    if (options.attributes) this.setAttributes(options.attributes);
  }

  get name(): string {
    return this._name;
  }

  get status(): SpanStatus {
    return this._status;
  }

  get ended(): boolean {
    return this._ended;
  }

  /** The {@link TraceContext} of this span (make it current to parent children). */
  context(): TraceContext {
    return makeContext(this.traceId, this.spanId, this.sampled, this.tracestate);
  }

  /** Record one attribute (nested values become compact JSON strings). */
  setAttribute(key: string, value: unknown): this {
    if (!this._ended) this.attrs[String(key)] = canonicalValue(value);
    return this;
  }

  setAttributes(attributes: Record<string, unknown> | undefined): this {
    if (attributes) for (const [key, value] of Object.entries(attributes)) this.setAttribute(key, value);
    return this;
  }

  hasAttribute(key: string): boolean {
    return String(key) in this.attrs;
  }

  /** Replace the span name (adapters do this once routing resolved). */
  updateName(name: string): this {
    if (!this._ended) this._name = name ?? '';
    return this;
  }

  setStatus(status: SpanStatus, message = ''): this {
    const normalized = String(status || 'UNSET').toUpperCase() as SpanStatus;
    if (!SPAN_STATUSES.includes(normalized)) throw new TypeError(`invalid span status ${String(status)}`);
    if (this._ended) return this;
    this._status = normalized;
    if (message) this._statusMessage = truncateUtf8(String(message), MAX_STATUS_MESSAGE_BYTES);
    return this;
  }

  /**
   * Mark the span as failed and record the exception type/message. `message`
   * overrides the rendered text (adapters pass a sanitized message for
   * transport errors, whose default text embeds the request URL).
   */
  recordException(error: unknown, message?: string): this {
    if (error === undefined || error === null || this._ended) return this;
    const info = buildError(error);
    const text = message ?? info?.message ?? String(error);
    this.setStatus('ERROR', text);
    this.setAttribute('error.type', info?.type ?? 'Error');
    this.setAttribute('error.message', text);
    this.recorded = error;
    return this;
  }

  /** Whether `recordException` was already called with this exact value. */
  hasRecorded(error: unknown): boolean {
    return this.recorded !== undefined && this.recorded === error;
  }

  /** Run `fn` with this span as the current context. */
  run<T>(fn: () => T): T {
    return runWithContext(this.context(), fn);
  }

  /** Finish the span; the first call reports, later calls are no-ops. */
  end(): void {
    if (this._ended) return;
    this._ended = true;
    const sink = this.sink;
    if (!sink || !sink.enabled) return;
    const durationUs = Math.max(0, Math.round((performance.now() - this.startMono) * 1000));
    const report = this.sampled || (this._status === 'ERROR' && sink.alwaysReportErrorSpans);
    if (!report) return;
    try {
      const data = encodeSpan(
        {
          trace_id: this.traceId,
          span_id: this.spanId,
          parent_span_id: this.parentSpanId,
          name: this._name,
          kind: this.kind,
          start_us: this.startUs,
          duration_us: durationUs,
          status: this._status,
          status_message: this._statusMessage,
          attrs: this.attrs as Record<string, unknown>,
        },
        sink.maskKeys,
      );
      sink.submit('span', this._status === 'ERROR' ? ERROR_LEVEL : INFO_LEVEL, data);
    } catch {
      /* encoding must never break the application */
    }
  }
}

/** Start a span below the current (or `options.parent`) context. Does not make it current. */
export function startSpan(name: string, options: SpanOptions = {}): Span {
  const sink = options.client ?? getClient();
  return new Span(sink, name, options);
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return value !== null && (typeof value === 'object' || typeof value === 'function') && typeof (value as { then?: unknown }).then === 'function';
}

/**
 * Run `fn` inside a new span: the span is current for everything `fn` starts
 * (including awaited work), exceptions/rejections are recorded and rethrown,
 * and the span ends when `fn` returns / settles.
 */
export function withSpan<T>(name: string, fn: (span: Span) => T, options: SpanOptions = {}): T {
  const span = startSpan(name, options);
  return span.run(() => {
    let result: T;
    try {
      result = fn(span);
    } catch (err) {
      span.recordException(err);
      span.end();
      throw err;
    }
    if (isPromiseLike(result)) {
      return (result as unknown as Promise<unknown>).then(
        (value) => {
          span.end();
          return value;
        },
        (err: unknown) => {
          span.recordException(err);
          span.end();
          throw err;
        },
      ) as unknown as T;
    }
    span.end();
    return result;
  });
}
