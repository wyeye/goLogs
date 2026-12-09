/** The goLogs client: configuration, queues, sender and lifecycle. */

import { type Config, type GologOptions, defaultInstance, resolveConfig } from './config.js';
import { type LogRecord, type Resource, defaultResource, encodeLog } from './encode.js';
import { type ErrorInfo, MAX_FIELDS, buildError } from './fields.js';
import { DEBUG, ERROR, FATAL, INFO, type LevelInput, WARN, canonicalNumeric } from './level.js';
import * as lifecycle from './lifecycle.js';
import { getClient, setClient } from './registry.js';
import { Sender, type Hooks } from './sender.js';
import { type Span, type SpanOptions, type SpanSink, startSpan as startSpanImpl, withSpan as withSpanImpl } from './span.js';
import { Stats, type StatsSnapshot } from './stats.js';
import { currentContext } from './trace.js';
import { HttpTransport, type Poster } from './transport.js';

/** Extra structured data of a log call. `err`/`error` holding an `Error` becomes the record's `error`. */
export type LogFields = Record<string, unknown>;

type LogMethod = (message: string, fields?: LogFields) => void;

/** Parse the first user frame of a stack captured with `Error.captureStackTrace`. */
function callerFromStack(stack: string | undefined): string {
  if (!stack) return '';
  for (const line of stack.split('\n').slice(1)) {
    const match = /\(?((?:file:\/\/)?[^()\s]+):(\d+):\d+\)?$/.exec(line.trim());
    if (match) {
      const file = match[1]!.replace(/^file:\/\//, '');
      return `${file.slice(Math.max(file.lastIndexOf('/'), file.lastIndexOf('\\')) + 1)}:${match[2]}`;
    }
  }
  return '';
}

export class GologClient implements SpanSink {
  readonly config: Config;
  private readonly resource: Resource;
  private readonly statsStore = new Stats();
  private readonly sender: Sender;
  private isClosed = false;

  constructor(config: Config | GologOptions, hooks?: Hooks, poster?: Poster) {
    this.config = isResolved(config) ? config : resolveConfig(config);
    const c = this.config;
    this.resource = defaultResource({
      service: c.service,
      instance: c.instance,
      version: c.version,
      env: c.env,
      host: c.host,
      lang: c.lang,
      sdk: c.sdk,
    });
    this.sender = new Sender(c, this.resource, this.statsStore, poster ?? new HttpTransport(c.endpoint, c.apiKey, c.compress), hooks);
    lifecycle.register(this);
  }

  // ------------------------------------------------------------ properties
  get service(): string {
    return this.config.service;
  }
  get instance(): string {
    return this.config.instance;
  }
  get enabled(): boolean {
    return this.config.enabled;
  }
  get closed(): boolean {
    return this.isClosed;
  }
  get maskKeys(): readonly string[] {
    return this.config.maskKeys;
  }
  get traceSampleRatio(): number {
    return this.config.traceSampleRatio;
  }
  get alwaysReportErrorSpans(): boolean {
    return this.config.alwaysReportErrorSpans;
  }
  get minLevel(): number {
    return this.config.minLevel;
  }

  /** Whether new records are accepted right now. */
  accepting(): boolean {
    return !this.isClosed && this.config.enabled && !this.sender.isClosing();
  }

  // ---------------------------------------------------------------- ingest

  /** Offer one already encoded record to the sender (non-blocking). */
  submit(kind: 'log' | 'span', level: number, data: string): boolean {
    if (!this.accepting()) return false;
    return this.sender.offer(kind, level, data);
  }

  /**
   * Normalize, encode and enqueue one log record. Never throws; returns
   * whether the record was queued. Without `trace_id` the current tracing
   * context is attached.
   */
  emitLog(record: LogRecord): boolean {
    if (!this.accepting()) return false;
    try {
      const level = canonicalNumeric(record.level ?? 'INFO');
      if (level < this.config.minLevel) return false;
      let rec = record;
      if (!rec.trace_id) {
        const ctx = currentContext();
        if (ctx) rec = { ...rec, trace_id: ctx.traceId, span_id: ctx.spanId };
      }
      if (level >= WARN) {
        const dropped = this.sender.takeDroppedMarker();
        if (dropped > 0) {
          // The marker goes first so a record with MAX_FIELDS fields loses a user field, not the marker.
          const merged = new Map<string, unknown>([['dropped', dropped]]);
          const source: Iterable<[string, unknown]> = rec.fields instanceof Map ? rec.fields : Object.entries(rec.fields ?? {});
          for (const [key, value] of source) if (key !== 'dropped') merged.set(key, value);
          rec = { ...rec, fields: new Map(Array.from(merged).slice(0, MAX_FIELDS)) };
        }
      }
      return this.sender.offer('log', level, encodeLog(rec, this.config.maskKeys));
    } catch {
      this.statsStore.inc('internal_errors');
      return false;
    }
  }

  // ----------------------------------------------------------- direct API

  private write(level: LevelInput, message: string, fields: LogFields | undefined, skip: Function): void {
    try {
      if (!this.accepting()) return;
      const numeric = canonicalNumeric(level);
      if (numeric < this.config.minLevel) return;
      let error: ErrorInfo | undefined;
      let rest = fields;
      if (fields) {
        for (const key of ['err', 'error']) {
          if (key in fields && fields[key] instanceof Error) {
            error = buildError(fields[key]);
            rest = { ...fields };
            delete rest[key];
            break;
          }
        }
      }
      let caller = '';
      const setting = this.config.captureCaller;
      if (setting === true || (setting === 'auto' && numeric >= WARN)) {
        const holder: { stack?: string } = {};
        Error.captureStackTrace(holder, skip);
        caller = callerFromStack(holder.stack);
      }
      this.emitLog({
        ts_us: Date.now() * 1000,
        level: numeric,
        msg: message,
        caller,
        fields: rest,
        error,
      });
    } catch {
      this.statsStore.inc('internal_errors');
    }
  }

  /** `debug|info|warn|error|fatal(message, fields?)`; never throws. */
  readonly debug: LogMethod = (message, fields) => this.write(DEBUG, message, fields, this.debug);
  readonly info: LogMethod = (message, fields) => this.write(INFO, message, fields, this.info);
  readonly warn: LogMethod = (message, fields) => this.write(WARN, message, fields, this.warn);
  readonly error: LogMethod = (message, fields) => this.write(ERROR, message, fields, this.error);
  readonly fatal: LogMethod = (message, fields) => this.write(FATAL, message, fields, this.fatal);

  // --------------------------------------------------------------- tracing

  startSpan(name: string, options: Omit<SpanOptions, 'client'> = {}): Span {
    return startSpanImpl(name, { ...options, client: this });
  }

  withSpan<T>(name: string, fn: (span: Span) => T, options: Omit<SpanOptions, 'client'> = {}): T {
    return withSpanImpl(name, fn, { ...options, client: this });
  }

  // ------------------------------------------------------------- lifecycle

  /** Wait until everything queued has been handed to the transport. */
  flush(timeoutMs = 2000): Promise<boolean> {
    if (this.isClosed) return Promise.resolve(true);
    return this.sender.flush(timeoutMs);
  }

  /** Stop accepting records and drain best effort (idempotent). */
  close(timeoutMs = 1000): Promise<boolean> {
    if (this.isClosed) return this.sender.close(timeoutMs);
    this.isClosed = true;
    lifecycle.unregister(this);
    return this.sender.close(timeoutMs);
  }

  /** Snapshot of the SDK counters (docs/sdk-design.md §1.8). */
  stats(): StatsSnapshot {
    const [queued, pendingBatches, pendingBytes] = this.sender.state();
    return {
      ...this.statsStore.snapshot(),
      queued,
      pending_batches: pendingBatches,
      pending_bytes: pendingBytes,
      enabled: this.config.enabled,
      closed: this.isClosed,
      service: this.config.service,
      instance: this.resource.instance,
      sdk: this.resource.sdk ?? '',
    };
  }
}

function isResolved(config: Config | GologOptions): config is Config {
  return typeof (config as Config).sdk === 'string' && typeof (config as Config).lang === 'string' && Object.isFrozen(config);
}

// ------------------------------------------------------------- default client

/**
 * Create, install and return the process-wide client. `endpoint`, `apiKey` and
 * `service` may also come from the `GOLOG_*` environment variables.
 */
export function init(options: GologOptions = {}): GologClient {
  const client = new GologClient(resolveConfig(options));
  const previous = setClient(client);
  if (previous && previous !== client && !previous.closed) {
    void (previous as unknown as GologClient).close(1000);
  }
  return client;
}

/** The process-wide default client, or `undefined` before {@link init}. */
export function defaultClient(): GologClient | undefined {
  return getClient<GologClient>();
}

/** Flush the default client. */
export function flush(timeoutMs = 2000): Promise<boolean> {
  return defaultClient()?.flush(timeoutMs) ?? Promise.resolve(true);
}

/** Flush and close every live client (idempotent). */
export async function shutdown(timeoutMs = 1000): Promise<void> {
  setClient(undefined);
  await Promise.all(lifecycle.clients().map((client) => client.close(timeoutMs).catch(() => false)));
}

/** Snapshot of the default client's counters. */
export function stats(): StatsSnapshot | undefined {
  return defaultClient()?.stats();
}

export { defaultInstance };
