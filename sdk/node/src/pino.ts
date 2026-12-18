/**
 * pino integration: a destination stream that reports every log line to goLogs.
 *
 * ```ts
 * import pino from 'pino';
 * import { createPinoStream, pinoMixin } from '@wyeye/golog-sdk/pino';
 *
 * const logger = pino(
 *   { mixin: pinoMixin },
 *   pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]),
 * );
 * ```
 *
 * Fastify: `Fastify({ logger: { stream: pino.multistream([...]) } })`.
 */

import { type GologClient, defaultClient } from './client.js';
import type { LogRecord } from './encode.js';
import { buildError } from './fields.js';
import { canonicalLevel, pinoLevelToCanonical } from './level.js';
import { currentContext } from './trace.js';

export interface PinoStreamOptions {
  /** Report through this client instead of the default one. */
  client?: GologClient;
  /** Key holding the message (pino `messageKey`, default `msg`). */
  messageKey?: string;
  /** Key holding the serialized error (pino `errorKey`, default `err`). */
  errorKey?: string;
}

/** Anything pino accepts as a destination. */
export interface PinoStream {
  write(chunk: string): void;
}

const DROPPED_KEYS = new Set(['level', 'time', 'pid', 'hostname', 'name']);

function timestampUs(time: unknown): number {
  if (typeof time === 'number' && Number.isFinite(time)) {
    // pino's default `epochTime` is milliseconds; `unixTime` is whole seconds
    // (a millisecond clock only drops below 1e11 in 1973).
    return Math.round(time < 1e11 ? time * 1e6 : time * 1000);
  }
  if (typeof time === 'string') {
    const parsed = Date.parse(time);
    if (!Number.isNaN(parsed)) return parsed * 1000;
  }
  return Date.now() * 1000;
}

/** Translate one parsed pino line into a goLogs record. */
export function pinoLineToRecord(line: Record<string, unknown>, options: PinoStreamOptions = {}): LogRecord {
  const messageKey = options.messageKey ?? 'msg';
  const errorKey = options.errorKey ?? 'err';
  const level = line.level;
  const record: LogRecord = {
    ts_us: timestampUs(line.time),
    level: typeof level === 'number' ? pinoLevelToCanonical(level) : canonicalLevel(String(level ?? 'info')),
    msg: line[messageKey] === undefined || line[messageKey] === null ? '' : String(line[messageKey]),
  };
  if (typeof line.name === 'string' && line.name) record.logger = line.name;

  const fields: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(line)) {
    if (DROPPED_KEYS.has(key) || key === messageKey || key === errorKey) continue;
    if (key === 'trace_id' || key === 'span_id') continue;
    fields[key] = value;
  }
  if (Object.keys(fields).length > 0) record.fields = fields;

  const err = line[errorKey];
  if (err !== undefined && err !== null) record.error = buildError(err);

  // Prefer ids already in the line (pinoMixin); otherwise the context active at write time.
  const traceId = line.trace_id;
  if (typeof traceId === 'string' && traceId) {
    record.trace_id = traceId;
    if (typeof line.span_id === 'string') record.span_id = line.span_id;
  } else {
    const ctx = currentContext();
    if (ctx) {
      record.trace_id = ctx.traceId;
      record.span_id = ctx.spanId;
    }
  }
  return record;
}

/**
 * A pino destination reporting to goLogs. It never throws and never blocks;
 * lines pino writes synchronously are attributed to the tracing context that
 * is active when the log call happens.
 */
export function createPinoStream(options: PinoStreamOptions = {}): PinoStream {
  return {
    write(chunk: string): void {
      try {
        const client = options.client ?? defaultClient();
        if (!client || !client.accepting()) return;
        for (const text of String(chunk).split('\n')) {
          if (text.trim() === '') continue;
          let parsed: unknown;
          try {
            parsed = JSON.parse(text);
          } catch {
            continue; // not a JSON line (e.g. pino-pretty output): not ours
          }
          if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) continue;
          client.emitLog(pinoLineToRecord(parsed as Record<string, unknown>, options));
        }
      } catch {
        /* logging must never break the host application */
      }
    },
  };
}

/** pino `mixin`: puts the current `trace_id`/`span_id` into every line (stdout too). */
export function pinoMixin(): Record<string, string> {
  const ctx = currentContext();
  return ctx ? { trace_id: ctx.traceId, span_id: ctx.spanId } : {};
}
