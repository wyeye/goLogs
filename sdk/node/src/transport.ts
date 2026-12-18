/**
 * HTTP transport for protocol v1 ingestion requests (docs/protocol.md §1, §4).
 *
 * Built on `node:http`/`node:https` + `node:zlib` (no dependencies). It
 * deliberately does NOT use the global `fetch`: the `@wyeye/golog-sdk/fetch`
 * instrumentation patches it, and the SDK must never trace its own traffic.
 */

import http from 'node:http';
import https from 'node:https';
import { gzip } from 'node:zlib';

import { SDK_RESOURCE } from './version.js';

/** Read at most this much of a response body (error messages are tiny). */
export const MAX_RESPONSE_BYTES = 64 * 1024;

/** Outcome of one HTTP delivery attempt. */
export interface Result {
  status: number;
  ok: boolean;
  /** Seconds from a `Retry-After` header (429 only), `0` when absent. */
  retryAfter: number;
  /** `X-Golog-Reason` header or the error body's `code message`. */
  reason: string;
  /** Number of records the Collector rejected in a 2xx response. */
  rejected: number;
  /** Set for network errors / timeouts / aborts. */
  error?: string;
}

export function emptyResult(): Result {
  return { status: 0, ok: false, retryAfter: 0, reason: '', rejected: 0 };
}

export function describeResult(result: Result): string {
  if (result.error) return result.error;
  if (result.reason) return `HTTP ${result.status}: ${result.reason}`;
  return `HTTP ${result.status}`;
}

/** Parse `Retry-After` as seconds or an HTTP date; `0` when unusable. */
export function parseRetryAfter(value: string | undefined | null): number {
  if (!value) return 0;
  const text = value.trim();
  if (!text) return 0;
  const seconds = Number(text);
  if (Number.isFinite(seconds)) return Math.max(0, seconds);
  const when = Date.parse(text);
  if (Number.isNaN(when)) return 0;
  return Math.max(0, (when - Date.now()) / 1000);
}

function gzipAsync(data: Buffer): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    gzip(data, { level: 6 }, (err, out) => (err ? reject(err) : resolve(out)));
  });
}

function countRejected(raw: Buffer): number {
  try {
    const doc = JSON.parse(raw.toString('utf8')) as { rejected?: unknown };
    return Array.isArray(doc?.rejected) ? doc.rejected.length : 0;
  } catch {
    return 0;
  }
}

function errorReason(raw: Buffer): string {
  try {
    const doc = JSON.parse(raw.toString('utf8')) as { error?: { code?: unknown; message?: unknown } };
    const error = doc?.error;
    if (!error || typeof error !== 'object') return '';
    return `${String(error.code ?? '').trim()} ${String(error.message ?? '').trim()}`.trim();
  } catch {
    return '';
  }
}

/** Anything that can deliver one batch (the sender only needs this). */
export interface Poster {
  post(path: string, body: string, batchId: string, timeoutMs: number, signal?: AbortSignal): Promise<Result>;
  close?(): void;
}

export class HttpTransport implements Poster {
  private readonly isHttps: boolean;
  private readonly hostname: string;
  private readonly port: number | undefined;
  private readonly basePath: string;
  private readonly agent: http.Agent;
  private readonly compress: boolean;

  constructor(
    endpoint: string,
    private readonly apiKey: string,
    compress: 'gzip' | 'none' = 'gzip',
  ) {
    const url = new URL(endpoint);
    this.isHttps = url.protocol === 'https:';
    // `URL.hostname` keeps the brackets of an IPv6 literal; node:http wants them stripped.
    this.hostname = url.hostname.replace(/^\[|\]$/g, '');
    this.port = url.port ? Number(url.port) : undefined;
    this.basePath = url.pathname.replace(/\/+$/, '');
    this.compress = compress === 'gzip';
    const options = { keepAlive: true, maxSockets: 2, maxFreeSockets: 2 };
    this.agent = this.isHttps ? new https.Agent(options) : new http.Agent(options);
  }

  close(): void {
    this.agent.destroy();
  }

  /** POST `body` to `path` and interpret the response. Never rejects. */
  async post(path: string, body: string, batchId: string, timeoutMs: number, signal?: AbortSignal): Promise<Result> {
    let payload: Buffer;
    try {
      const raw = Buffer.from(body, 'utf8');
      payload = this.compress ? await gzipAsync(raw) : raw;
    } catch (err) {
      return { ...emptyResult(), error: `encode: ${(err as Error).message}` };
    }
    const first = await this.attempt(path, payload, batchId, timeoutMs, signal);
    // A kept-alive socket the server already closed fails with ECONNRESET
    // before any response byte: that is not a delivery attempt, retry once.
    if (first.staleSocket && !signal?.aborted) {
      return (await this.attempt(path, payload, batchId, timeoutMs, signal)).result;
    }
    return first.result;
  }

  private attempt(
    path: string,
    payload: Buffer,
    batchId: string,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<{ result: Result; staleSocket: boolean }> {
    return new Promise((resolve) => {
      let settled = false;
      let timer: NodeJS.Timeout | undefined;
      let req: http.ClientRequest | undefined;
      let gotResponse = false;
      const done = (result: Result, staleSocket = false): void => {
        if (settled) return;
        settled = true;
        if (timer) clearTimeout(timer);
        signal?.removeEventListener('abort', onAbort);
        resolve({ result, staleSocket });
      };
      const fail = (message: string): void => {
        done({ ...emptyResult(), error: message }, !gotResponse && !!req?.reusedSocket && /ECONNRESET|EPIPE|socket hang up/i.test(message));
        req?.destroy();
      };
      const onAbort = (): void => fail('aborted');

      if (signal?.aborted) {
        done({ ...emptyResult(), error: 'aborted' });
        return;
      }
      signal?.addEventListener('abort', onAbort, { once: true });

      const headers: Record<string, string | number> = {
        Authorization: 'Bearer ' + this.apiKey,
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': payload.length,
        'X-Golog-Batch-Id': batchId,
        'User-Agent': SDK_RESOURCE,
        Accept: 'application/json',
      };
      if (this.compress) headers['Content-Encoding'] = 'gzip';

      try {
        const requestFn = this.isHttps ? https.request : http.request;
        req = requestFn(
          {
            method: 'POST',
            hostname: this.hostname,
            port: this.port,
            path: this.basePath + path,
            headers,
            agent: this.agent,
          },
          (res) => {
            gotResponse = true;
            const chunks: Buffer[] = [];
            let size = 0;
            res.on('data', (chunk: Buffer) => {
              if (size < MAX_RESPONSE_BYTES) {
                chunks.push(chunk);
                size += chunk.length;
              }
            });
            res.on('error', (err) => fail(`${err.name}: ${err.message}`));
            res.on('end', () => {
              const raw = Buffer.concat(chunks).subarray(0, MAX_RESPONSE_BYTES);
              const status = res.statusCode ?? 0;
              const result: Result = {
                status,
                ok: status >= 200 && status < 300,
                retryAfter: status === 429 ? parseRetryAfter(res.headers['retry-after'] as string | undefined) : 0,
                reason: String(res.headers['x-golog-reason'] ?? ''),
                rejected: 0,
              };
              if (result.ok) result.rejected = countRejected(raw);
              else if (!result.reason && raw.length > 0) result.reason = errorReason(raw);
              done(result);
            });
          },
        );
      } catch (err) {
        fail(`${(err as Error).name}: ${(err as Error).message}`);
        return;
      }
      req.on('error', (err) => fail(`${err.name}: ${err.message}`));
      timer = setTimeout(() => fail(`timeout after ${timeoutMs}ms`), timeoutMs);
      req.end(payload);
    });
  }
}
