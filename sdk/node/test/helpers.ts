import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { gunzipSync } from 'node:zlib';

import type { Poster, Result } from '../src/transport.js';

export interface Received {
  path: string;
  headers: IncomingMessage['headers'];
  body: any;
  rawBody: Buffer;
}

export interface TestServer {
  url: string;
  received: Received[];
  /** Replace how the next requests are answered. */
  respond: (handler: (req: Received, index: number) => { status: number; headers?: Record<string, string>; body?: unknown }) => void;
  /** Destroy every open (kept-alive) connection right now. */
  dropConnections(): void;
  close(): Promise<void>;
}

export async function startServer(): Promise<TestServer> {
  const received: Received[] = [];
  let handler: Parameters<TestServer['respond']>[0] = () => ({ status: 202, body: { accepted: 1, dropped: 0 } });
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      let raw = Buffer.concat(chunks);
      if (req.headers['content-encoding'] === 'gzip') raw = gunzipSync(raw);
      let body: unknown;
      try {
        body = JSON.parse(raw.toString('utf8'));
      } catch {
        body = undefined;
      }
      const entry: Received = { path: req.url ?? '', headers: req.headers, body, rawBody: raw };
      received.push(entry);
      const out = handler(entry, received.length - 1);
      res.writeHead(out.status, { 'Content-Type': 'application/json', ...out.headers });
      res.end(out.body === undefined ? '' : JSON.stringify(out.body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    url: `http://127.0.0.1:${port}`,
    received,
    respond: (h) => {
      handler = h;
    },
    dropConnections: () => server.closeAllConnections(),
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
  };
}

export interface StubPoster extends Poster {
  calls: Array<{ path: string; body: any; batchId: string }>;
  results: Array<Partial<Result> | ((n: number) => Partial<Result>)>;
  closed: boolean;
}

/** A poster answering from a script; the last entry repeats. */
export function stubPoster(results: StubPoster['results'] = [{ status: 202, ok: true }]): StubPoster {
  const poster: StubPoster = {
    calls: [],
    results,
    closed: false,
    async post(path, body, batchId) {
      poster.calls.push({ path, body: JSON.parse(body), batchId });
      const n = poster.calls.length - 1;
      const entry = poster.results[Math.min(n, poster.results.length - 1)]!;
      const partial = typeof entry === 'function' ? entry(n) : entry;
      return { status: 0, ok: false, retryAfter: 0, reason: '', rejected: 0, ...partial };
    },
    close() {
      poster.closed = true;
    },
  };
  return poster;
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

export async function waitFor(predicate: () => boolean, timeoutMs = 3000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error('waitFor timed out');
    await sleep(5);
  }
}
