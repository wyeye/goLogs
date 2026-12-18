/**
 * Fastify plugin: a SERVER span per request with W3C `traceparent` extraction,
 * the span as the current context for the whole request lifecycle, and an
 * `X-Trace-Id` response header.
 *
 * ```ts
 * import { gologFastify } from '@wyeye/golog-sdk/fastify';
 * await app.register(gologFastify, { ignorePaths: ['/health'] });
 * ```
 */

import { AsyncResource } from 'node:async_hooks';

import { getClient } from './registry.js';
import { finishServerSpan, isIgnored, pathOnly, startServerSpan } from './server-span.js';
import type { Span, SpanSink } from './span.js';
import { TRACE_ID_HEADER, runWithContext } from './trace.js';

export interface FastifyGologOptions {
  /** Report through this client instead of the default one. */
  client?: SpanSink;
  /** Request paths (exact string or RegExp, query excluded) that are not traced. */
  ignorePaths?: ReadonlyArray<string | RegExp>;
}

/** The slice of Fastify's request/reply/instance this plugin touches. */
interface FastifyRequestLike {
  method: string;
  url: string;
  headers: Record<string, string | string[] | undefined>;
  routerPath?: string;
  routeOptions?: { url?: string };
}
interface FastifyReplyLike {
  statusCode: number;
  header(name: string, value: string): unknown;
  raw: { once(event: 'close', listener: () => void): unknown };
}
interface FastifyLike {
  addHook(name: string, hook: (...args: any[]) => void): unknown;
}

interface Tracked {
  span: Span;
  resource: AsyncResource;
}

export function gologFastify(fastify: FastifyLike, options: FastifyGologOptions, done: (err?: Error) => void): void {
  const tracked = new WeakMap<object, Tracked>();

  fastify.addHook('onRequest', (request: FastifyRequestLike, reply: FastifyReplyLike, next: () => void) => {
    const sink = options.client ?? getClient();
    if (!sink || !sink.enabled || isIgnored(pathOnly(request.url), options.ignorePaths)) {
      next();
      return;
    }
    let span: Span;
    try {
      span = startServerSpan(sink, { method: request.method, url: request.url, headers: request.headers });
      reply.header(TRACE_ID_HEADER, span.traceId);
      reply.raw.once('close', () => {
        try {
          const route = request.routeOptions?.url ?? request.routerPath;
          finishServerSpan(span, request.method, reply.statusCode, route);
        } catch {
          /* tracing must never break the application */
        }
      });
    } catch {
      next();
      return;
    }
    runWithContext(span.context(), () => {
      // Captures the context so `preValidation` can re-enter it after body parsing.
      tracked.set(request, { span, resource: new AsyncResource('golog-fastify') });
      next();
    });
  });

  // Request bodies are parsed from stream events that do not carry our async
  // context; re-enter it before validation and the handler run.
  fastify.addHook('preValidation', (request: FastifyRequestLike, _reply: FastifyReplyLike, next: () => void) => {
    const entry = tracked.get(request);
    if (entry) entry.resource.runInAsyncScope(next);
    else next();
  });

  fastify.addHook('onError', (request: FastifyRequestLike, _reply: FastifyReplyLike, error: Error & { statusCode?: number }, next: () => void) => {
    const entry = tracked.get(request);
    if (entry && (!error.statusCode || error.statusCode >= 500)) entry.span.recordException(error);
    next();
  });

  done();
}

// Apply the hooks to the whole application instead of an encapsulated child
// (what `fastify-plugin` does, without depending on it).
(gologFastify as unknown as Record<symbol, unknown>)[Symbol.for('skip-override')] = true;
(gologFastify as unknown as Record<symbol, unknown>)[Symbol.for('fastify.display-name')] = 'golog-sdk';

export default gologFastify;
