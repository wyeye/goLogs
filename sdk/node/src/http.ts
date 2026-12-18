/**
 * Express/Connect-style middleware (also usable with a bare `http.createServer`):
 * a SERVER span per request, `traceparent` extraction, the span as the current
 * context for the handlers, and an `X-Trace-Id` response header.
 *
 * ```ts
 * import { gologMiddleware } from '@wyeye/golog-sdk/http';
 * app.use(gologMiddleware({ ignorePaths: ['/health'] }));
 *
 * // bare node:http
 * const mw = gologMiddleware();
 * http.createServer((req, res) => mw(req, res, () => handler(req, res)));
 * ```
 */

import { AsyncResource } from 'node:async_hooks';
import type { IncomingMessage, ServerResponse } from 'node:http';

import { getClient } from './registry.js';
import { finishServerSpan, isIgnored, pathOnly, startServerSpan } from './server-span.js';
import type { Span, SpanSink } from './span.js';
import { TRACE_ID_HEADER, runWithContext } from './trace.js';

export interface HttpMiddlewareOptions {
  /** Report through this client instead of the default one. */
  client?: SpanSink;
  /** Request paths (exact string or RegExp, query excluded) that are not traced. */
  ignorePaths?: ReadonlyArray<string | RegExp>;
}

type ExpressRequest = IncomingMessage & {
  originalUrl?: string;
  baseUrl?: string;
  route?: { path?: unknown };
};

export type Middleware = (req: IncomingMessage, res: ServerResponse, next: (err?: unknown) => void) => void;

function routeTemplate(req: ExpressRequest): string | undefined {
  const path = req.route?.path;
  if (path === undefined || path === null) return undefined;
  const text = typeof path === 'string' ? path : String(path);
  return (req.baseUrl ?? '') + text || undefined;
}

export function gologMiddleware(options: HttpMiddlewareOptions = {}): Middleware {
  return function golog(req, res, next) {
    const sink = options.client ?? getClient();
    const request = req as ExpressRequest;
    const url = request.originalUrl ?? req.url;
    if (!sink || !sink.enabled || isIgnored(pathOnly(url), options.ignorePaths)) {
      next();
      return;
    }
    let span: Span;
    try {
      span = startServerSpan(sink, { method: req.method ?? 'GET', url, headers: req.headers });
      const started = span;
      res.setHeader(TRACE_ID_HEADER, started.traceId);
      res.once('close', () => {
        try {
          finishServerSpan(started, req.method ?? 'GET', res.statusCode, routeTemplate(request));
        } catch {
          /* tracing must never break the application */
        }
      });
    } catch {
      next();
      return;
    }
    runWithContext(span.context(), () => {
      // Body parsers consume `data`/`end` events, which run in the context the
      // socket was created in, not ours. Re-enter our context for every event
      // of this request so `next()` calls made from them stay inside the span.
      const resource = new AsyncResource('golog-http');
      const emit = req.emit;
      req.emit = function patchedEmit(this: IncomingMessage, ...args: Parameters<IncomingMessage['emit']>): boolean {
        return resource.runInAsyncScope(() => emit.apply(this, args));
      } as typeof req.emit;
      next();
    });
  };
}

export default gologMiddleware;
