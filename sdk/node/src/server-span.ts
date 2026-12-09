/** Shared helpers of the inbound HTTP adapters (Fastify, Express/Connect). */

import { type Span, type SpanSink, startSpan } from './span.js';
import { type HeadersLike, extract } from './trace.js';

/** `http.target` is the request path only: query strings routinely carry credentials. */
export function pathOnly(url: string | undefined): string {
  if (!url) return '/';
  const cut = url.search(/[?#]/);
  const path = cut < 0 ? url : url.slice(0, cut);
  return path || '/';
}

export function serverSpanName(method: string, route: string | undefined): string {
  return route ? `${method} ${route}` : method;
}

/** Create and annotate a SERVER span for an inbound request. */
export function startServerSpan(
  sink: SpanSink,
  input: { method: string; url: string | undefined; headers: HeadersLike | undefined },
): Span {
  const method = (input.method || 'GET').toUpperCase();
  const span = startSpan(serverSpanName(method, undefined), {
    kind: 'SERVER',
    // A request starts (or continues, via `traceparent`) a trace; never a child of
    // whatever context the accepting code happened to run in.
    parent: extract(input.headers) ?? null,
    client: sink,
  });
  span.setAttribute('http.method', method);
  span.setAttribute('http.target', pathOnly(input.url));
  return span;
}

/** Record the response status (5xx marks the span as ERROR) and the route template. */
export function finishServerSpan(span: Span, method: string, statusCode: number, route: string | undefined): void {
  if (route) {
    span.setAttribute('http.route', route);
    span.updateName(serverSpanName((method || 'GET').toUpperCase(), route));
  }
  if (Number.isFinite(statusCode) && statusCode > 0) {
    span.setAttribute('http.status_code', statusCode);
    if (statusCode >= 500 && span.status !== 'ERROR') span.setStatus('ERROR', `HTTP ${statusCode}`);
  }
  span.end();
}

/** Whether `path` matches one of the ignore patterns. */
export function isIgnored(path: string, patterns: ReadonlyArray<string | RegExp> | undefined): boolean {
  if (!patterns) return false;
  return patterns.some((p) => (typeof p === 'string' ? p === path : p.test(path)));
}
