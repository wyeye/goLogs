/**
 * `fetch` instrumentation: one CLIENT span per request with W3C `traceparent`
 * injected into the outbound headers.
 *
 * ```ts
 * import { wrapFetch, instrumentFetch } from '@wyeye/golog-sdk/fetch';
 * const tracedFetch = wrapFetch();      // explicit
 * const restore = instrumentFetch();    // or patch globalThis.fetch
 * ```
 *
 * The SDK's own transport uses `node:http`, so it never traces itself.
 */

import { getClient } from './registry.js';
import { type SpanSink, startSpan } from './span.js';
import { inject } from './trace.js';

export interface FetchInstrumentOptions {
  /** Report through this client instead of the default one. */
  client?: SpanSink;
  /** Logical downstream service name, recorded as the `peer.service` attribute. */
  peerService?: string;
}

/** Upper bound on the text handed to the URL scrubber (keeps it linear). */
const MAX_SANITIZE_CHARS = 8192;

const URL_RE = /(?<![A-Za-z0-9+.\-])[A-Za-z][A-Za-z0-9+.\-]*:\/\/[^\s'"<>]+|(?<![\w:/])\/[^\s'"<>]*/g;

function stripUrlSecrets(raw: string): string {
  try {
    const u = new URL(raw);
    const userinfo = u.username ? u.username + '@' : '';
    return `${u.protocol}//${userinfo}${u.host}${u.pathname}`;
  } catch {
    return raw.split('?', 1)[0]!.split('#', 1)[0]!;
  }
}

/**
 * Remove URL query strings/fragments (and userinfo passwords) from a transport
 * error message: errors routinely embed the request URL, and `error.message`
 * is persisted with the span.
 */
export function sanitizeMessage(message: string): string {
  if (!message) return message;
  if (message.length > MAX_SANITIZE_CHARS) message = message.slice(0, MAX_SANITIZE_CHARS);
  return message.replace(URL_RE, (match) => stripUrlSecrets(match));
}

/** Peer attributes of a request URL (`net.peer.name`, `net.peer.port`, `peer.service`). */
export function peerAttributes(url: string, peerService?: string): Record<string, string | number> {
  const out: Record<string, string | number> = {};
  try {
    const u = new URL(url);
    const host = u.hostname.replace(/^\[|\]$/g, '').toLowerCase();
    if (host) {
      out['net.peer.name'] = host;
      if (u.port) out['net.peer.port'] = Number(u.port);
    }
  } catch {
    /* relative or malformed URL: no peer attributes */
  }
  if (peerService) out['peer.service'] = peerService;
  return out;
}

type FetchFn = typeof fetch;

/** Return a `fetch` that reports a CLIENT span per call. */
export function wrapFetch(base: FetchFn = globalThis.fetch, options: FetchInstrumentOptions = {}): FetchFn {
  const wrapped = async function goLogFetch(input: Parameters<FetchFn>[0], init?: Parameters<FetchFn>[1]): Promise<Response> {
    const sink = options.client ?? getClient();
    if (!sink || !sink.enabled) return base(input, init);

    let requestUrl: string;
    let method: string;
    let baseHeaders: ConstructorParameters<typeof Headers>[0] | undefined;
    if (typeof Request !== 'undefined' && input instanceof Request) {
      requestUrl = input.url;
      method = init?.method ?? input.method;
      baseHeaders = init?.headers ?? input.headers;
    } else {
      requestUrl = input instanceof URL ? input.href : String(input);
      method = init?.method ?? 'GET';
      baseHeaders = init?.headers;
    }
    method = method.toUpperCase();

    let path = requestUrl;
    try {
      path = new URL(requestUrl).pathname || '/';
    } catch {
      path = requestUrl.split(/[?#]/, 1)[0] || '/';
    }
    const span = startSpan(`${method} ${path}`, { kind: 'CLIENT', client: sink });
    span.setAttribute('http.method', method);
    span.setAttribute('http.target', path);
    for (const [key, value] of Object.entries(peerAttributes(requestUrl, options.peerService))) {
      // An explicit peer.service the caller set on its own span is left alone.
      if (!span.hasAttribute(key)) span.setAttribute(key, value);
    }

    let nextInit = init;
    try {
      const headers = new Headers(baseHeaders);
      inject(headers, span.context());
      nextInit = { ...init, headers };
    } catch {
      /* propagation is best effort */
    }

    try {
      const response = await span.run(() => base(input, nextInit));
      span.setAttribute('http.status_code', response.status);
      if (response.status >= 500) span.setStatus('ERROR', `HTTP ${response.status}`);
      span.end();
      return response;
    } catch (err) {
      let message: string;
      try {
        message = sanitizeMessage(String((err as Error)?.message ?? err));
        const cause = (err as { cause?: { message?: unknown } })?.cause;
        if (cause && typeof cause.message === 'string') message += ': ' + sanitizeMessage(cause.message);
      } catch {
        message = 'fetch failed';
      }
      span.recordException(err, message);
      span.end();
      throw err;
    }
  };
  return wrapped as FetchFn;
}

let original: FetchFn | undefined;

/** Patch `globalThis.fetch` (idempotent). Returns a function that restores it. */
export function instrumentFetch(options: FetchInstrumentOptions = {}): () => void {
  if (original === undefined) {
    original = globalThis.fetch;
    globalThis.fetch = wrapFetch(original, options);
  }
  return uninstrumentFetch;
}

/** Undo {@link instrumentFetch}. */
export function uninstrumentFetch(): void {
  if (original !== undefined) {
    globalThis.fetch = original;
    original = undefined;
  }
}
