/** The process-wide default client (kept apart so spans can use it without import cycles). */

import type { SpanSink } from './span.js';

let defaultClient: (SpanSink & { readonly closed: boolean }) | undefined;

export function getClient<T extends SpanSink = SpanSink>(): (T & { readonly closed: boolean }) | undefined {
  return defaultClient as (T & { readonly closed: boolean }) | undefined;
}

/** Install `client` as the default; returns the previous one. */
export function setClient<T extends SpanSink & { readonly closed: boolean }>(client: T | undefined): T | undefined {
  const previous = defaultClient as T | undefined;
  defaultClient = client;
  return previous;
}
