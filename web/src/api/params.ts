// URL <-> query state mapping for the log search page. The URL is the single
// source of truth for filters and the absolute window (docs/api.md §7).

import type { Level, Order } from '../api/types';
import type { QueryParams } from '../api/client';
import { DEFAULT_WINDOW_MS, readRangeFromSearch } from '../lib/time';

export const LEVELS: Level[] = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

export const DEFAULT_LOG_LIMIT = 100;

/** Upper bound accepted by the API for min_duration_ms (24h in ms). */
export const MAX_TRACE_MIN_DURATION_MS = 86_400_000;

export interface LogQueryState {
  from_ms: number;
  to_ms: number;
  /** Application id (decimal string); ''/absent = all applications. */
  app_id?: string;
  services: string[];
  instance: string;
  level_min: Level;
  q: string;
  trace_id: string;
  span_id: string;
  order: Order;
  limit: number;
}

export function defaultLogQuery(nowMs: number = Date.now()): LogQueryState {
  return {
    from_ms: nowMs - DEFAULT_WINDOW_MS,
    to_ms: nowMs,
    app_id: '',
    services: [],
    instance: '',
    level_min: 'DEBUG',
    q: '',
    trace_id: '',
    span_id: '',
    order: 'desc',
    limit: DEFAULT_LOG_LIMIT,
  };
}

/** Accept only a positive decimal id (the API rejects anything else). */
export function parseAppId(raw: string | null): string {
  const value = (raw ?? '').trim();
  return /^[1-9]\d*$/.test(value) ? value : '';
}

function isLevel(value: string | null): value is Level {
  return !!value && (LEVELS as string[]).includes(value.toUpperCase());
}

/**
 * Parse the log page query from URL params. Missing/invalid ranges fall back
 * to the default last-15-minutes window so the page always has a valid query.
 */
export function parseLogQuery(search: URLSearchParams, nowMs: number = Date.now()): LogQueryState {
  const fallback = defaultLogQuery(nowMs);
  const { fromMs, toMs } = readRangeFromSearch(search);
  const validRange = fromMs !== null && toMs !== null && fromMs < toMs;
  const services = [
    ...new Set(
      search
        .getAll('service')
        .flatMap((v) => v.split(','))
        .map((v) => v.trim())
        .filter(Boolean),
    ),
  ];
  const levelRaw = (search.get('level_min') || '').toUpperCase();
  const limitRaw = Number(search.get('limit'));
  const orderRaw = (search.get('order') || 'desc').toLowerCase();
  return {
    from_ms: validRange ? (fromMs as number) : fallback.from_ms,
    to_ms: validRange ? (toMs as number) : fallback.to_ms,
    app_id: parseAppId(search.get('app_id')),
    services,
    instance: search.get('instance') || '',
    level_min: isLevel(levelRaw) ? levelRaw : 'DEBUG',
    q: search.get('q') || '',
    trace_id: search.get('trace_id') || '',
    span_id: search.get('span_id') || '',
    order: orderRaw === 'asc' ? 'asc' : 'desc',
    limit:
      Number.isFinite(limitRaw) && limitRaw >= 1 && limitRaw <= 1000
        ? Math.floor(limitRaw)
        : DEFAULT_LOG_LIMIT,
  };
}

/** Serialize log query state for the URL (absolute times, repeated service). */
export function logQueryToSearch(state: LogQueryState): URLSearchParams {
  const search = new URLSearchParams();
  search.set('from', String(Math.round(state.from_ms)));
  search.set('to', String(Math.round(state.to_ms)));
  if (state.app_id) search.set('app_id', state.app_id);
  for (const service of state.services) search.append('service', service);
  if (state.instance) search.set('instance', state.instance);
  if (state.level_min && state.level_min !== 'DEBUG') search.set('level_min', state.level_min);
  if (state.q) search.set('q', state.q);
  if (state.trace_id) search.set('trace_id', state.trace_id);
  if (state.span_id) search.set('span_id', state.span_id);
  if (state.order !== 'desc') search.set('order', state.order);
  if (state.limit !== DEFAULT_LOG_LIMIT) search.set('limit', String(state.limit));
  return search;
}

/** API query params for GET /logs (window in epoch ms, repeated service). */
export function logQueryApiParams(state: LogQueryState, cursor?: string | null): QueryParams {
  return {
    from: Math.round(state.from_ms),
    to: Math.round(state.to_ms),
    app_id: state.app_id || undefined,
    service: state.services,
    instance: state.instance || undefined,
    level_min: state.level_min,
    q: state.q || undefined,
    trace_id: state.trace_id || undefined,
    span_id: state.span_id || undefined,
    order: state.order,
    limit: state.limit,
    cursor: cursor || undefined,
  };
}


// ---- traces --------------------------------------------------------------

export type TraceSort = 'start_desc' | 'duration_desc';

export interface TracesQueryState {
  from_ms: number;
  to_ms: number;
  /** Application id (decimal string); '' = all applications. */
  app_id: string;
  /** Root (entry) service filter. */
  service: string;
  /** Traces with a span from any of these services (途经服务). */
  involved_services: string[];
  name: string;
  status: '' | 'ERROR' | 'OK' | 'UNSET';
  min_duration_ms: number;
  sort: TraceSort;
}

export function defaultTracesQuery(nowMs: number = Date.now()): TracesQueryState {
  return {
    from_ms: nowMs - 3_600_000,
    to_ms: nowMs,
    app_id: '',
    service: '',
    involved_services: [],
    name: '',
    status: '',
    min_duration_ms: 0,
    sort: 'start_desc',
  };
}

/** Trace detail default window when the URL has none: last 1 hour. */
export function defaultTraceDetailWindow(nowMs: number = Date.now()): {
  from_ms: number;
  to_ms: number;
} {
  return { from_ms: nowMs - 3_600_000, to_ms: nowMs };
}

export function parseTracesQuery(search: URLSearchParams, nowMs: number = Date.now()): TracesQueryState {
  const fallback = defaultTracesQuery(nowMs);
  const { fromMs, toMs } = readRangeFromSearch(search);
  const validRange = fromMs !== null && toMs !== null && fromMs < toMs;
  const status = (search.get('status') || '').toUpperCase();
  const minDuration = Number(search.get('min_duration_ms'));
  return {
    from_ms: validRange ? (fromMs as number) : fallback.from_ms,
    to_ms: validRange ? (toMs as number) : fallback.to_ms,
    app_id: parseAppId(search.get('app_id')),
    service: search.get('service') || '',
    involved_services: [
      ...new Set(
        search
          .getAll('involved_service')
          .flatMap((value) => value.split(','))
          .map((value) => value.trim())
          .filter(Boolean),
      ),
    ],
    name: search.get('name') || '',
    status: status === 'ERROR' || status === 'OK' || status === 'UNSET' ? status : '',
    min_duration_ms:
      Number.isFinite(minDuration) && minDuration > 0 && minDuration <= MAX_TRACE_MIN_DURATION_MS
        ? Math.floor(minDuration)
        : 0,
    sort: (search.get('sort') || '') === 'duration_desc' ? 'duration_desc' : 'start_desc',
  };
}

export function tracesQueryToSearch(state: TracesQueryState): URLSearchParams {
  const search = new URLSearchParams();
  search.set('from', String(Math.round(state.from_ms)));
  search.set('to', String(Math.round(state.to_ms)));
  if (state.app_id) search.set('app_id', state.app_id);
  if (state.service) search.set('service', state.service);
  for (const service of state.involved_services) search.append('involved_service', service);
  if (state.name) search.set('name', state.name);
  if (state.status) search.set('status', state.status);
  if (state.min_duration_ms > 0) search.set('min_duration_ms', String(state.min_duration_ms));
  if (state.sort !== 'start_desc') search.set('sort', state.sort);
  return search;
}

/** Window for the trace detail page, falling back to the last hour. */
export function parseTraceDetailWindow(
  search: URLSearchParams,
  nowMs: number = Date.now(),
): { from_ms: number; to_ms: number } {
  const { fromMs, toMs } = readRangeFromSearch(search);
  if (fromMs !== null && toMs !== null && fromMs < toMs) {
    return { from_ms: fromMs, to_ms: toMs };
  }
  return defaultTraceDetailWindow(nowMs);
}
