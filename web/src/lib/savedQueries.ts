// localStorage-backed saved log queries (key `golog.savedQueries`, max 20).
// A saved query stores the filters plus either a relative preset (re-evaluated
// when it is applied) or an absolute window. Corrupt JSON is ignored.

import type { Level, Order } from '../api/types';
import { DEFAULT_LOG_LIMIT, LEVELS, logQueryToSearch } from '../api/params';
import {
  QUICK_RANGES,
  rangeForQuick,
  type QuickRange,
} from './time';

export const SAVED_QUERIES_KEY = 'golog.savedQueries';
export const MAX_SAVED_QUERIES = 20;
const MAX_NAME_LENGTH = 60;

export interface SavedLogFilters {
  /** Application id (decimal string); '' = all applications. */
  app_id: string;
  services: string[];
  /** Exact instance/producer identity (k8s pod name); '' = any. */
  instance: string;
  level_min: Level;
  q: string;
  trace_id: string;
  span_id: string;
  order: Order;
}

export type SavedLogWindow =
  | { kind: 'relative'; quick: QuickRange }
  | { kind: 'absolute'; from_ms: number; to_ms: number };

export interface SavedLogQuery {
  id: string;
  name: string;
  created_us: number;
  filters: SavedLogFilters;
  window: SavedLogWindow;
}

export interface NewSavedLogQuery {
  name: string;
  filters: SavedLogFilters;
  window: SavedLogWindow;
}

const QUICK_KEYS = QUICK_RANGES.map((range) => range.key);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isLevel(value: unknown): value is Level {
  return typeof value === 'string' && (LEVELS as string[]).includes(value);
}

function isOrder(value: unknown): value is Order {
  return value === 'desc' || value === 'asc';
}

function isQuickRange(value: unknown): value is QuickRange {
  return typeof value === 'string' && (QUICK_KEYS as string[]).includes(value);
}

function parseWindow(value: unknown): SavedLogWindow | null {
  if (!isRecord(value)) return null;
  if (value.kind === 'relative' && isQuickRange(value.quick)) {
    return { kind: 'relative', quick: value.quick };
  }
  if (
    value.kind === 'absolute' &&
    typeof value.from_ms === 'number' &&
    typeof value.to_ms === 'number' &&
    Number.isFinite(value.from_ms) &&
    Number.isFinite(value.to_ms) &&
    value.from_ms > 0 &&
    value.to_ms > value.from_ms
  ) {
    return { kind: 'absolute', from_ms: Math.round(value.from_ms), to_ms: Math.round(value.to_ms) };
  }
  return null;
}

function parseFilters(value: unknown): SavedLogFilters | null {
  if (!isRecord(value)) return null;
  const services = Array.isArray(value.services)
    ? value.services.filter((item): item is string => typeof item === 'string' && item.length > 0)
    : null;
  if (!services || !isLevel(value.level_min)) return null;
  const text = (field: unknown): string => (typeof field === 'string' ? field : '');
  return {
    app_id: text(value.app_id),
    services,
    instance: text(value.instance),
    level_min: value.level_min,
    q: text(value.q),
    trace_id: text(value.trace_id),
    span_id: text(value.span_id),
    order: isOrder(value.order) ? value.order : 'desc',
  };
}

function parseEntry(value: unknown): SavedLogQuery | null {
  if (!isRecord(value)) return null;
  const name = typeof value.name === 'string' ? value.name.trim() : '';
  if (!name || name.length > MAX_NAME_LENGTH) return null;
  const filters = parseFilters(value.filters);
  const window = parseWindow(value.window);
  if (!filters || !window) return null;
  return {
    id: typeof value.id === 'string' && value.id ? value.id : newId(),
    name,
    created_us:
      typeof value.created_us === 'number' && Number.isFinite(value.created_us)
        ? value.created_us
        : Date.now() * 1000,
    filters,
    window,
  };
}

function newId(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') return cryptoApi.randomUUID();
  return `sq-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

/** Read valid entries (corrupt JSON or entries are ignored, never throws). */
export function readSavedQueries(): SavedLogQuery[] {
  let raw: string | null = null;
  try {
    raw = localStorage.getItem(SAVED_QUERIES_KEY);
  } catch {
    return [];
  }
  if (!raw) return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return [];
  }
  if (!Array.isArray(parsed)) return [];
  const entries: SavedLogQuery[] = [];
  for (const item of parsed) {
    const entry = parseEntry(item);
    if (entry) entries.push(entry);
    if (entries.length >= MAX_SAVED_QUERIES) break;
  }
  return entries;
}

function writeSavedQueries(entries: SavedLogQuery[]): void {
  try {
    localStorage.setItem(SAVED_QUERIES_KEY, JSON.stringify(entries.slice(0, MAX_SAVED_QUERIES)));
  } catch {
    /* quota exceeded / privacy mode: keep the in-memory list usable */
  }
}

/** Prepend a new entry, drop the oldest beyond the limit, return the list. */
export function addSavedQuery(input: NewSavedLogQuery, nowUs: number = Date.now() * 1000): SavedLogQuery[] {
  const entry: SavedLogQuery = {
    id: newId(),
    name: input.name.trim().slice(0, MAX_NAME_LENGTH),
    created_us: nowUs,
    filters: input.filters,
    window: input.window,
  };
  const next = [entry, ...readSavedQueries()].slice(0, MAX_SAVED_QUERIES);
  writeSavedQueries(next);
  return next;
}

/** Delete one entry by id, return the remaining list. */
export function removeSavedQuery(id: string): SavedLogQuery[] {
  const next = readSavedQueries().filter((entry) => entry.id !== id);
  writeSavedQueries(next);
  return next;
}

/** Build the absolute /logs search params for applying a saved query. */
export function savedQuerySearch(entry: SavedLogQuery, nowMs: number = Date.now()): URLSearchParams {
  const range =
    entry.window.kind === 'relative'
      ? rangeForQuick(entry.window.quick, nowMs)
      : { fromMs: entry.window.from_ms, toMs: entry.window.to_ms };
  return logQueryToSearch({
    from_ms: range.fromMs,
    to_ms: range.toMs,
    app_id: entry.filters.app_id,
    services: entry.filters.services,
    instance: entry.filters.instance,
    level_min: entry.filters.level_min,
    q: entry.filters.q,
    trace_id: entry.filters.trace_id,
    span_id: entry.filters.span_id,
    order: entry.filters.order,
    limit: DEFAULT_LOG_LIMIT,
  });
}
