// Typed fetch wrapper for the goLogs API v1.
//
// - Relative base path derived from the Vite `base` (import.meta.env.BASE_URL),
//   so the UI works from the Go server root, from a deployment mounted under
//   http.base_path (e.g. /gologs/api/v1) or through the Vite proxy, without a
//   hard-coded host. `VITE_API_BASE` overrides it entirely (it may be an
//   absolute URL on another host).
// - `ApiError` carries status + API error code + details so the UI can offer
//   actionable fixes (shrink window, add service, set token, ...).
// - The console token is sent as `Authorization: Bearer`; a 401 notifies the
//   registered handler (the app shell opens the token dialog).

import type { ApiErrorBody } from './types';

/**
 * The API base: `VITE_API_BASE` when set, otherwise the Vite `base` plus
 * `/api/v1` (the server mounts the API below http.base_path too). Computed on
 * demand so a test can stub import.meta.env.BASE_URL.
 */
export function apiBase(): string {
  const override = import.meta.env.VITE_API_BASE as string | undefined;
  if (override) return override;
  const viteBase = (import.meta.env.BASE_URL || '/').replace(/\/+$/, '');
  return `${viteBase}/api/v1`;
}

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.details = details;
  }

  /** `details.max_window_seconds` for TIME_RANGE_TOO_LARGE. */
  get maxWindowSeconds(): number | undefined {
    const details = this.details as { max_window_seconds?: unknown } | undefined;
    const value = details?.max_window_seconds;
    return typeof value === 'number' ? value : undefined;
  }

  get isUnauthorized(): boolean {
    return this.status === 401 || this.code === 'UNAUTHORIZED';
  }
}

export type QueryValue = string | number | boolean | null | undefined;
export type QueryParams = Record<string, QueryValue | QueryValue[]>;

/** Build a query string; array values are repeated (`service=a&service=b`). */
export function buildQueryString(params: QueryParams | undefined): string {
  if (!params) return '';
  const search = new URLSearchParams();
  for (const [key, raw] of Object.entries(params)) {
    const values = Array.isArray(raw) ? raw : [raw];
    for (const value of values) {
      if (value === undefined || value === null) continue;
      search.append(key, String(value));
    }
  }
  const qs = search.toString();
  return qs ? `?${qs}` : '';
}

export function apiUrl(path: string, params?: QueryParams): string {
  const normalized = path.startsWith('/') ? path : `/${path}`;
  return `${apiBase()}${normalized}${buildQueryString(params)}`;
}

let authToken: string | null = null;
let unauthorizedHandler: (() => void) | null = null;

export function setAuthToken(token: string | null): void {
  authToken = token && token.trim() ? token.trim() : null;
}

export function getAuthToken(): string | null {
  return authToken;
}

/** Registered by the app shell to open the token dialog on 401. */
export function onUnauthorized(handler: (() => void) | null): void {
  unauthorizedHandler = handler;
}

export interface RequestOptions {
  method?: 'GET' | 'POST' | 'PATCH' | 'PUT' | 'DELETE';
  params?: QueryParams;
  body?: unknown;
  signal?: AbortSignal;
  token?: string | null;
  /** Skip the global 401 handler (e.g. probing a token). */
  silentUnauthorized?: boolean;
}

function handleUnauthorized(options: RequestOptions): void {
  if (!options.silentUnauthorized && unauthorizedHandler) unauthorizedHandler();
}

export async function apiRequest<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const { method = 'GET', params, body, signal, token } = options;
  const headers: Record<string, string> = { accept: 'application/json' };
  const bearer = token === undefined ? authToken : token;
  if (bearer) headers.authorization = `Bearer ${bearer}`;
  if (body !== undefined) headers['content-type'] = 'application/json';

  let response: Response;
  try {
    response = await fetch(apiUrl(path, params), {
      method,
      headers,
      signal,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') throw err;
    throw new ApiError(0, 'NETWORK_ERROR', 'cannot reach the goLogs API', {
      cause: err instanceof Error ? err.message : String(err),
    });
  }

  if (response.status === 204) return undefined as T;

  const contentType = response.headers.get('content-type') || '';
  let payload: unknown;
  if (contentType.includes('application/json')) {
    try {
      payload = await response.json();
    } catch {
      payload = undefined;
    }
  } else {
    payload = await response.text();
  }

  if (!response.ok) {
    const envelope = payload as ApiErrorBody | undefined;
    const code = envelope?.error?.code || `HTTP_${response.status}`;
    const textBody = typeof payload === 'string' ? payload.trim().slice(0, 300) : '';
    const message =
      envelope?.error?.message || textBody || response.statusText || `HTTP ${response.status}`;
    const error = new ApiError(response.status, code, message, envelope?.error?.details);
    if (error.isUnauthorized) handleUnauthorized(options);
    throw error;
  }

  return payload as T;
}

/** Create a mockable fetch-based SSE URL for EventSource (token in query). */
export function streamUrl(
  path: string,
  params: QueryParams,
  token: string | null,
): string {
  const withToken: QueryParams = { ...params };
  if (token) withToken.token = token;
  return apiUrl(path, withToken);
}
