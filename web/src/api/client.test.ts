import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  ApiError,
  apiRequest,
  buildQueryString,
  onUnauthorized,
  setAuthToken,
} from './client';

afterEach(() => {
  vi.unstubAllGlobals();
  setAuthToken(null);
  onUnauthorized(null);
});

const jsonResponse = (status: number, body: unknown): Response =>
  new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });

describe('buildQueryString', () => {
  it('repeats array values and skips empty ones', () => {
    const qs = buildQueryString({
      service: ['a', 'b'],
      limit: 10,
      empty: undefined,
      no: null,
      flag: false,
    });
    expect(qs).toBe('?service=a&service=b&limit=10&flag=false');
  });

  it('returns an empty string for no params', () => {
    expect(buildQueryString(undefined)).toBe('');
  });
});

describe('apiRequest', () => {
  it('maps the API error envelope to ApiError', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () =>
        jsonResponse(400, {
          error: {
            code: 'TIME_RANGE_TOO_LARGE',
            message: 'window too large',
            details: { max_window_seconds: 3600 },
          },
        }),
      ),
    );
    const error = await apiRequest('/logs').catch((err: unknown) => err);
    expect(error).toBeInstanceOf(ApiError);
    const apiError = error as ApiError;
    expect(apiError.status).toBe(400);
    expect(apiError.code).toBe('TIME_RANGE_TOO_LARGE');
    expect(apiError.message).toBe('window too large');
    expect(apiError.maxWindowSeconds).toBe(3600);
    expect(apiError.details).toEqual({ max_window_seconds: 3600 });
  });

  it('notifies the 401 handler and exposes isUnauthorized', async () => {
    const handler = vi.fn();
    onUnauthorized(handler);
    vi.stubGlobal('fetch', vi.fn(async () => jsonResponse(401, { error: { code: 'UNAUTHORIZED', message: 'no token' } })));
    const error = (await apiRequest('/logs').catch((err: unknown) => err)) as ApiError;
    expect(error.isUnauthorized).toBe(true);
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('can suppress the global 401 handler', async () => {
    const handler = vi.fn();
    onUnauthorized(handler);
    vi.stubGlobal('fetch', vi.fn(async () => jsonResponse(401, { error: { code: 'UNAUTHORIZED', message: 'no token' } })));
    await apiRequest('/logs', { silentUnauthorized: true }).catch(() => undefined);
    expect(handler).not.toHaveBeenCalled();
  });

  it('sends the bearer token and JSON bodies', async () => {
    setAuthToken('secret-token');
    const fetchMock = vi.fn(async () => jsonResponse(200, { ok: true }));
    vi.stubGlobal('fetch', fetchMock);
    await apiRequest('/apps', { method: 'POST', body: { name: 'acme' }, params: { a: 1 } });
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe('/api/v1/apps?a=1');
    expect(init.method).toBe('POST');
    expect((init.headers as Record<string, string>).authorization).toBe('Bearer secret-token');
    expect((init.headers as Record<string, string>)['content-type']).toBe('application/json');
    expect(init.body).toBe('{"name":"acme"}');
  });

  it('maps network failures to NETWORK_ERROR', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => {
        throw new TypeError('failed to fetch');
      }),
    );
    const error = (await apiRequest('/logs').catch((err: unknown) => err)) as ApiError;
    expect(error.code).toBe('NETWORK_ERROR');
    expect(error.status).toBe(0);
  });

  it('returns undefined for 204 responses', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response(null, { status: 204 })));
    await expect(apiRequest('/apps/a/keys/k', { method: 'DELETE' })).resolves.toBeUndefined();
  });

  it('handles non-JSON error bodies', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response('bad gateway', { status: 502 })));
    const error = (await apiRequest('/logs').catch((err: unknown) => err)) as ApiError;
    expect(error.status).toBe(502);
    expect(error.code).toBe('HTTP_502');
    expect(error.message).toBe('bad gateway');
  });
});
