import { vi } from 'vitest';

export interface RecordedCall {
  url: URL;
  init?: RequestInit;
}

export interface FetchRoute {
  path: string | RegExp;
  method?: string;
  status?: number;
  /** Dynamic status derived from the request URL (overrides status). */
  statusFor?: (url: URL, init?: RequestInit) => number;
  body?: unknown;
  /** Dynamic body derived from the request URL. */
  bodyFor?: (url: URL, init?: RequestInit) => unknown;
}

export interface FetchStub {
  calls: RecordedCall[];
  urls: () => string[];
  restore: () => void;
}

/** Stub global fetch with a tiny route table; records every call. */
export function stubFetch(routes: FetchRoute[]): FetchStub {
  const calls: RecordedCall[] = [];
  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const raw =
      typeof input === 'string' ? input : input instanceof URL ? input.toString() : String(input);
    const url = new URL(raw, 'http://localhost');
    calls.push({ url, init });
    const method = (init?.method ?? 'GET').toUpperCase();
    for (const route of routes) {
      const pathMatches =
        typeof route.path === 'string' ? url.pathname === route.path : route.path.test(url.pathname);
      if (!pathMatches) continue;
      if (route.method && route.method.toUpperCase() !== method) continue;
      const status = route.statusFor ? route.statusFor(url, init) : route.status ?? 200;
      const body = route.bodyFor ? route.bodyFor(url, init) : route.body;
      return new Response(JSON.stringify(body), {
        status,
        headers: { 'content-type': 'application/json' },
      });
    }
    return new Response(
      JSON.stringify({
        error: { code: 'NOT_FOUND', message: `no stub for ${method} ${url.pathname}` },
      }),
      { status: 404, headers: { 'content-type': 'application/json' } },
    );
  });
  vi.stubGlobal('fetch', fetchMock);
  return {
    calls,
    urls: () => calls.map((call) => call.url.toString()),
    restore: () => vi.unstubAllGlobals(),
  };
}

export function searchParamsOf(call: RecordedCall): URLSearchParams {
  return call.url.searchParams;
}
