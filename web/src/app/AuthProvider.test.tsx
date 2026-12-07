import { screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type { LogRecord } from '../api/types';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const FROM = NOW - 900_000;

const log: LogRecord = {
  id: '1',
  ts_us: NOW * 1000,
  level: 'INFO',
  service: 'order-svc',
  instance: 'order-svc-1',
  trace_id: '',
  span_id: '',
  msg: 'token-test-log',
  fields: {},
  flags: {},
};

const logsResponse = {
  items: [log],
  next_cursor: null,
  window: { from_us: FROM * 1000, to_us: NOW * 1000, clamped: false },
  stats: { path: 'cold', scanned_segments: 1, elapsed_ms: 3 },
  warnings: [],
};

const servicesResponse = {
  items: [],
  window: { from_us: FROM * 1000, to_us: NOW * 1000, clamped: false },
  warnings: [],
};

let stub: FetchStub;

beforeEach(() => {
  stub = stubFetch([
    { path: '/api/v1/logs', body: logsResponse },
    { path: '/api/v1/services', body: servicesResponse },
  ]);
});

afterEach(() => {
  stub.restore();
});

describe('AuthProvider', () => {
  it('attaches the saved token to the very first request wave', async () => {
    localStorage.setItem('golog.token', 'saved-token');
    renderApp([`/logs?from=${FROM}&to=${NOW}`]);

    expect(await screen.findByText('token-test-log')).toBeInTheDocument();
    const logsCall = stub.calls.find((call) => call.url.pathname === '/api/v1/logs');
    const headers = logsCall?.init?.headers as Record<string, string> | undefined;
    expect(headers?.authorization).toBe('Bearer saved-token');

    const servicesCall = stub.calls.find((call) => call.url.pathname === '/api/v1/services');
    expect((servicesCall?.init?.headers as Record<string, string> | undefined)?.authorization).toBe(
      'Bearer saved-token',
    );
  });
});
