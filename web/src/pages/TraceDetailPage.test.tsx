import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import type { TraceDetail } from '../api/types';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const FROM = NOW - 900_000;
const TRACE_ID = 'b'.repeat(32);
const path = `/traces/${TRACE_ID}?from=${FROM}&to=${NOW}`;

const detail: TraceDetail = {
  trace_id: TRACE_ID,
  start_us: NOW * 1000 - 100_000,
  duration_us: 100_000,
  span_count: 0,
  services: [],
  status: 'OK',
  incomplete: false,
  orphan_count: 0,
  spans: [],
  stats: { path: 'cold', scanned_segments: 2, elapsed_ms: 4 },
  warnings: ['spans_truncated'],
};

let stub: FetchStub;

afterEach(() => {
  stub.restore();
});

const errorDetail: TraceDetail = {
  ...detail,
  status: 'ERROR',
  span_count: 1,
  services: ['order-svc'],
  spans: [
    {
      span_id: 'a'.repeat(16),
      parent_span_id: '',
      service: 'order-svc',
      instance: 'order-svc-1',
      name: 'POST /orders',
      kind: 'SERVER',
      start_us: NOW * 1000 - 100_000,
      duration_us: 100_000,
      self_us: 100_000,
      offset_us: 0,
      depth: 0,
      status: 'ERROR',
      status_message: 'internal server error',
      attrs: {
        'http.status_code': 500,
        'error.type': 'java.sql.SQLTimeoutException',
        'error.message': 'query timed out after 3000ms',
      },
    },
  ],
};

const emptyLogs = {
  items: [],
  next_cursor: null,
  window: { from_us: FROM * 1000, to_us: NOW * 1000, clamped: false },
  stats: { path: 'mixed', scanned_segments: 1, elapsed_ms: 2 },
  warnings: [],
};

describe('TraceDetailPage', () => {
  it('shows the span status message and error attributes in a red block', async () => {
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: errorDetail },
      { path: '/api/v1/logs', body: emptyLogs },
    ]);
    renderApp([path]);

    expect(await screen.findByText('internal server error')).toBeInTheDocument();
    const block = document.querySelector('.span-error-block');
    expect(block).not.toBeNull();
    expect(block?.textContent).toContain('java.sql.SQLTimeoutException');
    expect(block?.textContent).toContain('query timed out after 3000ms');
  });

  it('renders trace warnings', async () => {
    stub = stubFetch([{ path: `/api/v1/traces/${TRACE_ID}`, body: detail }]);
    renderApp([path]);
    expect(await screen.findByText(t('Spans truncated'))).toBeInTheDocument();
  });

  it('does not claim not-found for a non-404 error', async () => {
    stub = stubFetch([
      {
        path: `/api/v1/traces/${TRACE_ID}`,
        status: 503,
        body: { error: { code: 'BACKEND_UNAVAILABLE', message: 'mysql is down' } },
      },
    ]);
    renderApp([path]);
    expect(await screen.findByText(t('Backend unavailable'))).toBeInTheDocument();
    expect(screen.queryByText(t('Trace not found in this window'))).not.toBeInTheDocument();
  });
});

const T0 = NOW * 1000 - 100_000;

const multiSpans: TraceDetail['spans'] = [
  {
    span_id: 'e1'.repeat(8),
    parent_span_id: '',
    service: 'gateway',
    instance: 'gateway-1',
    name: 'POST /api/v1/orders',
    kind: 'SERVER',
    start_us: T0,
    duration_us: 220_000,
    self_us: 12_000,
    offset_us: 0,
    depth: 0,
    status: 'OK',
    attrs: { 'http.method': 'POST' },
  },
  {
    span_id: 'e2'.repeat(8),
    parent_span_id: 'e1'.repeat(8),
    service: 'gateway',
    instance: 'gateway-1',
    name: 'POST http://order-svc/api/v1/orders',
    kind: 'CLIENT',
    start_us: T0 + 1_000,
    duration_us: 210_000,
    self_us: 2_000,
    offset_us: 1_000,
    depth: 1,
    status: 'OK',
    attrs: { 'net.peer.name': 'order-svc', 'peer.service': 'order-svc', 'rpc.system': 'http' },
  },
  {
    span_id: 'e3'.repeat(8),
    parent_span_id: 'e2'.repeat(8),
    service: 'order-svc',
    instance: 'order-svc-1',
    name: 'POST /api/v1/orders',
    kind: 'SERVER',
    start_us: T0 + 3_000,
    duration_us: 200_000,
    self_us: 30_000,
    offset_us: 3_000,
    depth: 2,
    status: 'OK',
    attrs: {},
  },
  {
    span_id: 'e4'.repeat(8),
    parent_span_id: 'e3'.repeat(8),
    service: 'order-svc',
    instance: 'order-svc-1',
    name: 'GET http://inventory-svc/internal/stock',
    kind: 'CLIENT',
    start_us: T0 + 10_000,
    duration_us: 90_000,
    self_us: 5_000,
    offset_us: 10_000,
    depth: 3,
    status: 'OK',
    attrs: {
      'net.peer.name': 'inventory-svc',
      'net.peer.port': 8080,
      'rpc.system': 'http',
    },
  },
  {
    span_id: 'e5'.repeat(8),
    parent_span_id: 'e4'.repeat(8),
    service: 'inventory-svc',
    instance: 'inventory-svc-1',
    name: 'GET /internal/stock',
    kind: 'SERVER',
    start_us: T0 + 12_000,
    duration_us: 85_000,
    self_us: 55_000,
    offset_us: 12_000,
    depth: 4,
    status: 'ERROR',
    status_message: 'inventory service unavailable',
    attrs: { 'error.type': 'HTTPError' },
  },
  {
    span_id: 'e6'.repeat(8),
    parent_span_id: 'e5'.repeat(8),
    service: 'inventory-svc',
    instance: 'inventory-svc-1',
    name: 'SELECT inventory FOR UPDATE',
    kind: 'CLIENT',
    start_us: T0 + 15_000,
    duration_us: 30_000,
    self_us: 30_000,
    offset_us: 15_000,
    depth: 5,
    status: 'OK',
    attrs: { 'db.system': 'mysql' },
  },
  {
    span_id: 'e7'.repeat(8),
    parent_span_id: 'e3'.repeat(8),
    service: 'order-svc',
    instance: 'order-svc-1',
    name: 'GET http://user-svc/internal/auth',
    kind: 'CLIENT',
    start_us: T0 + 110_000,
    duration_us: 40_000,
    self_us: 4_000,
    offset_us: 110_000,
    depth: 3,
    status: 'OK',
    attrs: { 'peer.service': 'user-svc', 'rpc.system': 'http' },
  },
  {
    span_id: 'e8'.repeat(8),
    parent_span_id: 'e7'.repeat(8),
    service: 'user-svc',
    instance: 'user-svc-1',
    name: 'GET /internal/auth',
    kind: 'SERVER',
    start_us: T0 + 112_000,
    duration_us: 36_000,
    self_us: 36_000,
    offset_us: 112_000,
    depth: 4,
    status: 'OK',
    attrs: {},
  },
  {
    span_id: 'e9'.repeat(8),
    parent_span_id: 'e3'.repeat(8),
    service: 'order-svc',
    instance: 'order-svc-1',
    name: 'POST http://pay-svc/internal/charge',
    kind: 'CLIENT',
    start_us: T0 + 160_000,
    duration_us: 50_000,
    self_us: 50_000,
    offset_us: 160_000,
    depth: 3,
    status: 'OK',
    attrs: {
      'http.method': 'POST',
      'rpc.system': 'http',
      'peer.service': 'pay-svc',
      'net.peer.name': 'pay-svc',
      'net.peer.port': 8080,
    },
  },
];

const multiDetail: TraceDetail = {
  trace_id: TRACE_ID,
  start_us: T0,
  duration_us: 220_000,
  span_count: multiSpans.length,
  services: ['gateway', 'inventory-svc', 'order-svc', 'user-svc'],
  status: 'OK',
  error_count: 1,
  incomplete: false,
  orphan_count: 0,
  spans: multiSpans,
  service_stats: [
    { service: 'gateway', span_count: 2, error_count: 0, busy_us: 14_000 },
    { service: 'order-svc', span_count: 4, error_count: 0, busy_us: 89_000 },
    { service: 'inventory-svc', span_count: 2, error_count: 1, busy_us: 85_000 },
    { service: 'user-svc', span_count: 1, error_count: 0, busy_us: 36_000 },
  ],
  edges: [
    { from: 'gateway', to: 'order-svc', calls: 1, errors: 0, total_us: 210_000 },
    { from: 'order-svc', to: 'inventory-svc', calls: 1, errors: 1, total_us: 85_000 },
    { from: 'order-svc', to: 'user-svc', calls: 1, errors: 0, total_us: 36_000 },
  ],
  unreported_calls: [
    {
      span_id: 'e9'.repeat(8),
      service: 'order-svc',
      name: 'POST http://pay-svc/internal/charge',
      peer: 'pay-svc',
    },
  ],
  stats: { path: 'mixed', scanned_segments: 9, elapsed_ms: 40 },
};

const relatedLogs = {
  items: [
    {
      id: 'log-1',
      ts_us: T0 + 100_000,
      level: 'INFO' as const,
      service: 'order-svc',
      instance: 'order-svc-1',
      trace_id: TRACE_ID,
      span_id: 'e9'.repeat(8),
      msg: 'charging card',
      fields: {},
    },
    {
      id: 'log-2',
      ts_us: T0 + 101_000,
      level: 'ERROR' as const,
      service: 'inventory-svc',
      instance: 'inventory-svc-1',
      trace_id: TRACE_ID,
      span_id: 'e5'.repeat(8),
      msg: 'inventory unavailable',
      fields: {},
    },
  ],
  next_cursor: null,
  window: { from_us: FROM * 1000, to_us: NOW * 1000, clamped: false },
  stats: { path: 'mixed', scanned_segments: 1, elapsed_ms: 2 },
  warnings: [],
};

describe('TraceDetailPage multi-service tracing', () => {
  it('renders the service legend, call chain, unreported banner and waterfall marker', async () => {
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    expect(await screen.findByRole('region', { name: t('Service legend') })).toBeInTheDocument();
    expect(screen.getByRole('region', { name: t('Service call chain') })).toBeInTheDocument();
    expect(
      screen.getByText(
        t(
          'Following remote calls have no downstream span (service not instrumented, dropped by sampling, or not reported yet)',
        ),
      ),
    ).toBeInTheDocument();
    // Red error edge in the call-chain SVG.
    const errorEdge = screen.getByRole('img', {
      name: t('{from} → {to}: {calls} calls · {duration}', {
        from: 'order-svc',
        to: 'inventory-svc',
        calls: 1,
        duration: '85.0ms',
      }),
    });
    expect(errorEdge).toHaveClass('has-error');
    // The unreported CLIENT span is flagged in the waterfall.
    const payRow = [...document.querySelectorAll('[data-testid="waterfall-row"]')].find((row) =>
      row.textContent?.includes('POST http://pay-svc/internal/charge'),
    );
    expect(payRow).toHaveClass('is-unreported');
  });

  it('selects the unreported span in the waterfall and shows its peer', async () => {
    const user = userEvent.setup();
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    const bannerRow = await screen.findByRole('button', {
      name: /POST http:\/\/pay-svc\/internal\/charge/,
    });
    await user.click(bannerRow);
    const aside = screen.getByRole('complementary', { name: t('Selected span') });
    expect(aside.querySelector('.span-panel-header h3')).toHaveTextContent(
      'POST http://pay-svc/internal/charge',
    );
    expect(aside.querySelector('.span-peer')).toHaveTextContent('pay-svc');
    // pay-svc has no span in this trace: no downstream-log link.
    expect(within(aside).queryByText(t('Jump to downstream service logs'))).not.toBeInTheDocument();
    // The prominent whole-trace log link stays available.
    const traceLogs = within(aside).getByRole('link', { name: t('View logs of the whole trace') });
    expect(traceLogs.getAttribute('href')).toContain(`trace_id=${TRACE_ID}`);
  });

  it('links to downstream service logs when the CLIENT peer is a known service', async () => {
    const user = userEvent.setup();
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    const row = await screen.findByText('GET http://inventory-svc/internal/stock');
    await user.click(row.closest('[data-testid="waterfall-row"]') as HTMLElement);
    const aside = screen.getByRole('complementary', { name: t('Selected span') });
    expect(aside.querySelector('.span-peer')).toHaveTextContent('inventory-svc:8080');
    const link = within(aside).getByRole('link', { name: t('Jump to downstream service logs') });
    expect(link.getAttribute('href')).toContain('service=inventory-svc');
  });

  it('toggles highlighting/dimming of a service from the legend', async () => {
    const user = userEvent.setup();
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    const inventoryRow = (
      await screen.findByText('GET /internal/stock')
    ).closest('[data-testid="waterfall-row"]');
    expect(inventoryRow).not.toHaveClass('is-dimmed');
    const gatewayLegend = within(
      screen.getByRole('region', { name: t('Service legend') }),
    ).getByRole('button', { name: /gateway/ });
    await user.click(gatewayLegend);
    expect(inventoryRow).toHaveClass('is-dimmed');
    expect(gatewayLegend).toHaveAttribute('aria-pressed', 'true');
    await user.click(gatewayLegend);
    expect(inventoryRow).not.toHaveClass('is-dimmed');
  });

  it('shows the service column in the related-logs panel so cross-service logs are distinguishable', async () => {
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    const aside = await screen.findByRole('complementary', { name: t('Selected span') });
    await waitFor(() =>
      expect(aside.querySelectorAll('.related-log-service')).toHaveLength(2),
    );
    const services = [...aside.querySelectorAll('.related-log-service')].map(
      (element) => element.textContent,
    );
    expect(services).toEqual(expect.arrayContaining(['order-svc', 'inventory-svc']));
  });

  it('switches related logs between the selected span and the whole trace', async () => {
    const user = userEvent.setup();
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      { path: '/api/v1/logs', body: relatedLogs },
    ]);
    renderApp([path]);

    const aside = await screen.findByRole('complementary', { name: t('Selected span') });
    const logCalls = () => stub.calls.filter((call) => call.url.pathname === '/api/v1/logs');
    await waitFor(() =>
      expect(logCalls().some((call) => call.url.searchParams.get('span_id'))).toBe(true),
    );

    await user.click(within(aside).getByRole('button', { name: t('Whole trace') }));
    await waitFor(() =>
      expect(
        logCalls().some(
          (call) =>
            !call.url.searchParams.get('span_id') &&
            call.url.searchParams.get('trace_id') === TRACE_ID,
        ),
      ).toBe(true),
    );
    expect(within(aside).getByRole('button', { name: t('Whole trace') })).toHaveAttribute(
      'aria-pressed',
      'true',
    );

    await user.click(within(aside).getByRole('button', { name: t('This span') }));
    expect(within(aside).getByRole('button', { name: t('This span') })).toHaveAttribute(
      'aria-pressed',
      'true',
    );
  });

  it('loads more related logs when the first page has a next cursor', async () => {
    const user = userEvent.setup();
    const nextPage = {
      ...relatedLogs,
      items: [
        {
          id: 'log-3',
          ts_us: T0 + 102_000,
          level: 'WARN' as const,
          service: 'order-svc',
          instance: 'order-svc-1',
          trace_id: TRACE_ID,
          span_id: 'e9'.repeat(8),
          msg: 'second page related log',
          fields: {},
        },
      ],
      next_cursor: null,
    };
    stub = stubFetch([
      { path: `/api/v1/traces/${TRACE_ID}`, body: multiDetail },
      {
        path: '/api/v1/logs',
        bodyFor: (url) =>
          url.searchParams.get('cursor') === 'related-cursor-1'
            ? nextPage
            : { ...relatedLogs, next_cursor: 'related-cursor-1' },
      },
    ]);
    renderApp([path]);

    const aside = await screen.findByRole('complementary', { name: t('Selected span') });
    expect(await within(aside).findByText('charging card')).toBeInTheDocument();
    const more = await within(aside).findByRole('button', { name: t('Load more') });
    await user.click(more);

    expect(await within(aside).findByText('second page related log')).toBeInTheDocument();
    const logCalls = stub.calls.filter((call) => call.url.pathname === '/api/v1/logs');
    expect(logCalls.at(-1)?.url.searchParams.get('cursor')).toBe('related-cursor-1');
  });
});
