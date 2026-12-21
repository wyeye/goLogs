import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { TraceDetail, TraceSummary } from '../api/types';
import { t } from '../i18n';
import { TRACE_CONTEXT_MS, formatCount } from '../lib/time';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const LIST_FROM = NOW - 7 * 86_400_000;
const TRACE_START_US = (NOW - 3 * 86_400_000) * 1000;
const TRACE_ID = 'a'.repeat(32);

const trace: TraceSummary = {
  trace_id: TRACE_ID,
  root_service: 'gateway',
  root_name: 'POST /orders',
  start_us: TRACE_START_US,
  duration_us: 12_000,
  status: 'OK',
};

const listResponse = {
  items: [trace],
  next_cursor: null,
  window: { from_us: LIST_FROM * 1000, to_us: NOW * 1000, clamped: false },
  stats: { path: 'hot', scanned_segments: 0, elapsed_ms: 2 },
  warnings: [],
};

const detailResponse: TraceDetail = {
  trace_id: TRACE_ID,
  start_us: TRACE_START_US,
  duration_us: 12_000,
  span_count: 0,
  services: [],
  status: 'OK',
  incomplete: false,
  orphan_count: 0,
  spans: [],
  stats: { path: 'hot', scanned_segments: 0, elapsed_ms: 1 },
};

const servicesResponse = {
  items: [],
  window: { from_us: LIST_FROM * 1000, to_us: NOW * 1000, clamped: false },
  warnings: [],
};

let stub: FetchStub;

beforeEach(() => {
  stub = stubFetch([
    { path: '/api/v1/services', body: servicesResponse },
    { path: '/api/v1/traces', body: listResponse },
    { path: /^\/api\/v1\/traces\/[0-9a-f]+$/, body: detailResponse },
  ]);
});

afterEach(() => {
  stub.restore();
});

describe('TracesPage', () => {
  it('opens a trace detail with a <=24h window around the trace start', async () => {
    const user = userEvent.setup();
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);

    await user.click(await screen.findByText('POST /orders'));
    await waitFor(() =>
      expect(
        stub.calls.some((call) => call.url.pathname === `/api/v1/traces/${TRACE_ID}`),
      ).toBe(true),
    );

    const detailCall = stub.calls.find(
      (call) => call.url.pathname === `/api/v1/traces/${TRACE_ID}`,
    );
    const from = Number(detailCall?.url.searchParams.get('from'));
    const to = Number(detailCall?.url.searchParams.get('to'));
    // Narrow log-style window (±15m), not the 7d list window (which the API
    // rejects with TIME_RANGE_TOO_LARGE).
    expect(to - from).toBe(2 * TRACE_CONTEXT_MS);
    expect(Math.abs((from + to) / 2 - TRACE_START_US / 1000)).toBeLessThanOrEqual(1);
    expect(await screen.findByRole('heading', { name: t('Trace detail') })).toBeInTheDocument();
  });

  it('collapses the filters into a closed details toggle with an active count on narrow screens', async () => {
    vi.spyOn(window, 'matchMedia').mockImplementation(
      (query: string) =>
        ({
          matches: true,
          media: query,
          onchange: null,
          addListener: () => undefined,
          removeListener: () => undefined,
          addEventListener: () => undefined,
          removeEventListener: () => undefined,
          dispatchEvent: () => false,
        }) as unknown as MediaQueryList,
    );
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}&status=ERROR&name=foo`]);
    expect(await screen.findByText('POST /orders')).toBeInTheDocument();

    const details = document.querySelector('details.filters-collapsible');
    expect(details).not.toBeNull();
    expect(details).not.toHaveAttribute('open');
    expect(document.querySelector('.filters-summary')).toHaveTextContent('2');
    // The form is still rendered (and becomes visible when the toggle opens).
    expect(screen.getByRole('form', { name: t('Filters') })).toBeInTheDocument();
  });
});

const serviceItemsResponse = {
  items: [
    { name: 'gateway' },
    { name: 'order-svc' },
    { name: 'inventory-svc' },
    { name: 'user-svc' },
  ].map((item) => ({
    ...item,
    log_count: 10,
    error_count: 0,
    warn_count: 0,
    last_seen_us: NOW * 1000,
    instance_count: 1,
    langs: ['go'],
  })),
  window: { from_us: LIST_FROM * 1000, to_us: NOW * 1000, clamped: false },
  warnings: [],
};

const multiTrace: TraceSummary = {
  ...trace,
  trace_id: 'b'.repeat(32),
  span_count: 9,
  services: ['gateway', 'inventory-svc', 'order-svc', 'user-svc'],
  error_count: 1,
  status: 'OK',
};

describe('TracesPage multi-service tracing', () => {
  it('parses repeated/comma involved_service values and sends them to the API', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: serviceItemsResponse },
      { path: '/api/v1/traces', body: listResponse },
    ]);
    renderApp([
      `/traces?from=${LIST_FROM}&to=${NOW}&involved_service=gateway,inventory-svc&involved_service=user-svc`,
    ]);
    await screen.findByText('POST /orders');
    const listCall = stub.calls.find((call) => call.url.pathname === '/api/v1/traces');
    expect(listCall?.url.searchParams.getAll('involved_service')).toEqual([
      'gateway',
      'inventory-svc',
      'user-svc',
    ]);
  });

  it('adds an involved-service multi-select next to the root-service select and persists it', async () => {
    const user = userEvent.setup();
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: serviceItemsResponse },
      { path: '/api/v1/traces', body: listResponse },
    ]);
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);
    await screen.findByText('POST /orders');

    expect(screen.getByLabelText(t('Entry service'))).toBeInTheDocument();
    const trigger = screen.getByLabelText(t('Involved service'));
    await user.click(trigger);
    const panel = document.querySelector('.multi-select-panel') as HTMLElement;
    await user.click(within(panel).getByText('inventory-svc'));

    await waitFor(() => {
      const calls = stub.calls.filter((call) => call.url.pathname === '/api/v1/traces');
      const last = calls[calls.length - 1];
      expect(last?.url.searchParams.getAll('involved_service')).toEqual(['inventory-svc']);
    });
  });

  it('shows service chips (max 3 +N) and the span count columns', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: serviceItemsResponse },
      { path: '/api/v1/traces', body: { ...listResponse, items: [multiTrace] } },
    ]);
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);

    expect(await screen.findByRole('columnheader', { name: t('Services in trace') })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: t('Span count') })).toBeInTheDocument();
    const chips = document.querySelector('.service-chips') as HTMLElement;
    expect(chips).toHaveAttribute('title', 'gateway, inventory-svc, order-svc, user-svc');
    expect(chips.querySelectorAll('.service-chip')).toHaveLength(4); // 3 services + "+1"
    expect(chips).toHaveTextContent('gateway');
    expect(chips).toHaveTextContent('+1');
    expect(screen.getByText('9')).toBeInTheDocument();
  });

  it('shows an amber "contains errors" badge when the root is OK but downstream spans failed', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: serviceItemsResponse },
      { path: '/api/v1/traces', body: { ...listResponse, items: [multiTrace] } },
    ]);
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);
    expect(await screen.findByText(t('Contains errors ({count})', { count: 1 }))).toBeInTheDocument();
    const chip = screen.getByText(t('Contains errors ({count})', { count: 1 }));
    expect(chip).toHaveClass('status-mixed-error');
    expect(chip).toHaveAttribute(
      'title',
      t('Root span is OK, but the trace has {count} error spans', { count: 1 }),
    );
    // The root status badge is still shown as OK (not promoted to ERROR).
    const rootStatus = screen
      .getAllByText('OK')
      .find((element) => element.classList.contains('status-chip'));
    expect(rootStatus).toHaveClass('status-ok');
  });

  it('does not add the "contains errors" badge when the root span itself is ERROR', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: serviceItemsResponse },
      {
        path: '/api/v1/traces',
        body: {
          ...listResponse,
          items: [{ ...multiTrace, status: 'ERROR' as const, error_count: 3 }],
        },
      },
    ]);
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);
    expect(await screen.findByText('ERROR')).toBeInTheDocument();
    expect(screen.queryByText(/含错误/)).not.toBeInTheDocument();
  });

  it('renders exactly like before when the server omits the new fields', async () => {
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);
    await screen.findByText('POST /orders');
    expect(screen.queryByRole('columnheader', { name: t('Services in trace') })).not.toBeInTheDocument();
    expect(screen.queryByRole('columnheader', { name: t('Span count') })).not.toBeInTheDocument();
    expect(screen.queryByText(/含错误/)).not.toBeInTheDocument();
  });

  it('renders page warnings and the real scanned_bytes figure', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      {
        path: '/api/v1/traces',
        body: {
          ...listResponse,
          warnings: ['window_clamped'],
          stats: { path: 'hot', scanned_segments: 5, scanned_bytes: 1024 * 1024, elapsed_ms: 12 },
        },
      },
    ]);
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}`]);
    expect(await screen.findByText('POST /orders')).toBeInTheDocument();
    expect(screen.getByText(t('Window clamped to retention'))).toBeInTheDocument();
    expect(screen.getByText(/1\.0 MB/)).toBeInTheDocument();
  });

  it('syncs the min-duration draft from the URL and validates the maximum', async () => {
    const user = userEvent.setup();
    renderApp([`/traces?from=${LIST_FROM}&to=${NOW}&min_duration_ms=500`]);
    expect(await screen.findByText('POST /orders')).toBeInTheDocument();

    const input = screen.getByLabelText(t('Min duration (ms)')) as HTMLInputElement;
    expect(input.value).toBe('500');
    expect(input.getAttribute('max')).toBe('86400000');

    const traceCalls = () => stub.calls.filter((call) => call.url.pathname === '/api/v1/traces');
    const before = traceCalls().length;
    await user.clear(input);
    await user.type(input, '90000000');
    await user.click(screen.getByRole('button', { name: t('Search') }));
    expect(
      await screen.findByText(
        t('Min duration must be between 0 and {max} ms', {
          max: formatCount(86_400_000),
        }),
      ),
    ).toBeInTheDocument();
    expect(traceCalls().length).toBe(before);

    await user.clear(input);
    await user.type(input, '900');
    await user.click(screen.getByRole('button', { name: t('Search') }));
    await waitFor(() =>
      expect(traceCalls().at(-1)?.url.searchParams.get('min_duration_ms')).toBe('900'),
    );
  });
});
