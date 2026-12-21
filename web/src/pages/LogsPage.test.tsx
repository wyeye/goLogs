import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { LogRecord } from '../api/types';
import { t } from '../i18n';
import { formatLocalWindowTime } from '../lib/time';
import { SAVED_QUERIES_KEY } from '../lib/savedQueries';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const FROM = NOW - 900_000;
const TO = NOW;

const makeLog = (id: string, msg: string): LogRecord => ({
  id,
  ts_us: NOW * 1000 - Number(id) * 1000,
  level: 'INFO',
  service: 'order-svc',
  instance: 'order-svc-1',
  trace_id: '',
  span_id: '',
  logger: 'order/service',
  caller: 'service.go:42',
  msg,
  fields: { order_id: Number(id) },
  error: null,
  flags: {},
});

const servicesResponse = {
  items: [
    {
      name: 'order-svc',
      log_count: 1000,
      error_count: 10,
      warn_count: 20,
      last_seen_us: NOW * 1000,
      instance_count: 2,
      langs: ['java'],
    },
  ],
  window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false },
  warnings: [],
};

const instancesResponse = {
  service: 'order-svc',
  items: [
    {
      name: 'order-svc-1',
      host: 'node-1',
      version: '1.0.0',
      lang: 'java',
      sdk: 'golog-java/0.1.0',
      last_seen_us: NOW * 1000,
      log_count: 10,
    },
    {
      name: 'order-svc-2',
      host: 'node-2',
      version: '1.0.0',
      lang: 'java',
      sdk: 'golog-java/0.1.0',
      last_seen_us: NOW * 1000,
      log_count: 5,
    },
    {
      // A previous pod that did not report inside the search window.
      name: 'order-svc-old',
      host: 'node-old',
      version: '0.9.0',
      lang: 'java',
      sdk: 'golog-java/0.1.0',
      last_seen_us: (NOW - 3 * 86_400_000) * 1000,
      log_count: 1,
    },
  ],
};

const page1 = {
  items: [makeLog('1', 'first-page-log'), makeLog('2', 'second-row')],
  next_cursor: 'cursor-1',
  window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false },
  stats: {
    path: 'cold',
    scanned_segments: 3,
    scanned_bytes: 1024,
    pruned_segments: 9,
    elapsed_ms: 12,
    scan_truncated: false,
  },
  warnings: ['recent_gap'],
};

const page2 = {
  items: [makeLog('3', 'third-page-log')],
  next_cursor: null,
  window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false },
  stats: page1.stats,
  warnings: [] as string[],
};

let stub: FetchStub;

function logCalls() {
  return stub.calls.filter((call) => call.url.pathname === '/api/v1/logs');
}

/** IntersectionObserver that immediately reports "visible" on observe(). */
class AutoIntersectingObserver implements IntersectionObserver {
  static instances: AutoIntersectingObserver[] = [];
  readonly root: Element | Document | null;
  readonly rootMargin: string;
  readonly thresholds: readonly number[] = [];
  private readonly callback: IntersectionObserverCallback;

  constructor(callback: IntersectionObserverCallback, options?: IntersectionObserverInit) {
    this.callback = callback;
    this.root = options?.root ?? null;
    this.rootMargin = options?.rootMargin ?? '';
    AutoIntersectingObserver.instances.push(this);
  }

  observe(target: Element): void {
    this.callback(
      [
        {
          isIntersecting: true,
          target,
          intersectionRatio: 1,
        } as IntersectionObserverEntry,
      ],
      this,
    );
  }
  unobserve(): void {}
  disconnect(): void {}
  takeRecords(): IntersectionObserverEntry[] {
    return [];
  }
}

beforeEach(() => {
  stub = stubFetch([
    { path: '/api/v1/services', body: servicesResponse },
    { path: '/api/v1/services/order-svc/instances', body: instancesResponse },
    {
      path: '/api/v1/logs',
      bodyFor: (url) => (url.searchParams.get('cursor') ? page2 : page1),
    },
  ]);
});

afterEach(() => {
  stub.restore();
});

describe('LogsPage', () => {
  it('loads the first page with URL filters and keeps the cursor window stable', async () => {
    const user = userEvent.setup();
    renderApp([`/logs?from=${FROM}&to=${TO}&service=order-svc`]);

    expect(await screen.findByText('first-page-log')).toBeInTheDocument();
    const firstCalls = logCalls();
    expect(firstCalls).toHaveLength(1);
    expect(firstCalls[0]?.url.searchParams.getAll('service')).toEqual(['order-svc']);
    expect(firstCalls[0]?.url.searchParams.get('level_min')).toBe('DEBUG');
    expect(firstCalls[0]?.url.searchParams.get('from')).toBe(String(FROM));
    expect(firstCalls[0]?.url.searchParams.get('to')).toBe(String(TO));
    expect(firstCalls[0]?.url.searchParams.get('cursor')).toBeNull();

    // warnings + stats strip are rendered from the last page
    expect(screen.getByText(t('Recent window is incomplete'))).toBeInTheDocument();
    expect(screen.getByRole('link', { name: /打开实时日志|Open live tail/ })).toBeInTheDocument();
    expect(screen.getByText(/扫描/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Load more') }));
    expect(await screen.findByText('third-page-log')).toBeInTheDocument();

    // The first page's recent_gap warning must stay visible after loading a
    // page whose warnings array is empty.
    expect(screen.getByText(t('Recent window is incomplete'))).toBeInTheDocument();

    const calls = logCalls();
    expect(calls).toHaveLength(2);
    const second = calls[1]?.url.searchParams;
    expect(second?.get('cursor')).toBe('cursor-1');
    // The window is pinned: paging never widens or shifts it.
    expect(second?.get('from')).toBe(String(FROM));
    expect(second?.get('to')).toBe(String(TO));
  });

  it('filters by application: sends app_id, narrows services and clears the service selection', async () => {
    const user = userEvent.setup();
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [
            { id: '7', name: 'billing', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] },
            { id: '8', name: 'orders', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] },
          ],
        },
      },
      { path: '/api/v1/services', body: servicesResponse },
      { path: '/api/v1/logs', body: page2 },
    ]);
    renderApp([`/logs?from=${FROM}&to=${TO}&service=order-svc`]);
    await screen.findByText('third-page-log');

    await user.selectOptions(await screen.findByLabelText(t('Application')), '7');

    await waitFor(() => {
      const last = logCalls().at(-1)?.url.searchParams;
      expect(last?.get('app_id')).toBe('7');
      expect(last?.getAll('service')).toEqual([]);
    });
    const serviceCalls = stub.calls.filter((call) => call.url.pathname === '/api/v1/services');
    expect(serviceCalls.at(-1)?.url.searchParams.get('app_id')).toBe('7');
  });

  it('offers the instances reported in this window and filters by the selected one', async () => {
    const user = userEvent.setup();
    renderApp([`/logs?from=${FROM}&to=${TO}&service=order-svc&instance=order-svc-1`]);

    expect(await screen.findByText('first-page-log')).toBeInTheDocument();
    await waitFor(() =>
      expect(logCalls().at(-1)?.url.searchParams.get('instance')).toBe('order-svc-1'),
    );

    // Random Kubernetes pod names are listed, never typed; identities that did
    // not report inside the window are omitted.
    const select = screen.getByLabelText(t('Instance')) as HTMLSelectElement;
    await waitFor(() => expect(select.value).toBe('order-svc-1'));
    expect([...select.options].map((option) => option.value)).toEqual([
      '',
      'order-svc-1',
      'order-svc-2',
    ]);

    await user.selectOptions(select, 'order-svc-2');
    await waitFor(() => {
      const last = logCalls().at(-1)?.url.searchParams;
      expect(last?.get('instance')).toBe('order-svc-2');
      expect(last?.getAll('service')).toEqual(['order-svc']);
    });

    // Selecting "all instances" removes the filter again.
    await user.selectOptions(select, '');
    await waitFor(() => expect(logCalls().at(-1)?.url.searchParams.get('instance')).toBeNull());
  });

  it('does not auto-fetch every page when the paging sentinel is visible', async () => {
    // Replace the fetch stub first: stub.fetch.restore() would also drop the
    // IntersectionObserver stub if that were installed before it.
    stub.restore();
    const page = (from: number, cursor: string | null) => ({
      items: Array.from({ length: 100 }, (_, index) => {
        const id = String(from + index);
        return makeLog(id, `log-${id}`);
      }),
      next_cursor: cursor,
      window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false },
      stats: page1.stats,
      warnings: [],
    });
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      {
        path: '/api/v1/logs',
        bodyFor: (url) => {
          const cursor = url.searchParams.get('cursor');
          if (cursor === 'cursor-2') return page(201, null);
          if (cursor === 'cursor-1') return page(101, 'cursor-2');
          return page(1, 'cursor-1');
        },
      },
    ]);
    AutoIntersectingObserver.instances = [];
    vi.stubGlobal('IntersectionObserver', AutoIntersectingObserver);

    renderApp([`/logs?from=${FROM}&to=${TO}`]);
    expect(await screen.findByText('log-1')).toBeInTheDocument();

    // One observer-triggered page is fine; the observer must not be recreated
    // after that page (old code fetched every page until exhaustion).
    await waitFor(() => expect(logCalls()).toHaveLength(2));
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(logCalls()).toHaveLength(2);
    expect(logCalls().some((call) => call.url.searchParams.get('cursor') === 'cursor-2')).toBe(false);

    // The sentinel lives inside the virtual scroll container.
    expect(screen.getByTestId('log-table-scroll')).toContainElement(
      screen.getByTestId('log-table-end'),
    );
  });

  it('clears span_id together with trace_id', async () => {
    const user = userEvent.setup();
    renderApp([`/logs?from=${FROM}&to=${TO}&trace_id=abc&span_id=def`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();

    await user.clear(screen.getByLabelText(t('Trace ID')));
    await user.click(screen.getByRole('button', { name: t('Search') }));
    await waitFor(() => expect(logCalls()).toHaveLength(2));

    const params = logCalls().at(-1)?.url.searchParams;
    expect(params?.get('trace_id')).toBeNull();
    expect(params?.get('span_id')).toBeNull();
  });

  it('converts a relative quick range into an absolute request window', async () => {
    const user = userEvent.setup();
    renderApp(['/logs?from=' + FROM + '&to=' + TO]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Last 1 hour') }));
    await waitFor(() => expect(logCalls().length).toBe(2));

    const params = logCalls()[1]?.url.searchParams;
    const from = Number(params?.get('from'));
    const to = Number(params?.get('to'));
    expect(to - from).toBe(3_600_000);
    expect(Math.abs(to - Date.now())).toBeLessThan(10_000);
    expect(params?.get('cursor')).toBeNull();
  });

  it('offers a shrink-to-max action when the window is too large', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      {
        path: '/api/v1/logs',
        status: 400,
        body: {
          error: {
            code: 'TIME_RANGE_TOO_LARGE',
            message: 'window is too large',
            details: { max_window_seconds: 3600 },
          },
        },
      },
    ]);
    const user = userEvent.setup();
    renderApp([`/logs?from=${FROM}&to=${TO}`]);

    expect(await screen.findByText('TIME_RANGE_TOO_LARGE')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: t('Shrink to max') }));
    await waitFor(() => expect(logCalls().length).toBeGreaterThanOrEqual(2));

    const params = logCalls().at(-1)?.url.searchParams;
    expect(Number(params?.get('to')) - Number(params?.get('from'))).toBe(3_600_000);
  });

  it('renders the real recent-gap range from the response', async () => {
    stub.restore();
    const gap = { from_us: (TO - 300_000) * 1000, to_us: TO * 1000, min_level: 'WARN' as const };
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      { path: '/api/v1/logs', body: { ...page1, recent_gap: gap } },
    ]);
    renderApp([`/logs?from=${FROM}&to=${TO}`]);

    expect(
      await screen.findByText(
        t('Logs below {level} in {from} – {to} may be missing until sealed (they appear automatically after sealing).', {
          level: 'WARN',
          from: formatLocalWindowTime(gap.from_us),
          to: formatLocalWindowTime(gap.to_us),
        }),
      ),
    ).toBeInTheDocument();
  });

  it('shows the time window only once, in the right-side range line', async () => {
    renderApp([`/logs?from=${FROM}&to=${TO}`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();
    expect(screen.getAllByTestId('range-summary')).toHaveLength(1);
    expect(document.querySelector('.logs-page .page-subtitle')).toBeNull();
  });

  it('saves, applies and deletes a query in localStorage', async () => {
    const user = userEvent.setup();
    renderApp([`/logs?from=${FROM}&to=${TO}&q=timeout`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Last 1 hour') }));
    await waitFor(() => expect(logCalls().length).toBe(2));

    await user.click(screen.getByRole('button', { name: t('Save current query') }));
    await user.type(screen.getByLabelText(t('Query name')), 'orders-relative');
    await user.click(screen.getByRole('button', { name: t('Save') }));

    expect(await screen.findByRole('option', { name: 'orders-relative' })).toBeInTheDocument();
    const stored = JSON.parse(localStorage.getItem(SAVED_QUERIES_KEY) ?? '[]') as Array<{
      window: { kind: string; quick?: string };
      filters: { q: string };
    }>;
    expect(stored).toHaveLength(1);
    expect(stored[0]?.window).toEqual({ kind: 'relative', quick: '1h' });
    expect(stored[0]?.filters.q).toBe('timeout');

    // Reset removes the filter, then applying the saved query restores it.
    await user.click(screen.getByRole('button', { name: t('Reset filters') }));
    await waitFor(() => expect(logCalls().at(-1)?.url.searchParams.get('q')).toBeNull());
    await user.selectOptions(screen.getByRole('combobox', { name: t('Saved queries') }), 'orders-relative');
    await user.click(screen.getByRole('button', { name: t('Apply') }));
    await waitFor(() => expect(logCalls().at(-1)?.url.searchParams.get('q')).toBe('timeout'));
    const applied = logCalls().at(-1)?.url.searchParams;
    expect(Number(applied?.get('to')) - Number(applied?.get('from'))).toBe(3_600_000);

    await user.selectOptions(screen.getByRole('combobox', { name: t('Saved queries') }), 'orders-relative');
    await user.click(screen.getByRole('button', { name: t('Delete') }));
    expect(screen.queryByRole('option', { name: 'orders-relative' })).not.toBeInTheDocument();
    expect(localStorage.getItem(SAVED_QUERIES_KEY)).toBe('[]');
  });

  it('offers a copy-link button for the absolute URL', async () => {
    renderApp([`/logs?from=${FROM}&to=${TO}`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: new RegExp(t('Copy link')) }),
    ).toBeInTheDocument();
  });
  it('keeps app_id when saving and applying a query', async () => {
    const user = userEvent.setup();
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [{ id: '7', name: 'billing', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] }],
        },
      },
      { path: '/api/v1/services', body: servicesResponse },
      { path: '/api/v1/logs', body: page1 },
    ]);
    renderApp([`/logs?from=${FROM}&to=${TO}&app_id=7&q=timeout`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();
    expect(logCalls().at(-1)?.url.searchParams.get('app_id')).toBe('7');

    await user.click(screen.getByRole('button', { name: t('Save current query') }));
    await user.type(screen.getByLabelText(t('Query name')), 'billing-timeout');
    await user.click(screen.getByRole('button', { name: t('Save') }));
    const stored = JSON.parse(localStorage.getItem(SAVED_QUERIES_KEY) ?? '[]') as Array<{
      filters: { app_id: string };
    }>;
    expect(stored[0]?.filters.app_id).toBe('7');

    await user.click(screen.getByRole('button', { name: t('Reset filters') }));
    await waitFor(() => expect(logCalls().at(-1)?.url.searchParams.get('app_id')).toBeNull());
    await user.selectOptions(
      screen.getByRole('combobox', { name: t('Saved queries') }),
      'billing-timeout',
    );
    await user.click(screen.getByRole('button', { name: t('Apply') }));
    // The identical query may come from the React Query cache, so assert the
    // applied URL state through the controls instead of a new network call.
    await waitFor(() =>
      expect((screen.getByLabelText(t('Application')) as HTMLSelectElement).value).toBe('7'),
    );
    expect(screen.getByLabelText(t('Keyword'))).toHaveValue('timeout');
  });

  it('retries only the failed next page instead of refetching every loaded page', async () => {
    const user = userEvent.setup();
    stub.restore();
    let failNext = true;
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      {
        path: '/api/v1/logs',
        statusFor: (url) => (url.searchParams.get('cursor') && failNext ? 400 : 200),
        bodyFor: (url) => {
          if (!url.searchParams.get('cursor')) return page1;
          if (failNext) {
            failNext = false;
            return {
              error: { code: 'INVALID_PARAM', message: 'next page rejected' },
            };
          }
          return page2;
        },
      },
    ]);
    renderApp([`/logs?from=${FROM}&to=${TO}`]);
    expect(await screen.findByText('first-page-log')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Load more') }));
    expect(await screen.findByText('next page rejected')).toBeInTheDocument();
    expect(logCalls()).toHaveLength(2);

    await user.click(screen.getByRole('button', { name: t('Retry') }));
    expect(await screen.findByText('third-page-log')).toBeInTheDocument();
    const calls = logCalls();
    // One initial page + failed page + retried page (cursor-1 again), never a
    // cursorless full refetch of the loaded pages.
    expect(calls).toHaveLength(3);
    expect(calls.filter((call) => !call.url.searchParams.get('cursor'))).toHaveLength(1);
    expect(calls[2]?.url.searchParams.get('cursor')).toBe('cursor-1');
  });
});
