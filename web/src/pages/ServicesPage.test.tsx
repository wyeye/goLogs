import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { formatLocalShortDateTime, formatLocalWindowTime } from '../lib/time';
import { VolumeChart } from './ServicesPage';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;

const servicesResponse = {
  items: [
    {
      name: 'order-svc',
      log_count: 1000,
      error_count: 10,
      warn_count: 20,
      last_seen_us: NOW * 1000,
      instance_count: 3,
      active_instance_count: 1,
      langs: ['java'],
    },
  ],
  window: { from_us: (NOW - 86_400_000) * 1000, to_us: NOW * 1000, clamped: false },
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
      log_count: 100,
    },
    {
      name: 'order-svc-old',
      host: 'node-old',
      version: '0.9.0',
      lang: 'java',
      sdk: 'golog-java/0.1.0',
      last_seen_us: (NOW - 3 * 86_400_000) * 1000,
      log_count: 10,
    },
  ],
};

const logsResponse = {
  items: [],
  next_cursor: null,
  window: { from_us: (NOW - 86_400_000) * 1000, to_us: NOW * 1000, clamped: false },
  stats: { path: 'hot', scanned_segments: 0, elapsed_ms: 1 },
  warnings: [],
};

const statsResponse = {
  series: [
    { ts_us: NOW * 1000, log_count: 1000, error_count: 10, warn_count: 20, byte_count: 1024 },
  ],
  step: '1h',
  window: servicesResponse.window,
  warnings: [],
};

let stub: FetchStub;

beforeEach(() => {
  stub = stubFetch([
    { path: '/api/v1/services', body: servicesResponse },
    { path: '/api/v1/stats/overview', body: statsResponse },
  ]);
});

afterEach(() => {
  stub.restore();
});

describe('ServicesPage', () => {
  it('computes the default window once instead of making a new query key each render', async () => {
    renderApp(['/services']);

    expect((await screen.findAllByText('order-svc')).length).toBeGreaterThan(0);
    expect(await screen.findByText(/Bars: log volume|柱状/)).toBeInTheDocument();

    // Give React Query time to settle: the old Date.now()-in-render key
    // produced a fresh query (and request) on every render.
    await new Promise((resolve) => setTimeout(resolve, 50));

    const serviceCalls = stub.calls.filter((call) => call.url.pathname === '/api/v1/services');
    const statsCalls = stub.calls.filter(
      (call) => call.url.pathname === '/api/v1/stats/overview',
    );
    expect(serviceCalls).toHaveLength(1);
    expect(statsCalls).toHaveLength(1);

    const params = serviceCalls[0]?.url.searchParams;
    expect(Number(params?.get('to')) - Number(params?.get('from'))).toBe(86_400_000);
  });

  it('shows window-active instances instead of the historical total and filters logs by instance', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      { path: '/api/v1/services/order-svc/instances', body: instancesResponse },
      { path: '/api/v1/stats/overview', body: statsResponse },
      { path: '/api/v1/logs', body: logsResponse },
      { path: '/api/v1/apps', body: { items: [] } },
    ]);
    const window = `from=${NOW - 86_400_000}&to=${NOW}`;
    renderApp([`/services?${window}`]);

    const row = (await screen.findAllByRole('row')).find((item) =>
      item.textContent?.includes('order-svc'),
    ) as HTMLElement;
    const cells = within(row).getAllByRole('cell');
    // 3 identities ever registered, only 1 seen inside this window.
    expect(cells[4]).toHaveTextContent('1');
    expect(cells[4]?.getAttribute('title')).toContain('历史共登记 3 个');

    await userEvent.click(within(row).getByRole('button', { name: '实例' }));
    expect(await screen.findByText('order-svc-old')).toBeInTheDocument();
    const activeLink = screen.getByRole('button', { name: 'order-svc-1' });
    const staleRow = screen.getByText('order-svc-old').closest('tr');
    expect(staleRow).toHaveClass('is-stale');
    expect(within(staleRow as HTMLElement).getByText('历史')).toBeInTheDocument();

    await userEvent.click(activeLink);
    await waitFor(() => {
      const logs = stub.calls.filter((call) => call.url.pathname === '/api/v1/logs');
      expect(logs.at(-1)?.url.searchParams.get('instance')).toBe('order-svc-1');
      expect(logs.at(-1)?.url.searchParams.getAll('service')).toEqual(['order-svc']);
    });
  });

  it('draws nice y-axis ticks, time labels and a focusable bucket tooltip', () => {
    const base = NOW * 1000;
    const series = [
      { ts_us: base - 2 * 3_600_000_000, log_count: 1200, bytes: 1, warn_count: 30, error_count: 12 },
      { ts_us: base - 3_600_000_000, log_count: 800, bytes: 1, warn_count: 10, error_count: 4 },
      { ts_us: base, log_count: 1500, bytes: 1, warn_count: 50, error_count: 25 },
    ];
    const { container } = render(<VolumeChart series={series} />);

    const svg = screen.getByRole('img', { name: /每小时日志量|Hourly log volume/ });
    expect(svg).toBeInTheDocument();
    // About 3-4 y-axis gridlines with count labels.
    const grids = container.querySelectorAll('.chart-grid');
    expect(grids.length).toBeGreaterThanOrEqual(3);
    expect(grids.length).toBeLessThanOrEqual(4);
    expect(within(svg as unknown as HTMLElement).getByText('0')).toBeInTheDocument();
    // X-axis labels are formatted from the bucket start (about 6, here all 3).
    expect(
      within(svg as unknown as HTMLElement).getByText(formatLocalShortDateTime(series[0]!.ts_us)),
    ).toBeInTheDocument();
    expect(
      within(svg as unknown as HTMLElement).getByText(formatLocalShortDateTime(series[2]!.ts_us)),
    ).toBeInTheDocument();

    const bucket = screen.getByLabelText(
      `${formatLocalWindowTime(series[1]!.ts_us)} · 日志量: 800 · 错误数: 4 · 警告数: 10`,
    );
    fireEvent.focus(bucket);
    const tooltip = container.querySelector('.chart-tooltip');
    expect(tooltip).not.toBeNull();
    expect(tooltip).toHaveTextContent(formatLocalWindowTime(series[1]!.ts_us));
    expect(tooltip).toHaveTextContent('日志量: 800');
    expect(tooltip).toHaveTextContent('错误数: 4');
    expect(tooltip).toHaveTextContent('警告数: 10');

    fireEvent.blur(bucket);
    expect(container.querySelector('.chart-tooltip')).toBeNull();
  });

  it('renders warnings from the services and stats responses', async () => {
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/services',
        body: { ...servicesResponse, warnings: ['window_clamped'] },
      },
      {
        path: '/api/v1/stats/overview',
        body: { ...statsResponse, warnings: ['cold_unavailable'] },
      },
    ]);
    renderApp([`/services?from=${NOW - 86_400_000}&to=${NOW}`]);
    expect(await screen.findAllByText('order-svc')).not.toHaveLength(0);
    expect(await screen.findByText(t('Window clamped to retention'))).toBeInTheDocument();
    expect(screen.getByText(t('Cold path unavailable'))).toBeInTheDocument();
  });
});
