import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';
import { sharePercent } from './StoragePage';
import type { StorageUsageResponse } from '../api/types';

const GB = 1024 ** 3;

function usage(over: Partial<StorageUsageResponse> = {}): StorageUsageResponse {
  return {
    generated_us: 1_735_689_600_000_000,
    totals: { database_bytes: 2 * GB, object_store_bytes: 8 * GB, total_bytes: 10 * GB, redis_memory_bytes: 0.5 * GB },
    database: {
      available: true,
      dialect: 'mysql',
      total_bytes: 2 * GB,
      data_bytes: 1.5 * GB,
      index_bytes: 0.5 * GB,
      hot_logs: { tables: 15, rows: 1000, total_bytes: 1.5 * GB },
      hot_spans: { tables: 15, rows: 500, total_bytes: 0.4 * GB },
      meta: { tables: 9, rows: 80, total_bytes: 0.1 * GB },
      tables: [
        {
          name: 'log_hot_20250101',
          kind: 'hot_log',
          rows: 1000,
          data_bytes: GB,
          index_bytes: 0.2 * GB,
          total_bytes: 1.2 * GB,
        },
      ],
    },
    object_store: {
      available: true,
      type: 's3',
      stored_bytes: 7 * GB,
      raw_bytes: 70 * GB,
      segments: 42,
      rows: 123456,
      pending_delete_bytes: GB,
      pending_delete_segments: 3,
      logs: { stored_bytes: 6 * GB, raw_bytes: 60 * GB, segments: 30, rows: 1 },
      spans: { stored_bytes: GB, raw_bytes: 10 * GB, segments: 12, rows: 1 },
    },
    redis: {
      available: true,
      used_bytes: 0.5 * GB,
      rss_bytes: 0.6 * GB,
      peak_bytes: 0.7 * GB,
      max_bytes: 2 * GB,
      keys: 1234,
      stream_bytes: 0.4 * GB,
      stream_entries: 99,
      other_bytes: 0.1 * GB,
      streams: [{ stream: 'buf', partition: 3, entries: 99, bytes: 0.4 * GB }],
    },
    apps: [
      {
        app_id: '1001',
        name: 'acme-mall',
        object_bytes: 6 * GB,
        pending_delete_bytes: 0,
        object_segments: 30,
        db_bytes: GB,
        total_bytes: 7 * GB,
        services: [
          {
            service: 'order-svc',
            object_bytes: 6 * GB,
            object_raw_bytes: 60 * GB,
            object_segments: 30,
            object_rows: 10,
            pending_delete_bytes: 0,
            db_bytes: GB,
            db_rows: 10,
            total_bytes: 7 * GB,
          },
        ],
      },
      {
        app_id: '1002',
        name: 'empty-app',
        object_bytes: 0,
        pending_delete_bytes: 0,
        object_segments: 0,
        db_bytes: 0,
        total_bytes: 0,
        services: [],
      },
    ],
    unattributed: {
      app_id: '',
      name: '',
      object_bytes: GB,
      pending_delete_bytes: GB,
      object_segments: 5,
      db_bytes: GB,
      total_bytes: 3 * GB,
      services: [
        {
          service: 'shared-svc',
          object_bytes: GB,
          object_raw_bytes: 10 * GB,
          object_segments: 5,
          object_rows: 1,
          pending_delete_bytes: GB,
          db_bytes: GB,
          db_rows: 1,
          total_bytes: 3 * GB,
          shared_by_apps: 2,
        },
      ],
    },
    warnings: [],
    ...over,
  };
}

let stub: FetchStub;

afterEach(() => stub?.restore());

describe('sharePercent', () => {
  it('clamps and guards against an empty whole', () => {
    expect(sharePercent(1, 4)).toBe(25);
    expect(sharePercent(5, 4)).toBe(100);
    expect(sharePercent(-1, 4)).toBe(0);
    expect(sharePercent(1, 0)).toBe(0);
    expect(sharePercent(Number.NaN, 4)).toBe(0);
  });
});

describe('StoragePage', () => {
  beforeEach(() => {
    stub = stubFetch([{ path: '/api/v1/storage/usage', body: usage() }]);
  });

  it('shows the totals of the database and the object store', async () => {
    renderApp(['/storage']);
    expect(await screen.findByTestId('storage-total')).toHaveTextContent('10.00 GB');
    expect(screen.getByTestId('storage-total-db')).toHaveTextContent('2.00 GB');
    expect(screen.getByTestId('storage-total-db')).toHaveTextContent('MySQL');
    expect(screen.getByTestId('storage-total-store')).toHaveTextContent('8.00 GB');
    expect(screen.getByTestId('storage-total-store')).toHaveTextContent('S3');

    const store = screen.getByTestId('storage-object-store');
    expect(within(store).getByText(/10\.0×/)).toBeInTheDocument();
    const db = screen.getByTestId('storage-database');
    expect(within(db).getByText('log_hot_20250101')).toBeInTheDocument();
  });

  it('shows Redis memory beside, not inside, the persistent total', async () => {
    renderApp(['/storage']);
    expect(await screen.findByTestId('storage-total-redis')).toHaveTextContent('512.0 MB');
    expect(screen.getByTestId('storage-total')).toHaveTextContent('10.00 GB');
    const card = screen.getByTestId('storage-redis');
    expect(within(card).getByText('buf:{3}')).toBeInTheDocument();
    expect(within(card).getByText('2.00 GB')).toBeInTheDocument(); // memory limit
    expect(within(card).getByRole('meter', { name: /Memory used|内存已用/ })).toHaveAttribute(
      'aria-valuenow',
      '25',
    );
  });

  it('renders a report whose arrays are null instead of empty', async () => {
    // Go marshals a nil slice to null; an older server sends that for an empty
    // degradation list. The page must render, not crash on `.length`.
    const body = usage();
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/storage/usage',
        body: {
          ...body,
          warnings: null,
          apps: null,
          database: { ...body.database, tables: null },
          redis: { ...body.redis, streams: null },
          unattributed: { ...body.unattributed, services: null },
        },
      },
    ]);
    renderApp(['/storage']);
    expect(await screen.findByTestId('storage-total')).toHaveTextContent('10.00 GB');
    // The page rendered: no error boundary, no "partial report" banner.
    expect(screen.queryByText(/页面出错/)).not.toBeInTheDocument();
    expect(screen.queryByText(/Cannot read properties/)).not.toBeInTheDocument();
    expect(screen.queryByText(/The report is partial/)).not.toBeInTheDocument();
  });

  it('lists applications and expands their services', async () => {
    renderApp(['/storage']);
    expect(await screen.findByText('acme-mall')).toBeInTheDocument();
    expect(screen.queryByText('order-svc')).not.toBeInTheDocument();
    fireEvent.click(screen.getByText('acme-mall'));
    expect(await screen.findByText('order-svc')).toBeInTheDocument();
    // An application without usage is still listed.
    expect(screen.getByText('empty-app')).toBeInTheDocument();
  });

  it('shows unattributed services and marks names shared by applications', async () => {
    renderApp(['/storage']);
    const row = await screen.findByText(/Unattributed|未归属/);
    fireEvent.click(row);
    expect(await screen.findByText('shared-svc')).toBeInTheDocument();
    expect(screen.getByText(/shared by 2 apps|被 2 个应用共用/)).toBeInTheDocument();
  });

  it('refresh asks the server to recompute and shows the new numbers', async () => {
    renderApp(['/storage']);
    await screen.findByTestId('storage-total');
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/storage/usage',
        body: usage({ totals: { database_bytes: 0, object_store_bytes: 0, total_bytes: 3 * GB, redis_memory_bytes: 0 } }),
      },
    ]);
    fireEvent.click(screen.getByRole('button', { name: /Refresh|刷新/ }));
    await waitFor(() => expect(screen.getByTestId('storage-total')).toHaveTextContent('3.00 GB'));
    const refreshCall = stub.calls.find((call) => call.url.pathname === '/api/v1/storage/usage');
    expect(refreshCall?.url.searchParams.get('refresh')).toBe('true');
  });

  it('degrades the Redis section without touching the others', async () => {
    stub.restore();
    const base = usage();
    stub = stubFetch([
      {
        path: '/api/v1/storage/usage',
        body: usage({ redis: { ...base.redis, available: false, error: 'redis memory unavailable' } }),
      },
    ]);
    renderApp(['/storage']);
    const card = await screen.findByTestId('storage-redis');
    expect(within(card).getByRole('alert')).toHaveTextContent(/redis memory unavailable/);
    expect(screen.getByTestId('storage-total-redis')).toHaveTextContent('-');
    expect(screen.getByTestId('storage-total')).toHaveTextContent('10.00 GB');
  });

  it('degrades a section whose statistics are unavailable', async () => {
    stub.restore();
    const base = usage();
    stub = stubFetch([
      {
        path: '/api/v1/storage/usage',
        body: usage({
          database: { ...base.database, available: false, error: 'table statistics unavailable' },
        }),
      },
    ]);
    renderApp(['/storage']);
    const db = await screen.findByTestId('storage-database');
    expect(within(db).getByRole('alert')).toHaveTextContent(/table statistics unavailable/);
    expect(screen.getByTestId('storage-total-db')).toHaveTextContent('-');
    expect(screen.getByTestId('storage-total-store')).toHaveTextContent('8.00 GB');
  });

  it('translates storage warning codes in the partial report banner', async () => {
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/storage/usage',
        body: usage({ warnings: ['catalog_unavailable', 'hot_tables_truncated'] }),
      },
    ]);
    renderApp(['/storage']);
    expect(await screen.findByTestId('storage-total')).toBeInTheDocument();
    const banner = screen.getByText(/报告不完整|report is partial/);
    expect(banner).toHaveTextContent(t('catalog_unavailable'));
    expect(banner).toHaveTextContent(t('hot_tables_truncated'));
    expect(banner).not.toHaveTextContent('catalog_unavailable');
  });
});
