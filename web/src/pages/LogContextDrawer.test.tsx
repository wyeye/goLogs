import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type { LogRecord } from '../api/types';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const FROM = NOW - 900_000;
const TO = NOW;
const ANCHOR_TS = (NOW - 300_000) * 1000;
const TRACE_ID = 'b'.repeat(32);

const makeLog = (overrides: Partial<LogRecord>): LogRecord => ({
  id: 'anchor',
  ts_us: ANCHOR_TS,
  level: 'ERROR',
  service: 'order-svc',
  instance: 'order-svc-1',
  trace_id: TRACE_ID,
  span_id: 'c'.repeat(16),
  logger: 'order/service',
  caller: 'service.go:42',
  msg: 'query timeout exceeded',
  fields: { order_id: 42 },
  error: { type: 'context deadline exceeded', message: 'timeout after 3s', stack: '' },
  flags: {},
  ...overrides,
});

const contextResponse = {
  anchor_id: 'anchor',
  scope: 'instance',
  window: { from_us: ANCHOR_TS - 5 * 60e6, to_us: ANCHOR_TS + 5 * 60e6 },
  items: [
    makeLog({ id: 'before', ts_us: ANCHOR_TS - 2_000_000, msg: 'waiting for timeout' }),
    makeLog({}),
    makeLog({ id: 'after', ts_us: ANCHOR_TS + 1_500_000, level: 'INFO', msg: 'retry scheduled' }),
  ],
};

let stub: FetchStub;

beforeEach(() => {
  stub = stubFetch([
    {
      path: '/api/v1/logs/anchor/context',
      body: contextResponse,
    },
    {
      path: '/api/v1/logs',
      body: {
        items: [],
        next_cursor: null,
        window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false },
        stats: { path: 'hot', scanned_segments: 0, elapsed_ms: 1 },
        warnings: [],
      },
    },
    {
      path: '/api/v1/services',
      body: { items: [], window: { from_us: FROM * 1000, to_us: TO * 1000, clamped: false }, warnings: [] },
    },
    { path: '/api/v1/apps', body: { items: [] } },
  ]);
});

afterEach(() => {
  stub.restore();
});

const path =
  `/logs/anchor/context?hint_service=order-svc&hint_ts_us=${ANCHOR_TS}` +
  `&scope=instance&before=0&after=5&q=timeout&from=${FROM}&to=${TO}`;

describe('LogContextDrawer', () => {
  it('separates before/anchor/after and shows relative offsets', async () => {
    renderApp([path]);

    const drawer = await screen.findByRole('dialog', {
      name: t('Context for {id}', { id: 'anchor' }),
    });

    // Server rejects before=0, so the drawer clamps the URL draft to 1.
    const call = stub.calls.find((item) => item.url.pathname === '/api/v1/logs/anchor/context');
    await waitFor(() => expect(call).toBeDefined());
    expect(call?.url.searchParams.get('before')).toBe('1');
    expect(call?.url.searchParams.get('after')).toBe('5');
    expect(call?.url.searchParams.get('service')).toBe('order-svc');
    expect(call?.url.searchParams.get('ts_us')).toBe(String(ANCHOR_TS));

    const before = await within(drawer).findByRole('region', {
      name: t('Before anchor · {count}', { count: 1 }),
    });
    expect(before.querySelector('.context-msg')).toHaveTextContent('waiting for timeout');
    expect(before.querySelector('.context-offset')).toHaveTextContent('-2.00s');

    const anchor = await within(drawer).findByRole('region', { name: t('Anchor record') });
    expect(anchor).toHaveTextContent('query timeout exceeded');
    expect(within(anchor).getByText(t('Anchor'))).toBeInTheDocument();
    // Keyword matches are highlighted inside the anchor message.
    expect(anchor.querySelector('mark.hl')).toHaveTextContent('timeout');

    const after = await within(drawer).findByRole('region', {
      name: t('After anchor · {count}', { count: 1 }),
    });
    expect(after.querySelector('.context-msg')).toHaveTextContent('retry scheduled');
    expect(after.querySelector('.context-offset')).toHaveTextContent('+1.50s');
  });

  it('expands a surrounding record to its full payload and actions', async () => {
    const user = userEvent.setup();
    renderApp([path]);

    const drawer = await screen.findByRole('dialog', {
      name: t('Context for {id}', { id: 'anchor' }),
    });
    const before = await within(drawer).findByRole('region', {
      name: t('Before anchor · {count}', { count: 1 }),
    });
    const row = before.querySelector('.context-row') as HTMLElement;
    expect(row).toHaveAttribute('aria-expanded', 'false');

    await user.click(row);
    expect(row).toHaveAttribute('aria-expanded', 'true');
    expect(before.querySelector('.context-detail-msg')).toHaveTextContent('waiting for timeout');
    expect(within(before).getByRole('button', { name: t('Open in log search') })).toBeInTheDocument();
    expect(within(before).getByRole('button', { name: t('Open trace') })).toBeInTheDocument();
  });

  it('closes on Escape', async () => {
    renderApp([path]);
    await screen.findByRole('dialog', { name: t('Context for {id}', { id: 'anchor' }) });

    fireEvent.keyDown(document.body, { key: 'Escape' });
    await waitFor(() =>
      expect(
        screen.queryByRole('dialog', { name: t('Context for {id}', { id: 'anchor' }) }),
      ).not.toBeInTheDocument(),
    );
  });

  it('keeps app_id when opening a surrounding record in log search', async () => {
    const user = userEvent.setup();
    const withApp = `${path}&app_id=7`;
    renderApp([withApp]);

    const drawer = await screen.findByRole('dialog', {
      name: t('Context for {id}', { id: 'anchor' }),
    });
    const anchor = await within(drawer).findByRole('region', { name: t('Anchor record') });
    await user.click(within(anchor).getByRole('button', { name: t('Open in log search') }));

    await waitFor(() => {
      const target = stub.calls.find(
        (call) =>
          call.url.pathname === '/api/v1/logs' &&
          call.url.searchParams.get('trace_id') === TRACE_ID,
      );
      expect(target?.url.searchParams.get('app_id')).toBe('7');
    });
  });
});
