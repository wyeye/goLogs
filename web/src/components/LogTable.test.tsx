import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import type { LogRecord } from '../api/types';
import { t } from '../i18n';
import { LogTable } from './LogTable';

const makeLog = (overrides: Partial<LogRecord>): LogRecord => ({
  id: '7280000000000001',
  ts_us: 1_735_689_600_123_000,
  level: 'ERROR',
  service: 'order-svc',
  instance: 'order-svc-7d9f-xk2lp',
  trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
  span_id: '00f067aa0ba902b7',
  logger: 'com.acme.order.OrderService',
  thread: 'http-nio-8080-exec-3',
  caller: 'OrderService.java:142',
  msg: 'create order failed',
  fields: { order_id: 10086, user: 'u-1' },
  error: {
    type: 'java.sql.SQLTimeoutException',
    message: 'query timed out',
    stack: 'java.sql.SQLTimeoutException: line-one\n\tat OrderService.java:142',
  },
  flags: {},
  ...overrides,
});

describe('LogTable', () => {
  it('expands a row to show fields, error and stack trace', async () => {
    const user = userEvent.setup();
    render(<LogTable items={[makeLog({})]} />);
    const row = screen.getByTestId('log-row');
    expect(row).toHaveAttribute('aria-expanded', 'false');

    await user.click(row);
    expect(row).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByText('order_id')).toBeInTheDocument();
    expect(screen.getByText('10086')).toBeInTheDocument();
    expect(screen.getByText(/line-one/)).toBeInTheDocument();
    expect(screen.getByText('OrderService.java:142')).toBeInTheDocument();
    expect(screen.getByText('java.sql.SQLTimeoutException')).toBeInTheDocument();

    // Expanded rows show local and UTC timestamps consistently.
    expect(screen.getByText(t('Time (local)'))).toBeInTheDocument();
    expect(screen.getByText(t('Time (UTC)'))).toBeInTheDocument();
    expect(screen.getByText(/2025-01-01 00:00:00\.123 UTC/)).toBeInTheDocument();

    // Collapsing hides the detail again.
    await user.click(row);
    expect(screen.queryByText('order_id')).not.toBeInTheDocument();
  });

  it('renders a clickable trace id that does not toggle the row', async () => {
    const user = userEvent.setup();
    let opened: string | null = null;
    render(
      <LogTable
        items={[makeLog({})]}
        onTraceClick={(log) => {
          opened = log.trace_id;
        }}
      />,
    );
    await user.click(screen.getByRole('button', { name: /4bf92f3577b34da6a3ce929d0e0e4736/ }));
    expect(opened).toBe('4bf92f3577b34da6a3ce929d0e0e4736');
    expect(screen.getByTestId('log-row')).toHaveAttribute('aria-expanded', 'false');
  });

  it('virtualizes large result sets (smoke test)', () => {
    const items = Array.from({ length: 120 }, (_, index) =>
      makeLog({ id: String(1000 + index), msg: `message ${index}` }),
    );
    render(<LogTable items={items} virtualViewport={{ width: 1000, height: 600 }} />);
    const rows = screen.getAllByTestId('log-row');
    expect(rows.length).toBeGreaterThan(0);
    expect(rows.length).toBeLessThan(items.length);
    expect(screen.getByTestId('log-table-scroll')).toBeInTheDocument();
  });

  it('shows an empty state when there are no rows', () => {
    render(<LogTable items={[]} />);
    expect(screen.getByText('该时间窗内没有日志')).toBeInTheDocument();
  });

  it('highlights keyword matches in the row and in the expanded message', async () => {
    const user = userEvent.setup();
    const log = makeLog({
      msg: 'create order failed: query timeout after 3s',
      error: { type: 'timeout', message: 'timeout after 3s', stack: '' },
    });
    render(<LogTable items={[log]} highlightQuery="timeout" />);

    const rowMarks = screen
      .getByTestId('log-row')
      .querySelectorAll('mark.hl');
    expect([...rowMarks].map((mark) => mark.textContent)).toEqual(['timeout']);

    await user.click(screen.getByTestId('log-row'));
    const detail = document.querySelector('.log-detail');
    const detailMarks = [...(detail?.querySelectorAll('mark.hl') ?? [])].map(
      (mark) => mark.textContent,
    );
    expect(detailMarks.length).toBeGreaterThanOrEqual(2);
    expect(new Set(detailMarks)).toEqual(new Set(['timeout']));
  });

  it('does not highlight a token prefix inside a longer word', () => {
    render(<LogTable items={[makeLog({ msg: 'timeouts are fine' })]} highlightQuery="timeout" />);
    expect(screen.getByTestId('log-row').querySelectorAll('mark.hl')).toHaveLength(0);
  });
});
