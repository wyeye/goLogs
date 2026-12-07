import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useSearchParams } from 'react-router-dom';
import { ROUTER_FUTURE } from '../app/routes';
import { describe, expect, it } from 'vitest';
import { t } from '../i18n';
import { formatLocalWindowTime, readRangeFromSearch, timezoneLabel } from '../lib/time';
import { TimeRangePicker } from './TimeRangePicker';

function Harness({ maxWindowMs }: { maxWindowMs?: number }): JSX.Element {
  const [params, setParams] = useSearchParams();
  const { fromMs, toMs } = readRangeFromSearch(params);
  return (
    <>
      <TimeRangePicker
        fromMs={fromMs ?? 1000}
        toMs={toMs ?? 2000}
        maxWindowMs={maxWindowMs}
        onApply={(range) => {
          const next = new URLSearchParams(params);
          next.set('from', String(Math.round(range.fromMs)));
          next.set('to', String(Math.round(range.toMs)));
          setParams(next);
        }}
      />
      <div data-testid="search">{params.toString()}</div>
    </>
  );
}

function renderHarness(initial = '/logs?from=1000&to=2000', maxWindowMs?: number): void {
  render(
    <MemoryRouter initialEntries={[initial]} future={ROUTER_FUTURE}>
      <Harness maxWindowMs={maxWindowMs} />
    </MemoryRouter>,
  );
}

function currentParams(): URLSearchParams {
  return new URLSearchParams(screen.getByTestId('search').textContent ?? '');
}

describe('TimeRangePicker', () => {
  it('converts a relative quick range to an absolute window and syncs the URL', async () => {
    const user = userEvent.setup();
    renderHarness();
    await user.click(screen.getByRole('button', { name: t('Last 1 hour') }));
    const params = currentParams();
    const from = Number(params.get('from'));
    const to = Number(params.get('to'));
    expect(to - from).toBe(3_600_000);
    expect(Math.abs(to - Date.now())).toBeLessThan(10_000);
  });

  it('shows the current window and max-window hint', () => {
    renderHarness('/logs?from=1000&to=2000', 86_400_000);
    expect(screen.getByTestId('range-summary')).toHaveTextContent(t('Max window: {duration}', { duration: '24h0m' }));
  });

  it('formats the window with the unified 24-hour helper and one timezone label', () => {
    const fromMs = Date.UTC(2025, 0, 2, 3, 4, 5);
    const toMs = fromMs + 3_600_000;
    renderHarness(`/logs?from=${fromMs}&to=${toMs}`);
    const summary = screen.getByTestId('range-summary');
    expect(summary).toHaveTextContent(formatLocalWindowTime(fromMs * 1000));
    expect(summary).toHaveTextContent(formatLocalWindowTime(toMs * 1000));
    expect(summary).toHaveTextContent(`(${timezoneLabel(fromMs)})`);
    expect(summary.textContent).not.toMatch(/AM|PM/);
  });

  it('validates custom ranges before applying them', async () => {
    const user = userEvent.setup();
    renderHarness('/logs?from=1000&to=2000');
    await user.click(screen.getByRole('button', { name: t('Custom range') }));

    const fromInput = screen.getByLabelText(t('From'));
    const toInput = screen.getByLabelText(t('To'));
    fireEvent.change(fromInput, { target: { value: '2025-01-01T10:00' } });
    fireEvent.change(toInput, { target: { value: '2025-01-01T10:00' } });
    await user.click(screen.getByRole('button', { name: t('Apply') }));

    expect(screen.getByRole('alert')).toHaveTextContent(t('From must be before to'));
    expect(currentParams().get('from')).toBe('1000');
  });

  it('applies a valid custom range to the URL', async () => {
    const user = userEvent.setup();
    renderHarness('/logs?from=1000&to=2000');
    await user.click(screen.getByRole('button', { name: t('Custom range') }));
    fireEvent.change(screen.getByLabelText(t('From')), { target: { value: '2025-01-01T10:00' } });
    fireEvent.change(screen.getByLabelText(t('To')), { target: { value: '2025-01-01T11:00' } });
    await user.click(screen.getByRole('button', { name: t('Apply') }));

    const params = currentParams();
    const from = Number(params.get('from'));
    const to = Number(params.get('to'));
    expect(to - from).toBe(3_600_000);
    expect(new Date(from).getHours()).toBe(10);
  });

  it('rejects custom ranges larger than the max window', async () => {
    const user = userEvent.setup();
    renderHarness('/logs?from=1000&to=2000', 3_600_000);
    await user.click(screen.getByRole('button', { name: t('Custom range') }));
    fireEvent.change(screen.getByLabelText(t('From')), { target: { value: '2025-01-01T08:00' } });
    fireEvent.change(screen.getByLabelText(t('To')), { target: { value: '2025-01-01T11:00' } });
    await user.click(screen.getByRole('button', { name: t('Apply') }));
    expect(screen.getByRole('alert')).toHaveTextContent(t('Window is too large'));
  });
});
