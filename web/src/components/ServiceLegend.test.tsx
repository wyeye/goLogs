import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { Span, TraceDetail } from '../api/types';
import { t } from '../i18n';
import { serviceColor } from '../lib/waterfall';
import { ServiceLegend } from './ServiceLegend';

const span = (overrides: Partial<Span>): Span => ({
  span_id: 's',
  parent_span_id: '',
  service: 'gateway',
  instance: 'gw-1',
  name: 'root',
  kind: 'SERVER',
  start_us: 1000,
  duration_us: 1000,
  self_us: 1000,
  offset_us: 0,
  depth: 0,
  status: 'OK',
  attrs: {},
  ...overrides,
});

const legacyTrace: TraceDetail = {
  trace_id: 'a'.repeat(32),
  start_us: 1000,
  duration_us: 10_000,
  span_count: 3,
  services: ['gateway', 'order-svc'],
  status: 'OK',
  incomplete: false,
  orphan_count: 0,
  spans: [
    span({ span_id: 'a', service: 'gateway', start_us: 1000, self_us: 2000 }),
    span({ span_id: 'b', parent_span_id: 'a', service: 'order-svc', start_us: 2000, self_us: 1000 }),
    span({
      span_id: 'c',
      parent_span_id: 'b',
      service: 'order-svc',
      start_us: 3000,
      self_us: 500,
      status: 'ERROR',
    }),
  ],
  stats: { path: 'hot', scanned_segments: 1, elapsed_ms: 1 },
};

const statTrace: TraceDetail = {
  ...legacyTrace,
  duration_us: 10_000,
  service_stats: [
    { service: 'gateway', span_count: 1, error_count: 0, busy_us: 2000 },
    { service: 'order-svc', span_count: 2, error_count: 1, busy_us: 1500 },
  ],
};

describe('ServiceLegend', () => {
  it('derives span/error/busy stats from spans when service_stats is absent', () => {
    render(<ServiceLegend trace={legacyTrace} highlightService={null} onToggleService={() => undefined} />);
    expect(screen.getByRole('region', { name: t('Service legend') })).toBeInTheDocument();
    const order = screen.getByRole('button', { name: /order-svc/ });
    expect(order).toHaveTextContent(t('{count} spans', { count: 2 }));
    expect(order).toHaveTextContent(t('{count} errors', { count: 1 }));
    expect(order).toHaveTextContent(
      t('Busy {busy} · {share}%', { busy: '1.50ms', share: 15 }),
    );
    // Same palette as the waterfall bars (shared serviceColor helper).
    const swatch = order.querySelector('.legend-swatch') as HTMLElement;
    expect(swatch).toHaveStyle({ backgroundColor: serviceColor('order-svc') });
  });

  it('prefers server service_stats (busy time and ordering)', () => {
    render(<ServiceLegend trace={statTrace} highlightService={null} onToggleService={() => undefined} />);
    const items = screen.getAllByRole('button');
    expect(items[0]).toHaveTextContent('gateway');
    expect(items[1]).toHaveTextContent('order-svc');
    expect(items[1]).toHaveTextContent(t('Busy {busy} · {share}%', { busy: '1.50ms', share: 15 }));
  });

  it('toggles highlighting with the keyboard and reflects aria-pressed', async () => {
    const user = userEvent.setup();
    const toggled = vi.fn();
    render(
      <ServiceLegend trace={statTrace} highlightService="order-svc" onToggleService={toggled} />,
    );
    const order = screen.getByRole('button', { name: /order-svc/ });
    expect(order).toHaveAttribute('aria-pressed', 'true');
    expect(order).toHaveClass('is-active');
    const gateway = screen.getByRole('button', { name: /gateway/ });
    expect(gateway).toHaveAttribute('aria-pressed', 'false');

    gateway.focus();
    await user.keyboard('{Enter}');
    expect(toggled).toHaveBeenCalledWith('gateway');

    await user.click(order);
    expect(toggled).toHaveBeenCalledWith('order-svc');
  });
});
