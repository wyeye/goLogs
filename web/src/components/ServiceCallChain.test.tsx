import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { Span, TraceDetail, TraceEdge } from '../api/types';
import { t } from '../i18n';
import { ServiceCallChain } from './ServiceCallChain';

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

const edge = (from: string, to: string, overrides: Partial<TraceEdge> = {}): TraceEdge => ({
  from,
  to,
  calls: 1,
  errors: 0,
  total_us: 1000,
  ...overrides,
});

const trace = (overrides: Partial<TraceDetail> = {}): TraceDetail => ({
  trace_id: 'a'.repeat(32),
  start_us: 1000,
  duration_us: 1000,
  span_count: 2,
  services: ['gateway', 'order-svc'],
  status: 'OK',
  incomplete: false,
  orphan_count: 0,
  spans: [
    span({ span_id: 'root', service: 'gateway' }),
    span({ span_id: 'child', service: 'order-svc', parent_span_id: 'root' }),
  ],
  edges: [edge('gateway', 'order-svc')],
  stats: { path: 'hot', scanned_segments: 1, elapsed_ms: 1 },
  ...overrides,
});

describe('ServiceCallChain', () => {
  it('renders focusable arrows with call count / total time and red error edges', () => {
    render(
      <ServiceCallChain
        trace={trace({
          services: ['gateway', 'order-svc', 'inventory-svc'],
          edges: [
            edge('gateway', 'order-svc', { calls: 2, total_us: 210_000 }),
            edge('order-svc', 'inventory-svc', { calls: 1, errors: 1, total_us: 85_000 }),
          ],
        })}
      />,
    );
    expect(screen.getByRole('region', { name: t('Service call chain') })).toBeInTheDocument();
    const okEdge = screen.getByRole('img', {
      name: t('{from} → {to}: {calls} calls · {duration}', {
        from: 'gateway',
        to: 'order-svc',
        calls: 2,
        duration: '210ms',
      }),
    });
    expect(okEdge).toHaveAttribute('tabindex', '0');
    expect(okEdge).toHaveTextContent(t('{calls} calls · {duration}', { calls: 2, duration: '210ms' }));
    const errorEdge = screen.getByRole('img', {
      name: t('{from} → {to}: {calls} calls · {duration}', {
        from: 'order-svc',
        to: 'inventory-svc',
        calls: 1,
        duration: '85.0ms',
      }),
    });
    expect(errorEdge).toHaveClass('has-error');
    expect(errorEdge.querySelector('.chain-edge-line')).toHaveAttribute(
      'marker-end',
      'url(#chain-arrow-error)',
    );
  });

  it('is hidden when there is only one service or no edges', () => {
    const { container, rerender } = render(
      <ServiceCallChain trace={trace({ services: ['gateway'], edges: [] })} />,
    );
    expect(container).toBeEmptyDOMElement();
    rerender(<ServiceCallChain trace={trace({ services: ['gateway', 'order-svc'], edges: [] })} />);
    expect(container).toBeEmptyDOMElement();
  });

  it('lays out more than eight services without dropping nodes', () => {
    const services = ['svc-0', 'svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5', 'svc-6', 'svc-7', 'svc-8'];
    const edges = services.slice(0, -1).map((from, index) => edge(from, services[index + 1]!));
    render(<ServiceCallChain trace={trace({ services, edges })} />);
    expect(document.querySelectorAll('.chain-node')).toHaveLength(9);
    expect(document.querySelectorAll('.chain-edge')).toHaveLength(8);
  });

  it('draws cycle/back edges dashed', () => {
    render(
      <ServiceCallChain
        trace={trace({
          services: ['gateway', 'order-svc'],
          edges: [edge('gateway', 'order-svc'), edge('order-svc', 'gateway')],
        })}
      />,
    );
    const back = screen.getByRole('img', {
      name: t('{from} → {to}: {calls} calls · {duration}', {
        from: 'order-svc',
        to: 'gateway',
        calls: 1,
        duration: '1.00ms',
      }),
    });
    expect(back.querySelector('.chain-edge-line')).toHaveAttribute('stroke-dasharray', '5 4');
  });
});
