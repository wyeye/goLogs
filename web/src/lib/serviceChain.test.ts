import { describe, expect, it } from 'vitest';
import type { Span, TraceDetail, TraceEdge } from '../api/types';
import { layoutServiceChain, rootServiceOf, traceServices } from './serviceChain';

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
  span_count: 1,
  services: ['gateway'],
  status: 'OK',
  incomplete: false,
  orphan_count: 0,
  spans: [span({})],
  stats: { path: 'hot', scanned_segments: 1, elapsed_ms: 1 },
  ...overrides,
});

describe('layoutServiceChain', () => {
  it('lays services out left-to-right by BFS depth from the root service', () => {
    const layout = layoutServiceChain(
      trace({
        services: ['gateway', 'order-svc', 'inventory-svc'],
        span_count: 3,
        spans: [
          span({ span_id: 'a', service: 'gateway' }),
          span({ span_id: 'b', service: 'order-svc', parent_span_id: 'a' }),
          span({ span_id: 'c', service: 'inventory-svc', parent_span_id: 'b' }),
        ],
        edges: [edge('gateway', 'order-svc'), edge('order-svc', 'inventory-svc')],
      }),
    );
    expect(layout).not.toBeNull();
    const depth = new Map(layout!.nodes.map((node) => [node.service, node.depth]));
    expect(depth.get('gateway')).toBe(0);
    expect(depth.get('order-svc')).toBe(1);
    expect(depth.get('inventory-svc')).toBe(2);
    const x = new Map(layout!.nodes.map((node) => [node.service, node.x]));
    expect(x.get('gateway')).toBeLessThan(x.get('order-svc') as number);
    expect(x.get('order-svc')).toBeLessThan(x.get('inventory-svc') as number);
    expect(layout!.edges.every((item) => !item.backward)).toBe(true);
    expect(layout!.width).toBeGreaterThan(layout!.nodes[2]!.x);
  });

  it('keeps cycles finite and marks the back edge as dashed', () => {
    const layout = layoutServiceChain(
      trace({
        services: ['gateway', 'order-svc', 'inventory-svc'],
        edges: [
          edge('gateway', 'order-svc'),
          edge('order-svc', 'inventory-svc'),
          edge('inventory-svc', 'gateway', { calls: 4, total_us: 5000 }),
        ],
      }),
    );
    expect(layout).not.toBeNull();
    expect(layout!.nodes).toHaveLength(3);
    const back = layout!.edges.find((item) => item.edge.from === 'inventory-svc');
    expect(back?.backward).toBe(true);
    // BFS depths must not be re-assigned by the cycle.
    const gateway = layout!.nodes.find((node) => node.service === 'gateway');
    expect(gateway?.depth).toBe(0);
  });

  it('places disconnected services in an extra column instead of dropping them', () => {
    const layout = layoutServiceChain(
      trace({
        services: ['gateway', 'order-svc', 'orphan-svc'],
        spans: [
          span({ span_id: 'a', service: 'gateway' }),
          span({ span_id: 'orphan', service: 'orphan-svc', parent_span_id: 'gone' }),
        ],
        edges: [edge('gateway', 'order-svc')],
      }),
    );
    expect(layout!.nodes.map((node) => node.service).sort()).toEqual([
      'gateway',
      'order-svc',
      'orphan-svc',
    ]);
    const orphan = layout!.nodes.find((node) => node.service === 'orphan-svc');
    expect(orphan?.depth).toBe(2);
  });

  it('handles more than eight services by growing the SVG (container scrolls)', () => {
    const services = ['svc-0', 'svc-1', 'svc-2', 'svc-3', 'svc-4', 'svc-5', 'svc-6', 'svc-7', 'svc-8'];
    const edges = services.slice(0, -1).map((from, index) => edge(from, services[index + 1]!));
    const layout = layoutServiceChain(
      trace({ services, edges, spans: [span({ span_id: 'root', service: 'svc-0' })] }),
    );
    expect(layout).not.toBeNull();
    expect(layout!.nodes).toHaveLength(9);
    expect(layout!.maxDepth).toBe(8);
    expect(layout!.width).toBeGreaterThan(9 * 100);
  });

  it('returns null when the panel should be hidden (single service or no edges)', () => {
    expect(layoutServiceChain(trace())).toBeNull();
    expect(
      layoutServiceChain(trace({ services: ['gateway', 'order-svc'], edges: [] })),
    ).toBeNull();
  });

  it('derives services/root from spans when the fields are absent', () => {
    const legacy = trace({
      services: undefined as unknown as string[],
      spans: [
        span({ span_id: 'root', service: 'gateway' }),
        span({ span_id: 'child', service: 'order-svc', parent_span_id: 'root' }),
      ],
    });
    expect(traceServices(legacy)).toEqual(['gateway', 'order-svc']);
    expect(rootServiceOf(legacy)).toBe('gateway');
  });
});
