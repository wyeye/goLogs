// Pure layout math for the "service call chain" panel (trace detail page).
//
// Services are nodes, cross-service parent -> child aggregates (`edges`) are
// directed arrows. Nodes are placed left-to-right by BFS depth from the root
// service; cycles and disconnected services are still laid out (never dropped)
// so the SVG stays finite for malformed traces.

import type { TraceDetail, TraceEdge } from '../api/types';

export interface ChainLayoutOptions {
  nodeWidth?: number;
  nodeHeight?: number;
  columnGap?: number;
  rowGap?: number;
  padding?: number;
}

export interface ChainNode {
  service: string;
  depth: number;
  /** Column index within its depth (0-based). */
  row: number;
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface ChainEdgeLayout {
  edge: TraceEdge;
  path: string;
  labelX: number;
  labelY: number;
  /** Back edge (target depth <= source depth): drawn dashed. */
  backward: boolean;
}

export interface ServiceChainLayout {
  rootService: string;
  nodes: ChainNode[];
  edges: ChainEdgeLayout[];
  width: number;
  height: number;
  maxDepth: number;
}

/** Distinct services of a trace (server field first, else derived from spans). */
export function traceServices(trace: TraceDetail): string[] {
  if (trace.services && trace.services.length > 0) return [...trace.services];
  return [...new Set(trace.spans.map((span) => span.service))].sort();
}

/** Root service = service of the first root span (fallback: first service). */
export function rootServiceOf(trace: TraceDetail): string {
  const root = trace.spans.find((span) => !span.parent_span_id);
  if (root) return root.service;
  return traceServices(trace)[0] ?? '';
}

const round = (value: number): number => Math.round(value * 100) / 100;

/**
 * Lay out the service graph. Returns null when the panel should be hidden
 * (fewer than two services or no cross-service edges).
 */
export function layoutServiceChain(
  trace: TraceDetail,
  options: ChainLayoutOptions = {},
): ServiceChainLayout | null {
  const nodeWidth = options.nodeWidth ?? 136;
  const nodeHeight = options.nodeHeight ?? 38;
  const columnGap = options.columnGap ?? 120;
  const rowGap = options.rowGap ?? 16;
  const padding = options.padding ?? 12;

  const rootService = rootServiceOf(trace);
  const serviceSet = new Set(traceServices(trace));
  const edges = (trace.edges ?? []).filter(
    (edge) => edge.from && edge.to && edge.from !== edge.to,
  );
  for (const edge of edges) {
    serviceSet.add(edge.from);
    serviceSet.add(edge.to);
  }
  const services = [...serviceSet].sort();
  if (services.length <= 1 || edges.length === 0) return null;

  // Stable ordering within a column: service_stats order (first span start)
  // when available, otherwise service name.
  const order = new Map<string, number>();
  const stats = trace.service_stats ?? [];
  stats.forEach((stat, index) => order.set(stat.service, index));
  const serviceOrder = (service: string): number =>
    order.get(service) ?? Number.MAX_SAFE_INTEGER;
  const compare = (a: string, b: string): number =>
    serviceOrder(a) - serviceOrder(b) || a.localeCompare(b);

  // BFS depth from the root; an edge pointing at an already visited node is a
  // cycle/back edge and does not change any depth.
  const depth = new Map<string, number>();
  if (rootService) depth.set(rootService, 0);
  const adjacency = new Map<string, string[]>();
  for (const edge of edges) {
    const list = adjacency.get(edge.from);
    if (list) list.push(edge.to);
    else adjacency.set(edge.from, [edge.to]);
  }
  const queue: string[] = rootService ? [rootService] : [];
  while (queue.length > 0) {
    const current = queue.shift() as string;
    const currentDepth = depth.get(current) ?? 0;
    for (const next of adjacency.get(current) ?? []) {
      if (depth.has(next)) continue;
      depth.set(next, currentDepth + 1);
      queue.push(next);
    }
  }
  let maxDepth = 0;
  for (const value of depth.values()) maxDepth = Math.max(maxDepth, value);
  // Disconnected services (e.g. orphan roots) go into one extra column.
  const disconnected = services.filter((service) => !depth.has(service));
  for (const service of disconnected) depth.set(service, maxDepth + 1);
  if (disconnected.length > 0) maxDepth += 1;

  const byDepth = new Map<number, string[]>();
  for (const service of services) {
    const level = depth.get(service) ?? 0;
    const list = byDepth.get(level);
    if (list) list.push(service);
    else byDepth.set(level, [service]);
  }
  for (const list of byDepth.values()) list.sort(compare);

  const nodes: ChainNode[] = [];
  let maxRows = 0;
  for (const [level, list] of [...byDepth.entries()].sort((a, b) => a[0] - b[0])) {
    maxRows = Math.max(maxRows, list.length);
    list.forEach((service, row) => {
      nodes.push({
        service,
        depth: level,
        row,
        x: padding + level * (nodeWidth + columnGap),
        y: padding + row * (nodeHeight + rowGap),
        width: nodeWidth,
        height: nodeHeight,
      });
    });
  }
  // Center each column vertically within the tallest column.
  const contentHeight = maxRows * nodeHeight + (maxRows - 1) * rowGap;
  for (const node of nodes) {
    const columnRows = byDepth.get(node.depth)?.length ?? 1;
    const columnHeight = columnRows * nodeHeight + (columnRows - 1) * rowGap;
    node.y = padding + (contentHeight - columnHeight) / 2 + node.row * (nodeHeight + rowGap);
  }

  const byService = new Map(nodes.map((node) => [node.service, node]));
  const edgeLayouts: ChainEdgeLayout[] = [];
  for (const edge of edges) {
    const from = byService.get(edge.from);
    const to = byService.get(edge.to);
    if (!from || !to) continue;
    const fromX = from.x + from.width;
    const fromY = from.y + from.height / 2;
    const toX = to.x;
    const toY = to.y + to.height / 2;
    const backward = to.x <= from.x;
    let path: string;
    let labelX: number;
    let labelY: number;
    if (backward) {
      const bulge = Math.max(48, Math.abs(fromX - toX) / 2);
      path = `M ${round(fromX)} ${round(fromY)} C ${round(fromX + bulge)} ${round(
        fromY + 46,
      )}, ${round(toX - bulge)} ${round(toY + 46)}, ${round(toX)} ${round(toY)}`;
      labelX = (fromX + toX) / 2;
      labelY = (fromY + toY) / 2 + 40;
    } else {
      const midX = fromX + (toX - fromX) / 2;
      path = `M ${round(fromX)} ${round(fromY)} C ${round(midX)} ${round(fromY)}, ${round(
        midX,
      )} ${round(toY)}, ${round(toX)} ${round(toY)}`;
      labelX = midX;
      labelY = (fromY + toY) / 2 - 6;
    }
    edgeLayouts.push({ edge, path, labelX: round(labelX), labelY: round(labelY), backward });
  }

  const width = padding * 2 + (maxDepth + 1) * nodeWidth + maxDepth * columnGap;
  const height = padding * 2 + Math.max(contentHeight, nodeHeight);
  return { rootService, nodes, edges: edgeLayouts, width, height, maxDepth };
}
