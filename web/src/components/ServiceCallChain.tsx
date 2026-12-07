import { useMemo } from 'react';
import type { TraceDetail } from '../api/types';
import { t } from '../i18n';
import { layoutServiceChain } from '../lib/serviceChain';
import { formatDurationUs } from '../lib/time';
import { serviceColor } from '../lib/waterfall';

export interface ServiceCallChainProps {
  trace: TraceDetail;
}

const MAX_NODE_LABEL = 18;

function truncateService(service: string): string {
  return service.length > MAX_NODE_LABEL ? `${service.slice(0, MAX_NODE_LABEL - 1)}…` : service;
}

/**
 * Compact SVG node-link diagram of cross-service calls (`edges`). Services are
 * laid out left-to-right by BFS depth from the root; arrows are labelled with
 * call count and total time, error edges are red. Edges are keyboard-focusable
 * with an aria-label. The panel is hidden for a single-service trace / no edges.
 */
export function ServiceCallChain({ trace }: ServiceCallChainProps): JSX.Element | null {
  const layout = useMemo(() => layoutServiceChain(trace), [trace]);
  if (!layout) return null;

  return (
    <section className="service-chain" aria-label={t('Service call chain')}>
      <div className="service-chain-head">
        <h3>{t('Service call chain')}</h3>
        <span className="muted small">{t('Arrow label: calls · total time; red = errors')}</span>
      </div>
      <div className="service-chain-scroll" tabIndex={0}>
        <svg
          className="service-chain-svg"
          width={layout.width}
          height={layout.height}
          viewBox={`0 0 ${layout.width} ${layout.height}`}
          role="img"
          aria-label={t('Service call chain')}
        >
          <defs>
            <marker
              id="chain-arrow"
              markerWidth="8"
              markerHeight="8"
              refX="7"
              refY="4"
              orient="auto"
            >
              <path d="M0,0 L8,4 L0,8 z" className="chain-arrow-head" />
            </marker>
            <marker
              id="chain-arrow-error"
              markerWidth="8"
              markerHeight="8"
              refX="7"
              refY="4"
              orient="auto"
            >
              <path d="M0,0 L8,4 L0,8 z" className="chain-arrow-head is-error" />
            </marker>
          </defs>

          {layout.edges.map(({ edge, path, labelX, labelY, backward }) => {
            const hasError = edge.errors > 0;
            const label = t('{calls} calls · {duration}', {
              calls: edge.calls,
              duration: formatDurationUs(edge.total_us),
            });
            const aria = t('{from} → {to}: {calls} calls · {duration}', {
              from: edge.from,
              to: edge.to,
              calls: edge.calls,
              duration: formatDurationUs(edge.total_us),
            });
            return (
              <g
                key={`${edge.from}->${edge.to}`}
                className={`chain-edge ${hasError ? 'has-error' : ''}`}
                tabIndex={0}
                role="img"
                aria-label={aria}
              >
                <path
                  d={path}
                  className="chain-edge-line"
                  markerEnd={`url(#${hasError ? 'chain-arrow-error' : 'chain-arrow'})`}
                  strokeDasharray={backward ? '5 4' : undefined}
                />
                <rect
                  className="chain-edge-label-bg"
                  x={labelX - (label.length * 3.3 + 8)}
                  y={labelY - 10}
                  width={label.length * 6.6 + 16}
                  height={16}
                  rx={4}
                />
                <text className="chain-edge-label" x={labelX} y={labelY + 2} textAnchor="middle">
                  {label}
                </text>
              </g>
            );
          })}

          {layout.nodes.map((node) => {
            const stat = trace.service_stats?.find((item) => item.service === node.service);
            const errors = stat?.error_count ?? 0;
            return (
              <g
                key={node.service}
                className="chain-node"
                aria-label={node.service}
                role="img"
              >
                <rect
                  className="chain-node-box"
                  x={node.x}
                  y={node.y}
                  width={node.width}
                  height={node.height}
                  rx={7}
                  stroke={serviceColor(node.service)}
                />
                <text
                  className="chain-node-label mono"
                  x={node.x + 10}
                  y={node.y + node.height / 2 + 4}
                >
                  {truncateService(node.service)}
                </text>
                {errors > 0 ? (
                  <text
                    className="chain-node-errors"
                    x={node.x + node.width - 8}
                    y={node.y + node.height / 2 + 4}
                    textAnchor="end"
                  >
                    ⚠ {errors}
                  </text>
                ) : null}
              </g>
            );
          })}
        </svg>
      </div>
    </section>
  );
}
