import { useMemo, useRef, useState } from 'react';
import type { Span, TraceDetail } from '../api/types';
import { t } from '../i18n';
import { formatDurationUs } from '../lib/time';
import { layoutWaterfall } from '../lib/waterfall';

export interface WaterfallProps {
  trace: TraceDetail;
  selectedSpanId: string | null;
  onSelect: (span: Span) => void;
  widthPx?: number;
  /** When set, spans of all other services are dimmed. */
  highlightService?: string | null;
  /** Remote-call CLIENT spans without a downstream span (dashed marker). */
  unreportedSpanIds?: ReadonlySet<string>;
}

const INDENT_PX = 16;

/**
 * Custom DOM/SVG-free waterfall chart: indented tree + bars positioned by
 * offset/duration, colour by service, red for ERROR spans, self time in the
 * bar tooltip. Keyboard navigable (↑↓ move, ←→ collapse/expand, Enter select).
 */
export function Waterfall({
  trace,
  selectedSpanId,
  onSelect,
  widthPx = 960,
  highlightService = null,
  unreportedSpanIds,
}: WaterfallProps): JSX.Element {
  const [collapsed, setCollapsed] = useState<Set<string>>(() => new Set());
  const containerRef = useRef<HTMLDivElement | null>(null);
  const layout = useMemo(
    () => layoutWaterfall(trace.spans, { widthPx, minSpanPx: 3, collapsed }),
    [trace.spans, widthPx, collapsed],
  );

  const toggle = (spanId: string): void => {
    setCollapsed((previous) => {
      const next = new Set(previous);
      if (next.has(spanId)) next.delete(spanId);
      else next.add(spanId);
      return next;
    });
  };

  const focusRow = (index: number): void => {
    const rows = containerRef.current?.querySelectorAll<HTMLElement>('[data-testid="waterfall-row"]');
    rows?.[index]?.focus();
  };

  const onRowKeyDown = (
    event: React.KeyboardEvent<HTMLDivElement>,
    index: number,
    span: Span,
    hasChildren: boolean,
    isCollapsed: boolean,
  ): void => {
    switch (event.key) {
      case 'Enter':
      case ' ':
        event.preventDefault();
        onSelect(span);
        break;
      case 'ArrowDown':
        event.preventDefault();
        focusRow(index + 1);
        break;
      case 'ArrowUp':
        event.preventDefault();
        focusRow(index - 1);
        break;
      case 'ArrowRight':
        if (hasChildren && isCollapsed) {
          event.preventDefault();
          toggle(span.span_id);
        }
        break;
      case 'ArrowLeft':
        if (hasChildren && !isCollapsed) {
          event.preventDefault();
          toggle(span.span_id);
        }
        break;
      default:
        break;
    }
  };

  return (
    <section className="waterfall" aria-label={t('Waterfall')}>
      <div className="waterfall-axis" aria-hidden="true">
        <div className="waterfall-axis-labels" />
        <div className="waterfall-axis-track">
          {layout.ticks.map((tick) => (
            <span
              key={tick.offsetUs}
              className="axis-tick"
              style={{ left: `${(tick.leftPx / layout.widthPx) * 100}%` }}
            >
              {tick.label}
            </span>
          ))}
        </div>
      </div>
      <div
        className="waterfall-rows"
        ref={containerRef}
        role="tree"
        aria-label={t('Spans')}
        aria-activedescendant={selectedSpanId ? `span-row-${selectedSpanId}` : undefined}
      >
        {layout.rows.map((row, index) => {
          const selected = row.span.span_id === selectedSpanId;
          const dimmed = Boolean(highlightService && row.span.service !== highlightService);
          const unreported = unreportedSpanIds?.has(row.span.span_id) ?? false;
          return (
            <div
              key={row.span.span_id}
              id={`span-row-${row.span.span_id}`}
              className={`waterfall-row ${selected ? 'selected' : ''} ${
                row.isError ? 'has-error' : ''
              } ${dimmed ? 'is-dimmed' : ''} ${unreported ? 'is-unreported' : ''}`}
              role="treeitem"
              tabIndex={0}
              aria-selected={selected}
              aria-level={row.depth + 1}
              aria-expanded={row.hasChildren ? !row.collapsed : undefined}
              data-testid="waterfall-row"
              onClick={() => onSelect(row.span)}
              onKeyDown={(event) =>
                onRowKeyDown(event, index, row.span, row.hasChildren, row.collapsed)
              }
            >
              <div className="waterfall-label" style={{ paddingLeft: row.depth * INDENT_PX }}>
                {row.hasChildren ? (
                  <button
                    type="button"
                    className="tree-toggle"
                    aria-label={row.collapsed ? t('Expand') : t('Collapse')}
                    onClick={(event) => {
                      event.stopPropagation();
                      toggle(row.span.span_id);
                    }}
                  >
                    {row.collapsed ? '▸' : '▾'}
                  </button>
                ) : (
                  <span className="tree-spacer" aria-hidden="true" />
                )}
                <span className={`span-name mono ${row.isError ? 'error-text' : ''}`}>
                  {row.span.name}
                </span>
                <span className="span-service muted small">{row.span.service}</span>
                {unreported ? (
                  <span
                    className="unreported-marker"
                    title={t('No downstream span for this remote call (not instrumented, sampled or not reported yet)')}
                    aria-label={t('Unreported remote call')}
                  >
                    ◌
                  </span>
                ) : null}
                {row.orphan ? <span className="badge badge-orphan">{t('Orphan')}</span> : null}
              </div>
              <div className="waterfall-track">
                <span
                  className={`waterfall-bar ${row.isError ? 'is-error' : ''} ${
                    unreported ? 'is-unreported' : ''
                  }`}
                  role="img"
                  aria-label={`${row.span.name}, ${formatDurationUs(row.span.duration_us)}`}
                  title={`${row.span.name} · ${formatDurationUs(row.span.duration_us)} · ${t('Self time')} ${formatDurationUs(
                    row.span.self_us,
                  )}${unreported ? ` · ${t('No downstream span')}` : ''}`}
                  style={{
                    left: `${row.offsetRatio * 100}%`,
                    width: `${row.widthRatio * 100}%`,
                    backgroundColor: row.isError ? undefined : row.color,
                  }}
                />
              </div>
            </div>
          );
        })}
      </div>
      {layout.hiddenCount > 0 ? (
        <p className="muted small waterfall-hidden">
          {t('{count} spans hidden by collapsed rows', { count: layout.hiddenCount })}
        </p>
      ) : (
        <p className="muted small waterfall-hidden">{t('Keyboard help')}</p>
      )}
    </section>
  );
}
