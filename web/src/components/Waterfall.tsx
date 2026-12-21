import { useMemo, useRef, useState } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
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
/** Fixed row height used by the virtualizer (matches CSS min-height 26px). */
export const WATERFALL_ROW_HEIGHT = 26;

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
  const virtualizer = useVirtualizer({
    count: layout.rows.length,
    getScrollElement: () => containerRef.current,
    estimateSize: () => WATERFALL_ROW_HEIGHT,
    overscan: 12,
    getItemKey: (index) => layout.rows[index]?.span.span_id ?? index,
  });

  const toggle = (spanId: string): void => {
    setCollapsed((previous) => {
      const next = new Set(previous);
      if (next.has(spanId)) next.delete(spanId);
      else next.add(spanId);
      return next;
    });
  };

  const focusRow = (index: number): void => {
    if (index < 0 || index >= layout.rows.length) return;
    const focus = (): boolean => {
      const target = containerRef.current?.querySelector<HTMLElement>(
        `[data-index="${index}"]`,
      );
      if (!target) return false;
      target.focus();
      return true;
    };
    if (focus()) return;
    // The target row may be outside the rendered virtual window: scroll it
    // into view first, then focus after React commits the new window.
    virtualizer.scrollToIndex(index, { align: 'auto' });
    if (typeof requestAnimationFrame === 'function') requestAnimationFrame(() => focus());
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
        style={{ height: Math.min(virtualizer.getTotalSize(), 520), overflowY: 'auto' }}
      >
        <div
          style={{
            height: virtualizer.getTotalSize(),
            position: 'relative',
            width: '100%',
            flexShrink: 0,
          }}
        >
          {virtualizer.getVirtualItems().map((virtualRow) => {
            const index = virtualRow.index;
            const row = layout.rows[index];
            if (!row) return null;
            const selected = row.span.span_id === selectedSpanId;
            const dimmed = Boolean(highlightService && row.span.service !== highlightService);
            const unreported = unreportedSpanIds?.has(row.span.span_id) ?? false;
            return (
            <div
              key={virtualRow.key}
              id={`span-row-${row.span.span_id}`}
              data-index={index}
              className={`waterfall-row ${selected ? 'selected' : ''} ${
                row.isError ? 'has-error' : ''
              } ${dimmed ? 'is-dimmed' : ''} ${unreported ? 'is-unreported' : ''}`}
              role="treeitem"
              tabIndex={0}
              aria-selected={selected}
              aria-level={row.depth + 1}
              aria-expanded={row.hasChildren ? !row.collapsed : undefined}
              data-testid="waterfall-row"
              style={{
                position: 'absolute',
                top: 0,
                left: 0,
                right: 0,
                height: WATERFALL_ROW_HEIGHT,
                transform: `translateY(${virtualRow.start}px)`,
              }}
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
