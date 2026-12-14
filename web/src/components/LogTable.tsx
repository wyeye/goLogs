import { useEffect, useRef, useState, type Ref } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import type { LogRecord } from '../api/types';
import { t } from '../i18n';
import { formatLocalTime, formatLocalTimeShort, formatUtcTime } from '../lib/time';
import { CopyButton } from './CopyButton';
import { HighlightedText } from './HighlightedText';
import { LevelChip } from './LevelChip';
import { EmptyState } from './States';

export const LOG_ROW_HEIGHT = 46;
export const EXPANDED_ROW_HEIGHT = 420;
export const VIRTUALIZE_THRESHOLD = 60;

export interface LogTableProps {
  items: LogRecord[];
  onTraceClick?: (log: LogRecord) => void;
  onContextClick?: (log: LogRecord) => void;
  /** Row to highlight and auto-expand (e.g. from a context/log link). */
  focusId?: string | null;
  emptyHint?: string;
  /** Fixed viewport for virtualization; mainly for tests. */
  virtualViewport?: { width: number; height: number };
  /** Element at the end of the list, observed for infinite paging. */
  endRef?: Ref<HTMLDivElement>;
  /** Raw keyword expression (`q`), used to highlight matches (docs/api.md §3.2). */
  highlightQuery?: string | null;
}

function fieldValue(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

export function LogDetail({
  log,
  onTraceClick,
  onContextClick,
  highlightQuery,
}: {
  log: LogRecord;
  onTraceClick?: (log: LogRecord) => void;
  onContextClick?: (log: LogRecord) => void;
  highlightQuery?: string | null;
}): JSX.Element {
  const fields = Object.entries(log.fields ?? {});
  return (
    <div className="log-detail">
      <div className="log-detail-main">
        <section>
          <h4>{t('Message')}</h4>
          <pre className="log-message-full">
            <HighlightedText text={log.msg} query={highlightQuery} />
          </pre>
        </section>
        {log.error && (log.error.type || log.error.message || log.error.stack) ? (
          <section>
            <h4>{t('Error')}</h4>
            <p className="mono error-text">
              {log.error.type ? (
                <strong>
                  <HighlightedText text={log.error.type} query={highlightQuery} />
                </strong>
              ) : null}
              {log.error.type && log.error.message ? ': ' : null}
              {log.error.message ? (
                <HighlightedText text={log.error.message} query={highlightQuery} />
              ) : null}
            </p>
            {log.error.stack ? (
              <pre className="stack-trace">
                <HighlightedText text={log.error.stack} query={highlightQuery} />
              </pre>
            ) : null}
          </section>
        ) : null}
        <section>
          <h4>{t('Fields')}</h4>
          {fields.length === 0 ? (
            <p className="muted small">{t('No data')}</p>
          ) : (
            <table className="kv-table">
              <tbody>
                {fields.map(([key, value]) => (
                  <tr key={key}>
                    <th scope="row">{key}</th>
                    <td className="mono">{fieldValue(value)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </section>
      </div>
      <aside className="log-detail-meta">
        <dl className="meta-list">
          <dt>{t('Time (local)')}</dt>
          <dd>{formatLocalTime(log.ts_us)}</dd>
          <dt>{t('Time (UTC)')}</dt>
          <dd>{formatUtcTime(log.ts_us)}</dd>
          {log.caller ? (
            <>
              <dt>{t('Caller')}</dt>
              <dd className="mono">{log.caller}</dd>
            </>
          ) : null}
          {log.logger ? (
            <>
              <dt>{t('Logger')}</dt>
              <dd className="mono">{log.logger}</dd>
            </>
          ) : null}
          {log.thread ? (
            <>
              <dt>{t('Thread')}</dt>
              <dd className="mono">{log.thread}</dd>
            </>
          ) : null}
          <dt>{t('Service')}</dt>
          <dd className="mono">{log.service}</dd>
          <dt>{t('Instance')}</dt>
          <dd className="mono">{log.instance}</dd>
        </dl>
        <div className="id-block">
          <span className="muted small">{t('Record ID')}</span>
          <code>{log.id}</code>
          <CopyButton value={log.id} />
        </div>
        {log.trace_id ? (
          <div className="id-block">
            <span className="muted small">{t('Trace ID')}</span>
            <code>{log.trace_id}</code>
            <CopyButton value={log.trace_id} />
          </div>
        ) : null}
        {log.span_id ? (
          <div className="id-block">
            <span className="muted small">{t('Span ID')}</span>
            <code>{log.span_id}</code>
            <CopyButton value={log.span_id} />
          </div>
        ) : null}
        <div className="detail-actions">
          {log.trace_id && onTraceClick ? (
            <button type="button" className="button button-secondary" onClick={() => onTraceClick(log)}>
              {t('Open trace')}
            </button>
          ) : null}
          {onContextClick ? (
            <button
              type="button"
              className="button button-secondary"
              onClick={() => onContextClick(log)}
            >
              {t('Show surrounding logs')}
            </button>
          ) : null}
        </div>
      </aside>
    </div>
  );
}

/** Log results table: expandable rows, newest-first data, virtualized beyond 60 rows. */
export function LogTable({
  items,
  onTraceClick,
  onContextClick,
  focusId,
  emptyHint,
  virtualViewport,
  endRef,
  highlightQuery,
}: LogTableProps): JSX.Element {
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
  const scrollRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (focusId) {
      setExpanded((previous) => {
        if (previous.has(focusId)) return previous;
        const next = new Set(previous);
        next.add(focusId);
        return next;
      });
    }
  }, [focusId]);

  const toggle = (id: string): void => {
    setExpanded((previous) => {
      const next = new Set(previous);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  };

  const useVirtual = items.length >= VIRTUALIZE_THRESHOLD;
  const virtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: (index) => {
      const log = items[index];
      return log && expanded.has(log.id) ? EXPANDED_ROW_HEIGHT : LOG_ROW_HEIGHT;
    },
    overscan: 8,
    initialRect: virtualViewport ? { width: virtualViewport.width, height: virtualViewport.height } : undefined,
    getItemKey: (index) => items[index]?.id ?? index,
  });

  if (items.length === 0) {
    return <EmptyState title={t('No logs in this window')} hint={emptyHint ?? t('Try widening the time range or removing filters.')} />;
  }

  const renderRow = (log: LogRecord): JSX.Element => {
    const isOpen = expanded.has(log.id);
    return (
      <div className={`log-row-wrapper ${focusId === log.id ? 'focused' : ''}`} key={log.id}>
        <div
          className="log-row"
          role="row"
          tabIndex={0}
          aria-expanded={isOpen}
          aria-label={t('Expand row')}
          data-testid="log-row"
          onClick={() => toggle(log.id)}
          onKeyDown={(event) => {
            if (event.key === 'Enter' || event.key === ' ') {
              event.preventDefault();
              toggle(log.id);
            }
          }}
        >
          <span className="log-col-time" title={formatUtcTime(log.ts_us)}>
            {formatLocalTime(log.ts_us)}
          </span>
          <LevelChip level={log.level} />
          <span className="log-col-service">
            <span>{log.service}</span>
            <span className="muted small block">{log.instance}</span>
          </span>
          <span className="log-col-msg" title={log.msg}>
            <HighlightedText text={log.msg} query={highlightQuery} />
          </span>
          <span className="log-col-trace">
            {log.trace_id ? (
              <button
                type="button"
                className="link-button mono"
                title={log.trace_id}
                aria-label={`${t('Open trace')} ${log.trace_id}`}
                onClick={(event) => {
                  event.stopPropagation();
                  onTraceClick?.(log);
                }}
              >
                {log.trace_id.slice(0, 8)}…
              </button>
            ) : (
              <span className="muted">–</span>
            )}
          </span>
          <span className="log-col-toggle muted" aria-hidden="true">
            {isOpen ? '▾' : '▸'}
          </span>
        </div>
        {isOpen ? (
          <LogDetail
            log={log}
            onTraceClick={onTraceClick}
            onContextClick={onContextClick}
            highlightQuery={highlightQuery}
          />
        ) : null}
      </div>
    );
  };

  return (
    <div className="log-table" role="table" aria-label={t('Results')}>
      <div className="log-table-head" role="row">
        <span className="log-col-time">{t('Time')}</span>
        <span className="log-col-level">{t('Level')}</span>
        <span className="log-col-service">{t('Service')}</span>
        <span className="log-col-msg">{t('Message')}</span>
        <span className="log-col-trace">{t('Trace ID')}</span>
        <span className="log-col-toggle" aria-hidden="true" />
      </div>
      {useVirtual ? (
        <div
          ref={scrollRef}
          className="log-table-scroll"
          style={{ height: virtualViewport?.height ?? 620 }}
          data-testid="log-table-scroll"
        >
          <div style={{ height: virtualizer.getTotalSize(), position: 'relative' }}>
            {virtualizer.getVirtualItems().map((virtualRow) => (
              <div
                key={virtualRow.key}
                data-index={virtualRow.index}
                ref={virtualizer.measureElement}
                style={{
                  position: 'absolute',
                  top: 0,
                  left: 0,
                  width: '100%',
                  transform: `translateY(${virtualRow.start}px)`,
                }}
              >
                {renderRow(items[virtualRow.index] as LogRecord)}
              </div>
            ))}
          </div>
          {/* Inside the scroll container: only intersects when the user reaches
              the end of the virtualized list, not merely because it is outside
              the 620px viewport. */}
          <div ref={endRef} data-testid="log-table-end" style={{ height: 1 }} />
        </div>
      ) : (
        <div className="log-table-body">
          {items.map((log) => renderRow(log))}
          <div ref={endRef} data-testid="log-table-end" style={{ height: 1 }} />
        </div>
      )}
    </div>
  );
}

export { formatLocalTimeShort };
