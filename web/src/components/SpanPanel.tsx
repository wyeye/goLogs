import { Link } from 'react-router-dom';
import { useState } from 'react';
import type { LogRecord, Order, Span, TraceDetail } from '../api/types';
import { useLogs } from '../api/hooks';
import { logQueryToSearch } from '../api/params';
import { t } from '../i18n';
import { formatDurationUs, formatLocalTime, formatLocalTimeShort, formatUtcTime } from '../lib/time';
import { serviceColor } from '../lib/waterfall';
import { LevelChip } from './LevelChip';
import { EmptyState, ErrorView, LoadingState } from './States';

function traceLogsHref(traceId: string, fromMs: number, toMs: number, order: Order = 'desc'): string {
  const search = logQueryToSearch({
    from_ms: fromMs,
    to_ms: toMs,
    services: [],
    instance: '',
    level_min: 'DEBUG',
    q: '',
    trace_id: traceId,
    span_id: '',
    order,
    limit: 100,
  });
  return `/logs?${search.toString()}`;
}

function spanLogsHref(
  traceId: string,
  spanId: string,
  fromMs: number,
  toMs: number,
  order: Order = 'desc',
): string {
  const search = logQueryToSearch({
    from_ms: fromMs,
    to_ms: toMs,
    services: [],
    instance: '',
    level_min: 'DEBUG',
    q: '',
    trace_id: traceId,
    span_id: spanId,
    order,
    limit: 100,
  });
  return `/logs?${search.toString()}`;
}

function serviceLogsHref(service: string, fromMs: number, toMs: number): string {
  const search = logQueryToSearch({
    from_ms: fromMs,
    to_ms: toMs,
    services: [service],
    instance: '',
    level_min: 'DEBUG',
    q: '',
    trace_id: '',
    span_id: '',
    order: 'desc',
    limit: 100,
  });
  return `/logs?${search.toString()}`;
}

function attrText(value: unknown): string | null {
  if (typeof value === 'string' && value.trim()) return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  return null;
}

export interface SpanPanelProps {
  span: Span;
  trace: TraceDetail;
  fromMs: number;
  toMs: number;
  onOpenLog: (log: LogRecord) => void;
}

/** Side panel: span attributes/status + related logs (GET /logs?trace_id&span_id). */
export function SpanPanel({ span, trace, fromMs, toMs, onOpenLog }: SpanPanelProps): JSX.Element {
  const [logScope, setLogScope] = useState<'span' | 'trace'>('span');
  const [logOrder, setLogOrder] = useState<Order>('asc');
  const [expandedLogId, setExpandedLogId] = useState<string | null>(null);
  const related = useLogs({
    from_ms: fromMs,
    to_ms: toMs,
    services: [],
    level_min: 'DEBUG',
    trace_id: trace.trace_id,
    span_id: logScope === 'span' ? span.span_id : '',
    order: logOrder,
    limit: 50,
  });
  const relatedPage = related.data?.pages[0];
  const relatedLogs = related.data?.pages.flatMap((page) => page.items) ?? [];
  const moreRelated = Boolean(related.hasNextPage);
  const relatedHref =
    logScope === 'span'
      ? spanLogsHref(trace.trace_id, span.span_id, fromMs, toMs, logOrder)
      : traceLogsHref(trace.trace_id, fromMs, toMs, logOrder);
  const attrs = Object.entries(span.attrs ?? {});
  const errorType = attrText(span.attrs?.['error.type']);
  const errorMessage = attrText(span.attrs?.['error.message']);
  const hasErrorDetails = Boolean(span.status_message || errorType || errorMessage);

  const isClient = span.kind.toUpperCase() === 'CLIENT';
  const peerService = attrText(span.attrs?.['peer.service']);
  const peerHost = attrText(span.attrs?.['net.peer.name']);
  const peerPort = attrText(span.attrs?.['net.peer.port']);
  const peerDisplay = peerService || (peerHost ? `${peerHost}${peerPort ? `:${peerPort}` : ''}` : '');
  // Only link when the peer is a service we actually know from this trace; an
  // unknown peer would silently open an empty log search.
  const knownServices = new Set(
    trace.services && trace.services.length > 0
      ? trace.services
      : trace.spans.map((item) => item.service),
  );
  const downstreamService =
    peerService && knownServices.has(peerService)
      ? peerService
      : peerHost && knownServices.has(peerHost)
        ? peerHost
        : null;

  return (
    <aside className="span-panel" aria-label={t('Selected span')}>
      <header className="span-panel-header">
        <h3 className="mono">{span.name}</h3>
        <span className="muted small">
          {span.service} · {span.instance}
        </span>
      </header>
      <Link
        className="button button-secondary trace-logs-link"
        to={traceLogsHref(trace.trace_id, fromMs, toMs)}
      >
        {t('View logs of the whole trace')}
      </Link>
      <dl className="meta-list">
        <dt>{t('Status')}</dt>
        <dd className={span.status === 'ERROR' ? 'error-text' : ''}>{span.status}</dd>
        {span.status === 'ERROR' && hasErrorDetails ? (
          <dd className="span-error-block">
            {span.status_message ? (
              <p className="span-status-message">{span.status_message}</p>
            ) : null}
            {errorType ? (
              <p className="mono span-error-attr">
                <strong>{errorType}</strong>
                {errorMessage ? `: ${errorMessage}` : ''}
              </p>
            ) : errorMessage ? (
              <p className="mono span-error-attr">{errorMessage}</p>
            ) : null}
          </dd>
        ) : span.status_message ? (
          <>
            <dt>{t('Status message')}</dt>
            <dd className="mono error-text">{span.status_message}</dd>
          </>
        ) : null}
        <dt>{t('Duration')}</dt>
        <dd>{formatDurationUs(span.duration_us)}</dd>
        <dt>{t('Self time')}</dt>
        <dd>{formatDurationUs(span.self_us)}</dd>
        <dt>{t('Offset')}</dt>
        <dd>{formatDurationUs(span.offset_us)}</dd>
        <dt>{t('Service')}</dt>
        <dd className="mono">{span.service}</dd>
        <dt>{t('Instance')}</dt>
        <dd className="mono">{span.instance}</dd>
        <dt>{t('Kind')}</dt>
        <dd>{span.kind}</dd>
        {isClient ? (
          <>
            <dt>{t('Peer')}</dt>
            <dd className="mono span-peer">
              {peerDisplay || '—'}
              {downstreamService ? (
                <Link
                  className="link-button span-peer-link"
                  to={serviceLogsHref(downstreamService, fromMs, toMs)}
                >
                  {t('Jump to downstream service logs')}
                </Link>
              ) : null}
            </dd>
          </>
        ) : null}
        <dt>{t('Start time')}</dt>
        <dd title={formatUtcTime(span.start_us)}>{formatLocalTime(span.start_us)}</dd>
        <dt>{t('Span ID')}</dt>
        <dd className="mono">{span.span_id}</dd>
      </dl>
      <section>
        <h4>{t('Attributes')}</h4>
        {attrs.length === 0 ? (
          <p className="muted small">{t('No data')}</p>
        ) : (
          <table className="kv-table">
            <tbody>
              {attrs.map(([key, value]) => (
                <tr key={key}>
                  <th scope="row">{key}</th>
                  <td className="mono">{typeof value === 'object' ? JSON.stringify(value) : String(value)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>
      <section className="span-logs" aria-label={t('Related logs')}>
        <div className="span-logs-head">
          <h4>{t('Related logs')}</h4>
          <div className="segmented" role="group" aria-label={t('Related logs scope')}>
            <button
              type="button"
              className="segmented-item"
              aria-pressed={logScope === 'span'}
              onClick={() => setLogScope('span')}
            >
              {t('This span')}
            </button>
            <button
              type="button"
              className="segmented-item"
              aria-pressed={logScope === 'trace'}
              onClick={() => setLogScope('trace')}
            >
              {t('Whole trace')}
            </button>
          </div>
          <button
            type="button"
            className="icon-button"
            aria-label={t('Refresh')}
            title={t('Refresh')}
            disabled={related.isFetching}
            onClick={() => void related.refetch()}
          >
            ⟳
          </button>
        </div>
        <div className="span-logs-tools">
          {related.data ? (
            <span className="muted small">
              {t('{count} records', { count: relatedLogs.length })}
              {moreRelated ? '+' : ''}
            </span>
          ) : null}
          {relatedPage?.stats.scan_truncated ? (
            <span className="badge badge-warn">{t('Scan truncated')}</span>
          ) : null}
          {relatedPage?.warnings.includes('recent_gap') ? (
            <span className="badge badge-warn" title={t('Recent window is incomplete')}>
              {t('Recent window is incomplete')}
            </span>
          ) : null}
          <button
            type="button"
            className="link-button"
            onClick={() => setLogOrder(logOrder === 'asc' ? 'desc' : 'asc')}
          >
            {logOrder === 'asc' ? t('Oldest first') : t('Newest first')}
          </button>
          <Link className="link-button" to={relatedHref}>
            {t('Open all in log search')}
          </Link>
        </div>
        {related.isLoading ? <LoadingState /> : null}
        {related.error ? <ErrorView error={related.error} onRetry={() => void related.refetch()} /> : null}
        {related.data && relatedLogs.length === 0 ? (
          <EmptyState
            title={logScope === 'span' ? t('No logs for this span') : t('No related logs in this window')}
            hint={
              logScope === 'span' ? t('Try the whole trace: logs may be attached to other spans.') : undefined
            }
          >
            {logScope === 'span' ? (
              <button
                type="button"
                className="button button-secondary"
                onClick={() => setLogScope('trace')}
              >
                {t('Show whole trace logs')}
              </button>
            ) : null}
          </EmptyState>
        ) : null}
        {relatedLogs.length > 0 ? (
          <ul className="related-logs">
            {relatedLogs.map((log: LogRecord) => {
              const isOpen = expandedLogId === log.id;
              return (
                <li key={log.id}>
                  <button
                    type="button"
                    className="related-log"
                    aria-expanded={isOpen}
                    onClick={() => setExpandedLogId(isOpen ? null : log.id)}
                    title={log.msg}
                  >
                    <LevelChip level={log.level} />
                    <span className="related-log-time muted small mono" title={formatUtcTime(log.ts_us)}>
                      {formatLocalTimeShort(log.ts_us)}
                    </span>
                    <span className="related-log-service muted small">
                      <span
                        className="related-log-dot"
                        style={{ backgroundColor: serviceColor(log.service) }}
                        aria-hidden="true"
                      />
                      {log.service}
                    </span>
                    <span className="related-log-msg">{log.msg}</span>
                  </button>
                  {isOpen ? (
                    <div className="related-log-detail">
                      <p className="muted small">
                        {log.instance} · {formatLocalTime(log.ts_us)}
                      </p>
                      <pre className="related-log-full">{log.msg}</pre>
                      {log.error && (log.error.type || log.error.message) ? (
                        <p className="mono error-text">
                          {log.error.type ? <strong>{log.error.type}</strong> : null}
                          {log.error.type && log.error.message ? ': ' : null}
                          {log.error.message}
                        </p>
                      ) : null}
                      {log.error?.stack ? <pre className="stack-trace">{log.error.stack}</pre> : null}
                      <div className="related-log-actions">
                        <button
                          type="button"
                          className="button button-secondary"
                          onClick={() => onOpenLog(log)}
                        >
                          {t('Open in log search')}
                        </button>
                      </div>
                    </div>
                  ) : null}
                </li>
              );
            })}
          </ul>
        ) : null}
        {moreRelated ? (
          <button
            type="button"
            className="button button-secondary related-logs-more"
            disabled={related.isFetchingNextPage}
            onClick={() => void related.fetchNextPage()}
          >
            {related.isFetchingNextPage ? t('Loading more...') : t('Load more')}
          </button>
        ) : null}
      </section>
    </aside>
  );
}
