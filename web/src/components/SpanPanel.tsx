import { Link } from 'react-router-dom';
import type { LogRecord, Span, TraceDetail } from '../api/types';
import { useLogs } from '../api/hooks';
import { logQueryToSearch } from '../api/params';
import { t } from '../i18n';
import { formatDurationUs, formatLocalTime, formatUtcTime } from '../lib/time';
import { serviceColor } from '../lib/waterfall';
import { LevelChip } from './LevelChip';
import { EmptyState, ErrorView, LoadingState } from './States';

function traceLogsHref(traceId: string, fromMs: number, toMs: number): string {
  const search = logQueryToSearch({
    from_ms: fromMs,
    to_ms: toMs,
    services: [],
    instance: '',
    level_min: 'DEBUG',
    q: '',
    trace_id: traceId,
    span_id: '',
    order: 'desc',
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
  const related = useLogs({
    from_ms: fromMs,
    to_ms: toMs,
    services: [],
    level_min: 'DEBUG',
    trace_id: trace.trace_id,
    span_id: span.span_id,
    limit: 20,
  });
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
      <section>
        <h4>{t('Related logs')}</h4>
        {related.isLoading ? <LoadingState /> : null}
        {related.error ? <ErrorView error={related.error} onRetry={() => void related.refetch()} /> : null}
        {related.data && related.data.pages[0]?.items.length === 0 ? (
          <EmptyState title={t('No related logs in this window')} />
        ) : null}
        {related.data ? (
          <ul className="related-logs">
            {related.data.pages
              .flatMap((page) => page.items)
              .map((log: LogRecord) => (
                <li key={log.id}>
                  <button
                    type="button"
                    className="related-log"
                    onClick={() => onOpenLog(log)}
                    title={log.msg}
                  >
                    <LevelChip level={log.level} />
                    <span className="muted small">{formatLocalTime(log.ts_us)}</span>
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
                </li>
              ))}
          </ul>
        ) : null}
      </section>
    </aside>
  );
}
