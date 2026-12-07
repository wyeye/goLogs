import { useEffect, useMemo, useState } from 'react';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { ApiError } from '../api/client';
import { useTraceDetail } from '../api/hooks';
import { logQueryToSearch, parseTraceDetailWindow } from '../api/params';
import type { LogRecord, Span } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { CopyButton } from '../components/CopyButton';
import { EmptyState, LoadingState } from '../components/States';
import { WarningsBanners } from '../components/StatsStrip';
import { TimeRangePicker } from '../components/TimeRangePicker';
import { ServiceCallChain } from '../components/ServiceCallChain';
import { ServiceLegend } from '../components/ServiceLegend';
import { Waterfall } from '../components/Waterfall';
import { SpanPanel } from '../components/SpanPanel';
import { t } from '../i18n';
import { formatDurationUs, formatLocalTime, formatUtcTime } from '../lib/time';
import { TRACE_MAX_WINDOW_MS } from '../lib/time';
import { isWidestTraceWindow, widenTraceWindow } from '../lib/traceWindow';

/** Trace detail: summary header, waterfall and span side panel. */
export function TraceDetailPage(): JSX.Element {
  const { traceId = '' } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();

  const window = useMemo(() => parseTraceDetailWindow(searchParams), [searchParams]);
  const traceQuery = useTraceDetail(traceId, window.from_ms, window.to_ms);
  const [selectedSpanId, setSelectedSpanId] = useState<string | null>(null);
  const [highlightService, setHighlightService] = useState<string | null>(null);
  // A highlight belongs to one trace: never keep it when the route changes.
  useEffect(() => setHighlightService(null), [traceId]);
  const unreportedSpanIds = useMemo(
    () => new Set((traceQuery.data?.unreported_calls ?? []).map((call) => call.span_id)),
    [traceQuery.data],
  );

  const trace = traceQuery.data;
  useEffect(() => {
    if (trace && trace.spans.length > 0) {
      const exists = selectedSpanId && trace.spans.some((span) => span.span_id === selectedSpanId);
      if (!exists) setSelectedSpanId(trace.spans[0].span_id);
    }
  }, [trace, selectedSpanId]);

  const selectedSpan = useMemo<Span | null>(
    () => trace?.spans.find((span) => span.span_id === selectedSpanId) ?? null,
    [trace, selectedSpanId],
  );

  const applyWindow = ({ fromMs, toMs }: { fromMs: number; toMs: number }): void => {
    const next = new URLSearchParams(searchParams);
    next.set('from', String(Math.round(fromMs)));
    next.set('to', String(Math.round(toMs)));
    setSearchParams(next, { replace: true });
  };

  const widen = (): void => {
    const widened = widenTraceWindow({ fromMs: window.from_ms, toMs: window.to_ms });
    applyWindow(widened);
  };

  const openLog = (log: LogRecord): void => {
    const search = logQueryToSearch({
      from_ms: window.from_ms,
      to_ms: window.to_ms,
      services: [],
      instance: '',
      level_min: 'DEBUG',
      q: '',
      trace_id: traceId,
      span_id: log.span_id,
      order: 'desc',
      limit: 100,
    });
    search.set('focus', log.id);
    navigate(`/logs?${search.toString()}`);
  };

  const widest = isWidestTraceWindow({ fromMs: window.from_ms, toMs: window.to_ms });
  const notFound = traceQuery.error instanceof ApiError && traceQuery.error.status === 404;

  return (
    <div className="page trace-detail-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Trace detail')}</h1>
          <p className="page-subtitle mono trace-detail-id">
            {traceId}
            <CopyButton value={traceId} />
          </p>
        </div>
        <div className="trace-window-controls">
          <TimeRangePicker
            fromMs={window.from_ms}
            toMs={window.to_ms}
            onApply={applyWindow}
            maxWindowMs={TRACE_MAX_WINDOW_MS}
            compact
          />
          <button
            type="button"
            className="button button-secondary"
            onClick={widen}
            disabled={widest}
            title={t('Widen window to 24h')}
          >
            {t('Widen window to 24h')}
          </button>
        </div>
      </header>

      {traceQuery.isLoading ? <LoadingState /> : null}
      {traceQuery.error ? (
        <>
          <ApiErrorPanel error={traceQuery.error} onRetry={() => void traceQuery.refetch()} />
          {/* Only a real 404 is "not found in this window"; 5xx/timeout/etc.
              are shown by the API error panel without a misleading hint. */}
          {notFound ? (
            <div className="trace-not-found-actions">
              <p className="muted">{t('Trace not found in this window')}</p>
              {!widest ? (
                <button type="button" className="button button-primary" onClick={widen}>
                  {t('Widen window to 24h')}
                </button>
              ) : null}
              <Link
                className="link-button"
                to={`/traces?from=${window.from_ms}&to=${window.to_ms}`}
              >
                ← {t('Trace list')}
              </Link>
            </div>
          ) : null}
        </>
      ) : null}

      {trace ? (
        <>
          <section className="trace-summary" aria-label={t('Trace stats')}>
            <div className="summary-cell">
              <span className="summary-label">{t('Status')}</span>
              <span className={`status-chip status-${trace.status.toLowerCase()}`}>
                {trace.status}
              </span>
            </div>
            <div className="summary-cell">
              <span className="summary-label">{t('Duration')}</span>
              <span>{formatDurationUs(trace.duration_us)}</span>
            </div>
            <div className="summary-cell">
              <span className="summary-label">{t('Span count')}</span>
              <span>{trace.span_count}</span>
            </div>
            <div className="summary-cell">
              <span className="summary-label">{t('Services')}</span>
              <span className="mono">{trace.services?.join(', ')}</span>
            </div>
            <div className="summary-cell">
              <span className="summary-label">{t('Start time')}</span>
              <span title={formatUtcTime(trace.start_us)}>{formatLocalTime(trace.start_us)}</span>
            </div>
            {trace.incomplete ? (
              <div className="summary-cell">
                <span className="badge badge-warn">{t('Incomplete trace')}</span>
                <span className="muted small">
                  {t('Orphan spans')}: {trace.orphan_count}
                </span>
              </div>
            ) : null}
          </section>
          <WarningsBanners warnings={trace.warnings ?? []} />
          {trace.incomplete ? <p className="muted small">{t('incomplete hint')}</p> : null}

          {trace.unreported_calls && trace.unreported_calls.length > 0 ? (
            <section className="unreported-calls" aria-label={t('Unreported remote calls')}>
              <p className="unreported-calls-title">
                <span aria-hidden="true">⚠ </span>
                {t(
                  'Following remote calls have no downstream span (service not instrumented, dropped by sampling, or not reported yet)',
                )}
              </p>
              <ul className="unreported-list">
                {trace.unreported_calls.map((call) => (
                  <li key={call.span_id}>
                    <button
                      type="button"
                      className="unreported-row"
                      aria-current={call.span_id === selectedSpanId}
                      onClick={() => setSelectedSpanId(call.span_id)}
                    >
                      <span className="unreported-service mono">{call.service}</span>
                      <span className="unreported-name mono">{call.name}</span>
                      <span className="unreported-peer muted small">
                        {t('Peer')}: {call.peer || '—'}
                      </span>
                    </button>
                  </li>
                ))}
              </ul>
            </section>
          ) : null}

          {trace.spans.length === 0 ? (
            <EmptyState title={t('No data')} />
          ) : (
            <div className="trace-layout">
              <div className="trace-main">
                <ServiceLegend
                  trace={trace}
                  highlightService={highlightService}
                  onToggleService={(service) =>
                    setHighlightService((current) => (current === service ? null : service))
                  }
                />
                <Waterfall
                  trace={trace}
                  selectedSpanId={selectedSpanId}
                  onSelect={(span) => setSelectedSpanId(span.span_id)}
                  highlightService={highlightService}
                  unreportedSpanIds={unreportedSpanIds}
                />
                <ServiceCallChain trace={trace} />
              </div>
              {selectedSpan ? (
                <SpanPanel
                  span={selectedSpan}
                  trace={trace}
                  fromMs={window.from_ms}
                  toMs={window.to_ms}
                  onOpenLog={openLog}
                />
              ) : null}
            </div>
          )}
          <p className="muted small">
            {t('Scan summary: {segments} segments in {ms} ms', {
              segments: trace.stats.scanned_segments,
              ms: trace.stats.elapsed_ms,
            })}
          </p>
        </>
      ) : null}
    </div>
  );
}
