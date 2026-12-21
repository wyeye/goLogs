import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { useLogContext } from '../api/hooks';
import { logQueryToSearch, parseLogQuery } from '../api/params';
import type { LogRecord } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { CopyButton } from '../components/CopyButton';
import { HighlightedText } from '../components/HighlightedText';
import { LevelChip } from '../components/LevelChip';
import { EmptyState, LoadingState } from '../components/States';
import { t } from '../i18n';
import { formatLocalTimeShort, formatUtcTime } from '../lib/time';
import { traceHref } from '../lib/traceWindow';

type ContextScope = 'instance' | 'service' | 'trace';

const CONTEXT_PARAMS = [
  'hint_service',
  'hint_ts_us',
  'scope',
  'before',
  'after',
  'focus',
];

const MIN_SIDE_COUNT = 1;
const MAX_SIDE_COUNT = 200;

const SCOPE_LABEL: Record<ContextScope, string> = {
  instance: 'Same instance',
  service: 'Same service',
  trace: 'Same trace',
};

/** before/after are 1..200 on the API (0 is INVALID_PARAM); clamp drafts. */
function clampSideCount(value: number, fallback: number): number {
  if (!Number.isFinite(value)) return fallback;
  return Math.min(MAX_SIDE_COUNT, Math.max(MIN_SIDE_COUNT, Math.round(value)));
}

/** Signed offset from the anchor, e.g. `-1.20s`, `+340ms`. */
function formatOffset(fromUs: number, toUs: number): string {
  const delta = toUs - fromUs;
  const sign = delta < 0 ? '-' : '+';
  const abs = Math.abs(delta);
  if (abs < 1000) return `${sign}${Math.round(abs)}µs`;
  if (abs < 1_000_000) {
    const ms = abs / 1000;
    return `${sign}${ms < 10 ? ms.toFixed(2) : ms < 100 ? ms.toFixed(1) : Math.round(ms)}ms`;
  }
  const seconds = abs / 1_000_000;
  if (seconds < 60) return `${sign}${seconds < 10 ? seconds.toFixed(2) : seconds.toFixed(1)}s`;
  const minutes = Math.floor(seconds / 60);
  return `${sign}${minutes}m${Math.round(seconds - minutes * 60)}s`;
}

function LogPayload({ log, keywordQuery }: { log: LogRecord; keywordQuery: string }): JSX.Element {
  const fields = Object.entries(log.fields ?? {});
  return (
    <div className="context-detail">
      <p className="context-detail-label">{t('Full message')}</p>
      <pre className="context-detail-msg">
        <HighlightedText text={log.msg} query={keywordQuery} />
      </pre>
      {log.error && (log.error.type || log.error.message || log.error.stack) ? (
        <>
          <p className="context-detail-label">{t('Error')}</p>
          <p className="mono error-text">
            {log.error.type ? (
              <strong>
                <HighlightedText text={log.error.type} query={keywordQuery} />
              </strong>
            ) : null}
            {log.error.type && log.error.message ? ': ' : null}
            {log.error.message ? (
              <HighlightedText text={log.error.message} query={keywordQuery} />
            ) : null}
          </p>
          {log.error.stack ? (
            <pre className="stack-trace">
              <HighlightedText text={log.error.stack} query={keywordQuery} />
            </pre>
          ) : null}
        </>
      ) : null}
      {fields.length > 0 ? (
        <>
          <p className="context-detail-label">{t('Fields')}</p>
          <table className="kv-table">
            <tbody>
              {fields.map(([key, value]) => (
                <tr key={key}>
                  <th scope="row">{key}</th>
                  <td className="mono">
                    {typeof value === 'object' ? JSON.stringify(value) : String(value)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      ) : null}
    </div>
  );
}

/** Drawer at /logs/:id/context showing records around an anchor (api.md §3.4). */
export function LogContextDrawer(): JSX.Element | null {
  const { id } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();

  const service = searchParams.get('hint_service') ?? undefined;
  const rawTs = Number(searchParams.get('hint_ts_us'));
  const tsUs = Number.isFinite(rawTs) && rawTs > 0 ? rawTs : undefined;
  const scopeParam = searchParams.get('scope');
  const scope: ContextScope =
    scopeParam === 'service' || scopeParam === 'trace' ? scopeParam : 'instance';
  const rawBefore = searchParams.get('before');
  const rawAfter = searchParams.get('after');
  const initialBefore = rawBefore === null ? 20 : clampSideCount(Number(rawBefore), 20);
  const initialAfter = rawAfter === null ? 20 : clampSideCount(Number(rawAfter), 20);
  const keywordQuery = searchParams.get('q') ?? '';

  const [scopeDraft, setScopeDraft] = useState<ContextScope>(scope);
  const [beforeDraft, setBeforeDraft] = useState(initialBefore);
  const [afterDraft, setAfterDraft] = useState(initialAfter);
  // Number inputs change on every keystroke; debounce them so typing "200"
  // does not fire a context request for "2", "20" and "200".
  const [appliedBefore, setAppliedBefore] = useState(initialBefore);
  const [appliedAfter, setAppliedAfter] = useState(initialAfter);
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
  const anchorRef = useRef<HTMLDivElement | null>(null);

  // Keep drafts in sync when the URL changes (browser back/forward or a direct
  // link with a different scope/count).
  useEffect(() => setScopeDraft(scope), [scope]);
  useEffect(() => {
    setBeforeDraft(initialBefore);
    setAppliedBefore(initialBefore);
  }, [initialBefore]);
  useEffect(() => {
    setAfterDraft(initialAfter);
    setAppliedAfter(initialAfter);
  }, [initialAfter]);

  useEffect(() => {
    const timer = setTimeout(
      () => setAppliedBefore(clampSideCount(beforeDraft, initialBefore)),
      300,
    );
    return () => clearTimeout(timer);
  }, [beforeDraft, initialBefore]);

  useEffect(() => {
    const timer = setTimeout(
      () => setAppliedAfter(clampSideCount(afterDraft, initialAfter)),
      300,
    );
    return () => clearTimeout(timer);
  }, [afterDraft, initialAfter]);

  const query = useLogContext(
    id ?? '',
    {
      service,
      ts_us: tsUs,
      scope: scopeDraft,
      before: appliedBefore,
      after: appliedAfter,
    },
    { enabled: Boolean(id) },
  );

  const state = useMemo(() => parseLogQuery(searchParams), [searchParams]);

  const close = useCallback((): void => {
    const next = new URLSearchParams(searchParams);
    for (const key of CONTEXT_PARAMS) next.delete(key);
    navigate(`/logs?${next.toString()}`, { replace: true });
  }, [navigate, searchParams]);

  // Esc closes the drawer; a native <select> handles Esc itself first.
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key !== 'Escape') return;
      if ((event.target as HTMLElement | null)?.tagName === 'SELECT') return;
      close();
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [close]);

  const items = query.data?.items ?? [];
  const anchorId = query.data?.anchor_id ?? '';
  const anchorIndex = anchorId ? items.findIndex((item) => item.id === anchorId) : -1;
  const anchorLog = anchorIndex >= 0 ? items[anchorIndex] : null;
  const beforeItems = anchorIndex >= 0 ? items.slice(0, anchorIndex) : [];
  const afterItems = anchorIndex >= 0 ? items.slice(anchorIndex + 1) : items;
  const anchorTs = anchorLog?.ts_us ?? 0;

  // Keep the anchor in view after the first load / scope change: the previous
  // 20 records are useful context, but the anchor is what the user clicked.
  useEffect(() => {
    if (!anchorLog) return;
    anchorRef.current?.scrollIntoView({ block: 'center' });
  }, [query.data?.anchor_id, scopeDraft, anchorLog]);

  const openInSearch = (log: LogRecord): void => {
    const next = logQueryToSearch({
      from_ms: state.from_ms,
      to_ms: state.to_ms,
      app_id: state.app_id ?? '',
      services: state.services,
      // Keep the instance filter when the drawer itself is instance-scoped.
      instance: scopeDraft === 'instance' ? log.instance : '',
      level_min: 'DEBUG',
      q: state.q,
      trace_id: log.trace_id,
      span_id: log.span_id,
      order: 'desc',
      limit: 100,
    });
    next.set('focus', log.id);
    navigate(`/logs?${next.toString()}`);
  };

  const applyScope = (nextScope: ContextScope): void => {
    setScopeDraft(nextScope);
    const next = new URLSearchParams(searchParams);
    next.set('scope', nextScope);
    setSearchParams(next, { replace: true });
  };

  const toggle = (logId: string): void => {
    setExpanded((previous) => {
      const next = new Set(previous);
      if (next.has(logId)) next.delete(logId);
      else next.add(logId);
      return next;
    });
  };

  const hasTrace = Boolean(anchorLog?.trace_id);

  const renderRow = (log: LogRecord): JSX.Element => {
    const isOpen = expanded.has(log.id);
    const offset = anchorTs ? formatOffset(anchorTs, log.ts_us) : '';
    return (
      <li key={log.id} className="context-item">
        <button
          type="button"
          className="context-row"
          aria-expanded={isOpen}
          onClick={() => toggle(log.id)}
          title={isOpen ? t('Collapse message') : t('Expand message')}
        >
          <span className="log-col-time" title={formatUtcTime(log.ts_us)}>
            {formatLocalTimeShort(log.ts_us)}
          </span>
          <span className="context-offset mono" title={t('Relative to anchor')}>
            {offset}
          </span>
          <LevelChip level={log.level} />
          <span className="context-where mono" title={`${log.service} · ${log.instance}`}>
            {log.service}
            <span className="muted small block">{log.instance}</span>
          </span>
          <span className="context-msg" title={log.msg}>
            <HighlightedText text={log.msg} query={keywordQuery} />
          </span>
          <span className="context-chevron muted" aria-hidden="true">
            {isOpen ? '▾' : '▸'}
          </span>
        </button>
        {isOpen ? (
          <div className="context-expanded">
            <LogPayload log={log} keywordQuery={keywordQuery} />
            <div className="context-actions">
              {log.trace_id ? (
                <button
                  type="button"
                  className="button button-secondary"
                  onClick={() => navigate(traceHref(log.trace_id, log.ts_us))}
                >
                  {t('Open trace')}
                </button>
              ) : null}
              <button
                type="button"
                className="button button-secondary"
                onClick={() => openInSearch(log)}
              >
                {t('Open in log search')}
              </button>
              <span className="id-block">
                <span className="muted small">{t('Record ID')}</span>
                <code>{log.id}</code>
                <CopyButton value={log.id} />
              </span>
            </div>
          </div>
        ) : null}
      </li>
    );
  };

  if (!id) return null;

  return (
    <div className="drawer-backdrop" role="presentation" onClick={close}>
      <div
        className="drawer"
        role="dialog"
        aria-modal="true"
        aria-label={t('Context for {id}', { id })}
        onClick={(event) => event.stopPropagation()}
      >
        <header className="drawer-header">
          <div>
            <h2>{t('Surrounding logs')}</h2>
            <p className="muted small">
              {t(SCOPE_LABEL[scopeDraft])} · {t('±5 minutes window')}
              {query.isFetching && !query.isLoading ? ` · ${t('Refreshing…')}` : ''}
            </p>
            <p className="muted small mono drawer-anchor-id">{id}</p>
          </div>
          <button
            type="button"
            className="icon-button"
            aria-label={t('Close drawer')}
            onClick={close}
          >
            ✕
          </button>
        </header>

        <div className="drawer-controls">
          <label className="field-label" htmlFor="context-scope">
            {t('Scope')}
          </label>
          <select
            id="context-scope"
            className="select"
            value={scopeDraft}
            onChange={(event) => applyScope(event.target.value as ContextScope)}
          >
            <option value="instance">{t('Same instance')}</option>
            <option value="service">{t('Same service')}</option>
            <option value="trace" disabled={query.data ? !hasTrace : false}>
              {t('Same trace')}
            </option>
          </select>
          <label className="field-label" htmlFor="context-before">
            {t('Before')}
          </label>
          <input
            id="context-before"
            className="input input-narrow"
            type="number"
            min={MIN_SIDE_COUNT}
            max={MAX_SIDE_COUNT}
            value={beforeDraft}
            onChange={(event) => setBeforeDraft(clampSideCount(Number(event.target.value), beforeDraft))}
          />
          <label className="field-label" htmlFor="context-after">
            {t('After')}
          </label>
          <input
            id="context-after"
            className="input input-narrow"
            type="number"
            min={MIN_SIDE_COUNT}
            max={MAX_SIDE_COUNT}
            value={afterDraft}
            onChange={(event) => setAfterDraft(clampSideCount(Number(event.target.value), afterDraft))}
          />
          {items.length > 0 ? (
            <span className="badge" role="status">
              {t('{count} records', { count: items.length })}
            </span>
          ) : null}
        </div>

        {query.isLoading ? <LoadingState /> : null}
        {query.error ? <ApiErrorPanel error={query.error} onRetry={() => void query.refetch()} /> : null}
        {query.data && items.length === 0 ? (
          <EmptyState
            title={t('No surrounding logs')}
            hint={t('Try a wider scope or a different anchor.')}
          />
        ) : null}

        {items.length > 0 ? (
          <div className="context-scroll">
            {beforeItems.length > 0 ? (
              <section className="context-group" aria-label={t('Before anchor · {count}', { count: beforeItems.length })}>
                <h3 className="context-group-head">
                  {t('Before anchor · {count}', { count: beforeItems.length })}
                  <span className="muted small">{t('oldest first')}</span>
                </h3>
                <ul className="context-list">{beforeItems.map(renderRow)}</ul>
              </section>
            ) : null}

            {anchorLog ? (
              <section className="context-anchor" aria-label={t('Anchor record')} ref={anchorRef}>
                <div className="context-anchor-head">
                  <span className="badge badge-anchor">{t('Anchor')}</span>
                  <span className="log-col-time" title={formatUtcTime(anchorLog.ts_us)}>
                    {formatLocalTimeShort(anchorLog.ts_us)}
                  </span>
                  <LevelChip level={anchorLog.level} />
                  <span className="mono context-where-inline">
                    {anchorLog.service}
                    <span className="muted"> · {anchorLog.instance}</span>
                  </span>
                </div>
                <pre className="context-anchor-msg">
                  <HighlightedText text={anchorLog.msg} query={keywordQuery} />
                </pre>
                {anchorLog.error && (anchorLog.error.type || anchorLog.error.message) ? (
                  <p className="mono error-text">
                    {anchorLog.error.type ? (
                      <strong>
                        <HighlightedText text={anchorLog.error.type} query={keywordQuery} />
                      </strong>
                    ) : null}
                    {anchorLog.error.type && anchorLog.error.message ? ': ' : null}
                    {anchorLog.error.message ? (
                      <HighlightedText text={anchorLog.error.message} query={keywordQuery} />
                    ) : null}
                  </p>
                ) : null}
                {anchorLog.error?.stack ? (
                  <pre className="stack-trace">{anchorLog.error.stack}</pre>
                ) : null}
                <div className="context-actions">
                  {anchorLog.trace_id ? (
                    <button
                      type="button"
                      className="button button-secondary"
                      onClick={() => navigate(traceHref(anchorLog.trace_id, anchorLog.ts_us))}
                    >
                      {t('Open trace')}
                    </button>
                  ) : null}
                  <button
                    type="button"
                    className="button button-secondary"
                    onClick={() => openInSearch(anchorLog)}
                  >
                    {t('Open in log search')}
                  </button>
                  <span className="id-block">
                    <span className="muted small">{t('Record ID')}</span>
                    <code>{anchorLog.id}</code>
                    <CopyButton value={anchorLog.id} />
                  </span>
                </div>
              </section>
            ) : null}

            {afterItems.length > 0 ? (
              <section className="context-group" aria-label={t('After anchor · {count}', { count: afterItems.length })}>
                <h3 className="context-group-head">
                  {t('After anchor · {count}', { count: afterItems.length })}
                  <span className="muted small">{t('oldest first')}</span>
                </h3>
                <ul className="context-list">{afterItems.map(renderRow)}</ul>
              </section>
            ) : null}
          </div>
        ) : null}
      </div>
    </div>
  );
}
