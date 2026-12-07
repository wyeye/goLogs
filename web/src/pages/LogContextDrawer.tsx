import { useEffect, useMemo, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { useLogContext } from '../api/hooks';
import { logQueryToSearch, parseLogQuery } from '../api/params';
import type { LogRecord } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { LevelChip } from '../components/LevelChip';
import { EmptyState, LoadingState } from '../components/States';
import { t } from '../i18n';
import { formatLocalTime, formatUtcTime } from '../lib/time';

type ContextScope = 'instance' | 'service' | 'trace';

const CONTEXT_PARAMS = [
  'hint_service',
  'hint_ts_us',
  'scope',
  'before',
  'after',
  'focus',
];

/** Drawer at /logs/:id/context showing records around an anchor (api.md §3.4). */
export function LogContextDrawer(): JSX.Element | null {
  const { id } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();

  const service = searchParams.get('hint_service') ?? undefined;
  const rawTs = Number(searchParams.get('hint_ts_us'));
  const tsUs = Number.isFinite(rawTs) && rawTs > 0 ? rawTs : undefined;
  const scope = (searchParams.get('scope') as ContextScope) || 'instance';
  const before = Number(searchParams.get('before')) || 20;
  const after = Number(searchParams.get('after')) || 20;

  const [scopeDraft, setScopeDraft] = useState<ContextScope>(scope);
  const [beforeDraft, setBeforeDraft] = useState(before);
  const [afterDraft, setAfterDraft] = useState(after);
  // Number inputs change on every keystroke; debounce them so typing "200"
  // does not fire a context request for "2", "20" and "200".
  const [appliedBefore, setAppliedBefore] = useState(before);
  const [appliedAfter, setAppliedAfter] = useState(after);

  useEffect(() => {
    const timer = setTimeout(() => setAppliedBefore(beforeDraft), 300);
    return () => clearTimeout(timer);
  }, [beforeDraft]);

  useEffect(() => {
    const timer = setTimeout(() => setAppliedAfter(afterDraft), 300);
    return () => clearTimeout(timer);
  }, [afterDraft]);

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
  if (!id) return null;

  const close = (): void => {
    const next = new URLSearchParams(searchParams);
    for (const key of CONTEXT_PARAMS) next.delete(key);
    navigate(`/logs?${next.toString()}`);
  };

  const openInSearch = (log: LogRecord): void => {
    const next = logQueryToSearch({
      from_ms: state.from_ms,
      to_ms: state.to_ms,
      services: state.services,
      instance: '',
      level_min: 'DEBUG',
      q: '',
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

  const items = query.data?.items ?? [];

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
            <p className="muted small mono">{id}</p>
          </div>
          <button type="button" className="icon-button" aria-label={t('Close drawer')} onClick={close}>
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
            <option value="trace">{t('Same trace')}</option>
          </select>
          <label className="field-label" htmlFor="context-before">
            {t('Before')}
          </label>
          <input
            id="context-before"
            className="input input-narrow"
            type="number"
            min={0}
            max={200}
            value={beforeDraft}
            onChange={(event) => setBeforeDraft(Number(event.target.value) || 0)}
          />
          <label className="field-label" htmlFor="context-after">
            {t('After')}
          </label>
          <input
            id="context-after"
            className="input input-narrow"
            type="number"
            min={0}
            max={200}
            value={afterDraft}
            onChange={(event) => setAfterDraft(Number(event.target.value) || 0)}
          />
          <span className="muted small">{t('±5 minutes window')}</span>
        </div>

        {query.isLoading ? <LoadingState /> : null}
        {query.error ? <ApiErrorPanel error={query.error} onRetry={() => void query.refetch()} /> : null}
        {query.data && items.length === 0 ? <EmptyState title={t('No surrounding logs')} /> : null}

        {items.length > 0 ? (
          <ul className="context-list">
            {items.map((log) => (
              <li
                key={log.id}
                className={`context-row ${log.id === query.data?.anchor_id ? 'anchor' : ''}`}
              >
                <span className="log-col-time" title={formatUtcTime(log.ts_us)}>
                  {formatLocalTime(log.ts_us)}
                </span>
                <LevelChip level={log.level} />
                <span className="context-instance mono">{log.instance}</span>
                <span className="context-msg" title={log.msg}>
                  {log.msg}
                </span>
                {log.id === query.data?.anchor_id ? (
                  <span className="badge badge-anchor">{t('Anchor')}</span>
                ) : null}
                <button type="button" className="link-button" onClick={() => openInSearch(log)}>
                  {t('Open in log search')}
                </button>
              </li>
            ))}
          </ul>
        ) : null}
      </div>
    </div>
  );
}
