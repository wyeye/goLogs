import { useEffect, useMemo, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { useNavigate, useOutlet, useSearchParams } from 'react-router-dom';
import {
  logSearchParamsFromState,
  useApps,
  useLogs,
  useServiceInstancesFor,
  useServices,
} from '../api/hooks';
import {
  LEVELS,
  defaultLogQuery,
  logQueryToSearch,
  parseLogQuery,
} from '../api/params';
import type { LogRecord } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { CollapsibleFilters } from '../components/CollapsibleFilters';
import { CopyButton } from '../components/CopyButton';
import { ActionButton, Field, SelectField } from '../components/Form';
import { KeywordHelp } from '../components/KeywordHelp';
import { LogTable } from '../components/LogTable';
import { MultiSelect } from '../components/MultiSelect';
import { LoadingState } from '../components/States';
import { StatsStrip, WarningsBanners } from '../components/StatsStrip';
import { TimeRangePicker, type TimeRangeValue } from '../components/TimeRangePicker';
import { t } from '../i18n';
import {
  addSavedQuery,
  readSavedQueries,
  removeSavedQuery,
  savedQuerySearch,
  type SavedLogQuery,
} from '../lib/savedQueries';
import type { QuickRange } from '../lib/time';
import { traceHref } from '../lib/traceWindow';

/** Log search page: URL holds filters + absolute window (docs/api.md §7). */
export function LogsPage(): JSX.Element {
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();
  const outlet = useOutlet();

  const state = useMemo(() => parseLogQuery(searchParams), [searchParams]);
  const params = useMemo(() => logSearchParamsFromState(state), [state]);
  const logsQuery = useLogs(params);
  const appId = state.app_id ?? '';
  const servicesQuery = useServices(state.from_ms, state.to_ms, { appId });
  const appsQuery = useApps();
  // Instance names are random Kubernetes pod names: never ask the user to type
  // them, list the exact identities the selected services reported.
  const instanceCatalog = useServiceInstancesFor(state.services);

  const [activeQuick, setActiveQuick] = useState<QuickRange | null>(null);
  const [keywordDraft, setKeywordDraft] = useState(state.q);
  const [traceDraft, setTraceDraft] = useState(state.trace_id);
  useEffect(() => setKeywordDraft(state.q), [state.q]);
  useEffect(() => setTraceDraft(state.trace_id), [state.trace_id]);

  const updateSearch = (mutate: (next: URLSearchParams) => void): void => {
    const next = new URLSearchParams(searchParams);
    mutate(next);
    next.delete('cursor');
    next.delete('focus');
    setSearchParams(next);
  };

  const applyWindow = (
    { fromMs, toMs }: TimeRangeValue,
    meta: { quick?: QuickRange },
  ): void => {
    setActiveQuick(meta.quick ?? null);
    updateSearch((next) => {
      next.set('from', String(Math.round(fromMs)));
      next.set('to', String(Math.round(toMs)));
      next.delete('cursor');
      next.delete('focus');
    });
  };

  const applyApp = (appId: string): void => {
    updateSearch((next) => {
      if (appId) next.set('app_id', appId);
      else next.delete('app_id');
      // Selected services and instances may not belong to the new application.
      next.delete('service');
      next.delete('instance');
    });
  };

  const applyServices = (services: string[]): void => {
    // An instance identity belongs to one service; drop the instance filter
    // when its owner is no longer selected (otherwise every query is empty).
    const owner = state.instance
      ? instanceCatalog.items.find((item) => item.name === state.instance)?.service
      : '';
    updateSearch((next) => {
      next.delete('service');
      for (const service of services) next.append('service', service);
      if (owner && !services.includes(owner)) next.delete('instance');
    });
  };

  const submitFilters = (event: FormEvent): void => {
    event.preventDefault();
    updateSearch((next) => {
      const q = keywordDraft.trim();
      if (q) next.set('q', q);
      else next.delete('q');
      const traceId = traceDraft.trim();
      if (traceId) next.set('trace_id', traceId);
      else {
        // span_id is only valid together with trace_id (api.md §3.1).
        next.delete('trace_id');
        next.delete('span_id');
      }
    });
  };

  const resetFilters = (): void => {
    setActiveQuick(null);
    setSearchParams(logQueryToSearch(defaultLogQuery()));
  };

  const appOptions = useMemo(() => {
    const items = (appsQuery.data?.items ?? []).map((app) => ({ value: app.id, label: app.name }));
    // Keep an app id from the URL that is not (yet) in the list so it round-trips.
    if (appId && !items.some((item) => item.value === appId)) {
      items.push({ value: appId, label: `#${appId}` });
    }
    return [{ value: '', label: t('All applications') }, ...items];
  }, [appsQuery.data, appId]);

  const serviceOptions = useMemo(() => {
    const names = new Set((servicesQuery.data?.items ?? []).map((item) => item.name));
    for (const service of state.services) names.add(service);
    return [...names].sort().map((name) => ({ value: name, label: name }));
  }, [servicesQuery.data, state.services]);

  const instanceOptions = useMemo(() => {
    const windowStartUs = state.from_ms * 1000;
    const options = instanceCatalog.items
      .filter((item) => item.last_seen_us >= windowStartUs)
      .map((item) => ({
        value: item.name,
        label:
          state.services.length > 1 && item.service
            ? `${item.name} · ${item.service}`
            : item.name,
      }));
    // A saved/share URL can pin an instance that has not reported in this
    // window (or belongs to a service that is no longer selected).
    if (state.instance && !options.some((option) => option.value === state.instance)) {
      options.unshift({
        value: state.instance,
        label: `${state.instance} · ${t('current filter')}`,
      });
    }
    return [{ value: '', label: t('All instances') }, ...options];
  }, [instanceCatalog.items, state.from_ms, state.instance, state.services.length]);

  const instanceHint =
    state.services.length === 0
      ? t('Select a service to list its recent instances.')
      : instanceCatalog.isLoading
        ? t('Loading instances...')
        : instanceOptions.length <= 1
          ? t('No instances reported in this window.')
          : undefined;

  const applyInstance = (value: string): void => {
    updateSearch((next) => {
      if (value) next.set('instance', value);
      else next.delete('instance');
    });
  };

  const [savedQueries, setSavedQueries] = useState<SavedLogQuery[]>(() => readSavedQueries());
  const [savedName, setSavedName] = useState('');
  const [savedSelection, setSavedSelection] = useState('');
  const [saveOpen, setSaveOpen] = useState(false);
  const [savedError, setSavedError] = useState<string | null>(null);
  const [savedNotice, setSavedNotice] = useState<string | null>(null);

  const activeFilterCount =
    (state.app_id ? 1 : 0) +
    (state.services.length > 0 ? 1 : 0) +
    (state.level_min !== 'DEBUG' ? 1 : 0) +
    (state.q ? 1 : 0) +
    (state.trace_id ? 1 : 0) +
    (state.span_id ? 1 : 0) +
    (state.instance ? 1 : 0) +
    (state.order !== 'desc' ? 1 : 0);

  const saveCurrentQuery = (): void => {
    const name = savedName.trim();
    if (!name) {
      setSavedError(t('Query name is required'));
      return;
    }
    const next = addSavedQuery({
      name,
      filters: {
        app_id: state.app_id ?? '',
        services: state.services,
        instance: state.instance,
        level_min: state.level_min,
        q: state.q,
        trace_id: state.trace_id,
        span_id: state.span_id,
        order: state.order,
      },
      window: activeQuick
        ? { kind: 'relative', quick: activeQuick }
        : { kind: 'absolute', from_ms: state.from_ms, to_ms: state.to_ms },
    });
    setSavedQueries(next);
    setSavedName('');
    setSaveOpen(false);
    setSavedError(null);
    setSavedNotice(t('Query saved'));
  };

  const applySavedQuery = (id: string): void => {
    const entry = savedQueries.find((item) => item.id === id);
    if (!entry) return;
    setSearchParams(savedQuerySearch(entry));
    setActiveQuick(entry.window.kind === 'relative' ? entry.window.quick : null);
    setKeywordDraft(entry.filters.q);
    setTraceDraft(entry.filters.trace_id);
    setSavedNotice(null);
  };

  const deleteSavedQuery = (id: string): void => {
    setSavedQueries(removeSavedQuery(id));
    setSavedSelection((current) => (current === id ? '' : current));
    setSavedNotice(null);
  };

  const shareUrl = typeof window === 'undefined' ? '' : window.location.href;

  const pages = logsQuery.data?.pages ?? [];
  const items = pages.flatMap((page) => page.items);
  const lastPage = pages[pages.length - 1];
  const stats = lastPage?.stats;
  // Merge warnings from every loaded page: a later page may omit
  // window_clamped/recent_gap that still applies to the whole query.
  const warnings = [...new Set(pages.flatMap((page) => page.warnings ?? []))];
  const recentGap = lastPage?.recent_gap ?? pages.find((page) => page.recent_gap)?.recent_gap;
  const focusId = searchParams.get('focus');

  const endRef = useRef<HTMLDivElement | null>(null);
  const { hasNextPage, isFetchingNextPage, fetchNextPage } = logsQuery;
  // Keep the "a page is in flight" flag in a ref: the observer must not be torn
  // down and re-created after every page (its immediate intersection would
  // fetch the next page before the user ever scrolls).
  const fetchingNextRef = useRef(isFetchingNextPage);
  useEffect(() => {
    fetchingNextRef.current = isFetchingNextPage;
  }, [isFetchingNextPage]);
  const fetchNextPageRef = useRef(fetchNextPage);
  useEffect(() => {
    fetchNextPageRef.current = fetchNextPage;
  }, [fetchNextPage]);

  useEffect(() => {
    const element = endRef.current;
    if (!element || !hasNextPage) return;
    if (typeof IntersectionObserver === 'undefined') return;
    const scrollRoot = element.closest('[data-testid="log-table-scroll"]');
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting) && !fetchingNextRef.current) {
          void fetchNextPageRef.current();
        }
      },
      { root: scrollRoot instanceof Element ? scrollRoot : null, rootMargin: '240px' },
    );
    observer.observe(element);
    return () => observer.disconnect();
  }, [hasNextPage]);

  const onTraceClick = (log: LogRecord): void => {
    if (log.trace_id) navigate(traceHref(log.trace_id, log.ts_us));
  };

  const onContextClick = (log: LogRecord): void => {
    const next = new URLSearchParams(searchParams);
    next.set('hint_service', log.service);
    next.set('hint_ts_us', String(log.ts_us));
    next.set('scope', 'instance');
    next.delete('cursor');
    navigate(`/logs/${encodeURIComponent(log.id)}/context?${next.toString()}`);
  };

  return (
    <div className="page logs-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Log search')}</h1>
        </div>
        <TimeRangePicker fromMs={state.from_ms} toMs={state.to_ms} onApply={applyWindow} />
      </header>

      <CollapsibleFilters activeCount={activeFilterCount} onSubmit={submitFilters}>
        <SelectField
          label={t('Application')}
          value={appId}
          options={appOptions}
          onChange={applyApp}
        />
        <MultiSelect
          label={t('Services filter')}
          options={serviceOptions}
          selected={state.services}
          onChange={applyServices}
          placeholder={t('All services')}
        />
        <SelectField
          label={t('Instance')}
          value={state.instance}
          options={instanceOptions}
          onChange={applyInstance}
          hint={instanceHint}
          title={t('Kubernetes pod names are random; pick an instance reported in this window.')}
        />
        <SelectField
          label={t('Min level')}
          value={state.level_min}
          options={LEVELS.map((level) => ({ value: level, label: level }))}
          onChange={(level) =>
            updateSearch((next) => {
              if (level === 'DEBUG') next.delete('level_min');
              else next.set('level_min', level);
            })
          }
        />
        <Field label={t('Keyword')} htmlFor="log-q">
          <div className="input-with-help">
            <input
              id="log-q"
              className="input"
              type="text"
              value={keywordDraft}
              onChange={(event) => setKeywordDraft(event.target.value)}
              placeholder={t('timeout order')}
              autoComplete="off"
            />
            <KeywordHelp />
          </div>
        </Field>
        <Field label={t('Trace ID')} htmlFor="log-trace">
          <input
            id="log-trace"
            className="input mono"
            type="text"
            value={traceDraft}
            onChange={(event) => setTraceDraft(event.target.value)}
            placeholder="4bf92f3577b34da6a3ce929d0e0e4736"
            autoComplete="off"
          />
        </Field>
        <SelectField
          label={t('Order')}
          value={state.order}
          options={[
            { value: 'desc', label: t('Newest first') },
            { value: 'asc', label: t('Oldest first') },
          ]}
          onChange={(order) =>
            updateSearch((next) => {
              if (order === 'desc') next.delete('order');
              else next.set('order', order);
            })
          }
        />
        <div className="filter-actions">
          <ActionButton type="submit" variant="primary">
            {t('Search')}
          </ActionButton>
          <ActionButton type="button" variant="ghost" onClick={resetFilters}>
            {t('Reset filters')}
          </ActionButton>
        </div>
      </CollapsibleFilters>

      <div className="query-tools" role="group" aria-label={t('Saved queries')}>
        <label className="sr-only" htmlFor="saved-query-select">
          {t('Saved queries')}
        </label>
        <select
          id="saved-query-select"
          className="select select-compact"
          value={savedSelection}
          onChange={(event) => setSavedSelection(event.target.value)}
        >
          <option value="">
            {savedQueries.length === 0 ? t('No saved queries') : t('Saved queries')}
          </option>
          {savedQueries.map((entry) => (
            <option key={entry.id} value={entry.id}>
              {entry.name}
            </option>
          ))}
        </select>
        <ActionButton
          variant="secondary"
          onClick={() => applySavedQuery(savedSelection)}
          disabled={!savedSelection}
        >
          {t('Apply')}
        </ActionButton>
        <ActionButton
          variant="ghost"
          onClick={() => deleteSavedQuery(savedSelection)}
          disabled={!savedSelection}
        >
          {t('Delete')}
        </ActionButton>
        <ActionButton
          variant="secondary"
          onClick={() => {
            setSaveOpen((current) => !current);
            setSavedError(null);
            setSavedNotice(null);
          }}
        >
          {t('Save current query')}
        </ActionButton>
        <CopyButton value={shareUrl} label={t('Copy link')} />
        {saveOpen ? (
          <form
            className="saved-query-form"
            onSubmit={(event) => {
              event.preventDefault();
              saveCurrentQuery();
            }}
          >
            <input
              className="input"
              type="text"
              value={savedName}
              onChange={(event) => setSavedName(event.target.value)}
              placeholder={t('Query name')}
              aria-label={t('Query name')}
              autoComplete="off"
              maxLength={60}
            />
            <ActionButton type="submit" variant="primary">
              {t('Save')}
            </ActionButton>
            <ActionButton
              type="button"
              variant="ghost"
              onClick={() => {
                setSaveOpen(false);
                setSavedError(null);
              }}
            >
              {t('Cancel')}
            </ActionButton>
          </form>
        ) : null}
        {savedError ? (
          <p className="inline-error" role="alert">
            {savedError}
          </p>
        ) : null}
        {savedNotice ? (
          <p className="inline-success" role="status">
            {savedNotice}
          </p>
        ) : null}
      </div>

      <WarningsBanners warnings={warnings} recentGap={recentGap} />
      <StatsStrip stats={stats} />

      {logsQuery.isLoading ? <LoadingState /> : null}
      {logsQuery.error ? (
        <ApiErrorPanel
          error={logsQuery.error}
          onRetry={() =>
            logsQuery.isFetchNextPageError
              ? void logsQuery.fetchNextPage()
              : void logsQuery.refetch()
          }
        />
      ) : null}

      {logsQuery.data ? (
        <>
          <div className="results-header">
            <span className="muted">
              {t('{count} results', { count: items.length })}
              {logsQuery.hasNextPage ? ' +' : ''}
            </span>
            <span className="muted small">{t('Click a row to expand fields and stack trace.')}</span>
          </div>
          <LogTable
            items={items}
            onTraceClick={onTraceClick}
            onContextClick={onContextClick}
            focusId={focusId}
            endRef={endRef}
            highlightQuery={state.q}
          />
          <div className="load-more">
            {logsQuery.hasNextPage ? (
              <ActionButton
                variant="secondary"
                disabled={logsQuery.isFetchingNextPage}
                onClick={() => void logsQuery.fetchNextPage()}
              >
                {logsQuery.isFetchingNextPage ? t('Loading more...') : t('Load more')}
              </ActionButton>
            ) : items.length > 0 ? (
              <span className="muted small">{t('No more results')}</span>
            ) : null}
          </div>
        </>
      ) : null}

      {outlet}
    </div>
  );
}
