import { useEffect, useMemo, useState } from 'react';
import type { FormEvent } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useApps, useServices, useTraces, type TraceListParams } from '../api/hooks';
import { MAX_TRACE_MIN_DURATION_MS, parseTracesQuery } from '../api/params';
import type { SpanStatus, TraceSummary } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { CollapsibleFilters } from '../components/CollapsibleFilters';
import { ActionButton, Field, SelectField } from '../components/Form';
import { MultiSelect } from '../components/MultiSelect';
import { EmptyState, LoadingState } from '../components/States';
import { WarningsBanners } from '../components/StatsStrip';
import { TimeRangePicker } from '../components/TimeRangePicker';
import { t } from '../i18n';
import { DAY_MS, formatBytes, formatCount, formatDurationUs, formatLocalTime, formatUtcTime } from '../lib/time';
import { traceHref } from '../lib/traceWindow';

const SEVEN_DAYS_MS = 7 * DAY_MS;

/** Trace list page: window <= 7d, filters, cursor paging, row -> detail. */
export function TracesPage(): JSX.Element {
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();
  const state = useMemo(() => parseTracesQuery(searchParams), [searchParams]);
  const [nameDraft, setNameDraft] = useState(state.name);
  const [minDurationDraft, setMinDurationDraft] = useState(
    state.min_duration_ms > 0 ? String(state.min_duration_ms) : '',
  );
  const [minDurationError, setMinDurationError] = useState<string | null>(null);
  useEffect(() => setNameDraft(state.name), [state.name]);
  useEffect(() => {
    setMinDurationDraft(state.min_duration_ms > 0 ? String(state.min_duration_ms) : '');
    setMinDurationError(null);
  }, [state.min_duration_ms]);

  const params: TraceListParams = {
    from_ms: state.from_ms,
    to_ms: state.to_ms,
    app_id: state.app_id || undefined,
    service: state.service || undefined,
    involved_services: state.involved_services.length > 0 ? state.involved_services : undefined,
    name: state.name || undefined,
    status: (state.status || undefined) as SpanStatus | undefined,
    min_duration_ms: state.min_duration_ms || undefined,
    sort: state.sort,
  };
  const tracesQuery = useTraces(params);
  const servicesQuery = useServices(state.from_ms, state.to_ms, { appId: state.app_id });
  const appsQuery = useApps();

  const appOptions = useMemo(() => {
    const items = (appsQuery.data?.items ?? []).map((app) => ({ value: app.id, label: app.name }));
    if (state.app_id && !items.some((item) => item.value === state.app_id)) {
      items.push({ value: state.app_id, label: `#${state.app_id}` });
    }
    return [{ value: '', label: t('All applications') }, ...items];
  }, [appsQuery.data, state.app_id]);

  const serviceOptions = useMemo(
    () => [
      { value: '', label: t('All services') },
      ...(servicesQuery.data?.items ?? []).map((item) => ({ value: item.name, label: item.name })),
    ],
    [servicesQuery.data],
  );

  // Options for the "involved service" multi-select (no empty entry); keep
  // selected names that are missing from the catalog so the URL round-trips.
  const involvedOptions = useMemo(() => {
    const names = new Set((servicesQuery.data?.items ?? []).map((item) => item.name));
    for (const service of state.involved_services) names.add(service);
    return [...names].sort().map((name) => ({ value: name, label: name }));
  }, [servicesQuery.data, state.involved_services]);

  const update = (mutate: (next: URLSearchParams) => void): void => {
    const next = new URLSearchParams(searchParams);
    mutate(next);
    next.delete('cursor');
    setSearchParams(next);
  };

  const applyWindow = ({ fromMs, toMs }: { fromMs: number; toMs: number }): void => {
    update((next) => {
      next.set('from', String(Math.round(fromMs)));
      next.set('to', String(Math.round(toMs)));
      next.delete('cursor');
    });
  };

  const submit = (event: FormEvent): void => {
    event.preventDefault();
    const rawMinDuration = minDurationDraft.trim();
    const minDuration = rawMinDuration === '' ? 0 : Number(rawMinDuration);
    if (
      !Number.isFinite(minDuration) ||
      minDuration < 0 ||
      minDuration > MAX_TRACE_MIN_DURATION_MS
    ) {
      setMinDurationError(
        t('Min duration must be between 0 and {max} ms', {
          max: formatCount(MAX_TRACE_MIN_DURATION_MS),
        }),
      );
      return;
    }
    setMinDurationError(null);
    update((next) => {
      if (nameDraft.trim()) next.set('name', nameDraft.trim());
      else next.delete('name');
      if (minDuration > 0) {
        next.set('min_duration_ms', String(Math.round(minDuration)));
      } else {
        next.delete('min_duration_ms');
      }
    });
  };

  const pages = tracesQuery.data?.pages ?? [];
  const items = pages.flatMap((page) => page.items);
  const lastPage = pages[pages.length - 1];
  const warnings = [...new Set(pages.flatMap((page) => page.warnings ?? []))];
  const activeFilterCount =
    (state.app_id ? 1 : 0) +
    (state.service ? 1 : 0) +
    (state.involved_services.length > 0 ? 1 : 0) +
    (state.name ? 1 : 0) +
    (state.status ? 1 : 0) +
    (state.min_duration_ms > 0 ? 1 : 0) +
    (state.sort !== 'start_desc' ? 1 : 0);

  const applyInvolvedServices = (services: string[]): void => {
    update((next) => {
      next.delete('involved_service');
      for (const service of services) next.append('involved_service', service);
    });
  };

  const showServiceColumns = items.some(
    (trace) => trace.services !== undefined || trace.span_count !== undefined,
  );

  const openTrace = (trace: TraceSummary): void => {
    // The list window is up to 7d but /traces/{id} accepts at most 24h. Open a
    // narrow window around the trace start (same rule as log -> trace).
    navigate(traceHref(trace.trace_id, trace.start_us));
  };

  return (
    <div className="page traces-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Trace list')}</h1>
          <p className="page-subtitle">
            {t('{count} results', { count: items.length })} · {t('Only sampled or errored traces are listed (hot spans).')}
          </p>
        </div>
        <TimeRangePicker
          fromMs={state.from_ms}
          toMs={state.to_ms}
          onApply={applyWindow}
          maxWindowMs={SEVEN_DAYS_MS}
        />
      </header>

      <CollapsibleFilters activeCount={activeFilterCount} onSubmit={submit}>
        <SelectField
          label={t('Application')}
          value={state.app_id}
          options={appOptions}
          onChange={(appId) =>
            update((next) => {
              if (appId) next.set('app_id', appId);
              else next.delete('app_id');
              // The entry service may not belong to the new application.
              next.delete('service');
            })
          }
        />
        <SelectField
          label={t('Entry service')}
          value={state.service}
          options={serviceOptions}
          onChange={(service) =>
            update((next) => {
              if (service) next.set('service', service);
              else next.delete('service');
            })
          }
        />
        <MultiSelect
          label={t('Involved service')}
          options={involvedOptions}
          selected={state.involved_services}
          onChange={applyInvolvedServices}
          placeholder={t('All services')}
        />
        <Field label={t('Trace name prefix')} htmlFor="trace-name">
          <input
            id="trace-name"
            className="input"
            type="text"
            value={nameDraft}
            onChange={(event) => setNameDraft(event.target.value)}
            placeholder="POST /api/v1/orders"
            autoComplete="off"
          />
        </Field>
        <SelectField
          label={t('Status')}
          value={state.status}
          options={[
            { value: '', label: t('Any status') },
            { value: 'ERROR', label: 'ERROR' },
            { value: 'OK', label: 'OK' },
            { value: 'UNSET', label: 'UNSET' },
          ]}
          onChange={(status) =>
            update((next) => {
              if (status) next.set('status', status);
              else next.delete('status');
            })
          }
        />
        <Field label={t('Min duration (ms)')} htmlFor="trace-min-duration">
          <input
            id="trace-min-duration"
            className="input"
            type="number"
            min={0}
            max={MAX_TRACE_MIN_DURATION_MS}
            step={1}
            value={minDurationDraft}
            onChange={(event) => {
              setMinDurationDraft(event.target.value);
              setMinDurationError(null);
            }}
          />
        </Field>
        <SelectField
          label={t('Sort')}
          value={state.sort}
          options={[
            { value: 'start_desc', label: t('Start time (newest first)') },
            { value: 'duration_desc', label: t('Duration (longest first)') },
          ]}
          onChange={(sort) =>
            update((next) => {
              if (sort === 'start_desc') next.delete('sort');
              else next.set('sort', sort);
            })
          }
        />
        <div className="filter-actions">
          <ActionButton type="submit" variant="primary">
            {t('Search')}
          </ActionButton>
        </div>
        {minDurationError ? (
          <p className="inline-error" role="alert">
            {minDurationError}
          </p>
        ) : null}
      </CollapsibleFilters>

      <WarningsBanners warnings={warnings} />

      {tracesQuery.isLoading ? <LoadingState /> : null}
      {tracesQuery.error ? (
        <ApiErrorPanel error={tracesQuery.error} onRetry={() => void tracesQuery.refetch()} />
      ) : null}

      {tracesQuery.data ? (
        items.length === 0 ? (
          <EmptyState title={t('No traces in this window')} hint={t('Try widening the time range or removing filters.')} />
        ) : (
          <div className="table-wrap">
            <table className="data-table trace-table">
              <thead>
                <tr>
                  <th scope="col">{t('Root service')}</th>
                  {showServiceColumns ? (
                    <th scope="col" className="chain-services-cell">
                      {t('Services in trace')}
                    </th>
                  ) : null}
                  <th scope="col">{t('Root name')}</th>
                  <th scope="col">{t('Start time')}</th>
                  <th scope="col">{t('Duration')}</th>
                  {showServiceColumns ? (
                    <th scope="col" className="chain-span-count">
                      {t('Span count')}
                    </th>
                  ) : null}
                  <th scope="col">{t('Status')}</th>
                  <th scope="col">{t('Trace ID')}</th>
                  <th scope="col">
                    <span className="sr-only">{t('Open')}</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {items.map((trace) => (
                  <tr
                    key={trace.trace_id}
                    className="clickable-row"
                    tabIndex={0}
                    onClick={() => openTrace(trace)}
                    onKeyDown={(event) => {
                      if (event.key === 'Enter') openTrace(trace);
                    }}
                  >
                    <td>{trace.root_service}</td>
                    {showServiceColumns ? (
                      <td className="chain-services-cell">
                        {trace.services && trace.services.length > 0 ? (
                          <span
                            className="service-chips"
                            title={trace.services.join(', ')}
                          >
                            {trace.services.slice(0, 3).map((service) => (
                              <span className="service-chip" key={service}>
                                {service}
                              </span>
                            ))}
                            {trace.services.length > 3 ? (
                              <span className="service-chip service-chip-more">
                                +{trace.services.length - 3}
                              </span>
                            ) : null}
                          </span>
                        ) : (
                          <span className="service-chip">{trace.root_service}</span>
                        )}
                      </td>
                    ) : null}
                    <td className="mono">{trace.root_name}</td>
                    <td title={formatUtcTime(trace.start_us)}>{formatLocalTime(trace.start_us)}</td>
                    <td>{formatDurationUs(trace.duration_us)}</td>
                    {showServiceColumns ? (
                      <td className="chain-span-count">
                        {trace.span_count !== undefined ? trace.span_count : '–'}
                      </td>
                    ) : null}
                    <td>
                      <span className={`status-chip status-${trace.status.toLowerCase()}`}>
                        {trace.status}
                      </span>
                      {trace.status !== 'ERROR' && (trace.error_count ?? 0) > 0 ? (
                        <span
                          className="status-chip status-mixed-error"
                          title={t('Root span is OK, but the trace has {count} error spans', {
                            count: trace.error_count ?? 0,
                          })}
                        >
                          {t('Contains errors ({count})', { count: trace.error_count ?? 0 })}
                        </span>
                      ) : null}
                    </td>
                    <td className="mono trace-id-cell" title={trace.trace_id}>
                      <span className="trace-id-text">{trace.trace_id}</span>
                    </td>
                    <td>
                      <button
                        type="button"
                        className="link-button"
                        onClick={(event) => {
                          event.stopPropagation();
                          openTrace(trace);
                        }}
                      >
                        {t('Open')} →
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <div className="table-footer">
              <span className="muted small">
                {t('{count} results', { count: items.length })}
                {tracesQuery.hasNextPage ? ' +' : ''}
              </span>
              {tracesQuery.hasNextPage ? (
                <ActionButton
                  variant="secondary"
                  disabled={tracesQuery.isFetchingNextPage}
                  onClick={() => void tracesQuery.fetchNextPage()}
                >
                  {tracesQuery.isFetchingNextPage ? t('Loading more...') : t('Load more')}
                </ActionButton>
              ) : null}
              {lastPage?.stats ? (
                <span className="muted small">
                  {t('Scanned {segments} segments · {bytes} in {ms} ms', {
                    segments: formatCount(lastPage.stats.scanned_segments ?? 0),
                    bytes:
                      typeof lastPage.stats.scanned_bytes === 'number'
                        ? formatBytes(lastPage.stats.scanned_bytes)
                        : '—',
                    ms: formatCount(lastPage.stats.elapsed_ms),
                  })}
                </span>
              ) : null}
            </div>
          </div>
        )
      ) : null}
    </div>
  );
}
