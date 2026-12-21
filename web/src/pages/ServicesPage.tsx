import { Fragment, useMemo, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useServiceInstances, useServices, useStatsOverview } from '../api/hooks';
import type { ServiceSummary, StatsPoint } from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { WarningsBanners } from '../components/StatsStrip';
import { EmptyState, LoadingState } from '../components/States';
import { TimeRangePicker } from '../components/TimeRangePicker';
import { t } from '../i18n';
import { chartLabelIndices, niceScale } from '../lib/chart';
import { useElementSize } from '../lib/useElementSize';
import {
  DAY_MS,
  formatCount,
  formatLocalShortDateTime,
  formatLocalTime,
  formatLocalWindowTime,
  formatUtcTime,
} from '../lib/time';

const THIRTY_ONE_DAYS_MS = 31 * DAY_MS;

/** Size used before the container is measured (jsdom, first paint). */
const FALLBACK_CHART_SIZE = { width: 760, height: 210 };
/** Minimum gap between two x-axis labels, in px. */
const MIN_LABEL_SPACING = 70;
const MAX_LABELS = 6;

/**
 * Hand-rolled SVG bar chart: hourly log volume with an error overlay, nice
 * y-axis ticks, ~6 time labels and a hover/focus tooltip per bucket.
 */
export function VolumeChart({ series }: { series: StatsPoint[] }): JSX.Element {
  const [active, setActive] = useState<number | null>(null);
  const wrapRef = useRef<HTMLDivElement>(null);
  const measured = useElementSize(wrapRef, FALLBACK_CHART_SIZE);

  if (series.length === 0) return <p className="muted small">{t('No data')}</p>;

  // The viewBox matches the measured box exactly (1:1), so the SVG fills the
  // whole card instead of being letterboxed/centred by preserveAspectRatio.
  const chartWidth = Math.max(240, measured.width);
  const chartHeight = Math.max(120, measured.height);
  const pad =
    chartWidth < 480
      ? { left: 46, right: 10, top: 12, bottom: 26 }
      : { left: 58, right: 16, top: 14, bottom: 28 };
  const scale = niceScale(Math.max(0, ...series.map((point) => point.log_count)), 3);
  const plotWidth = Math.max(40, chartWidth - pad.left - pad.right);
  const plotHeight = Math.max(40, chartHeight - pad.top - pad.bottom);
  const slot = plotWidth / series.length;
  const barWidth = Math.max(1, Math.min(30, slot - 2));
  const yFor = (value: number): number =>
    pad.top + plotHeight - (Math.max(0, value) / scale.max) * plotHeight;
  const maxLabels = Math.max(
    2,
    Math.min(MAX_LABELS, Math.floor(plotWidth / MIN_LABEL_SPACING)),
  );
  const labelIndices = chartLabelIndices(series.length, maxLabels);
  const bucketText = (point: StatsPoint): string => {
    const parts = [
      formatLocalWindowTime(point.ts_us),
      `${t('Log count')}: ${formatCount(point.log_count)}`,
      `${t('Error count')}: ${formatCount(point.error_count)}`,
    ];
    if (typeof point.warn_count === 'number') {
      parts.push(`${t('Warn count')}: ${formatCount(point.warn_count)}`);
    }
    return parts.join(' · ');
  };

  const activePoint = active === null ? undefined : series[active];
  const tooltipWidth = Math.min(230, Math.max(140, chartWidth - 8));
  const tooltipX =
    active === null
      ? 0
      : Math.min(
          chartWidth - tooltipWidth - 4,
          Math.max(4, pad.left + active * slot + slot / 2 - tooltipWidth / 2),
        );

  return (
    <div className="volume-chart-wrap" ref={wrapRef}>
      <svg
        className="volume-chart"
        viewBox={`0 0 ${chartWidth} ${chartHeight}`}
        role="img"
        aria-label={t('Hourly log volume and errors')}
      >
        {scale.ticks.map((tick) => (
          <g key={`tick-${tick}`}>
            <line
              x1={pad.left}
              y1={yFor(tick)}
              x2={chartWidth - pad.right}
              y2={yFor(tick)}
              className="chart-grid"
            />
            <text
              x={pad.left - 8}
              y={yFor(tick) + 3.5}
              textAnchor="end"
              className="chart-tick-label"
            >
              {formatCount(tick)}
            </text>
          </g>
        ))}
        {labelIndices.map((index) => {
          const point = series[index];
          if (!point) return null;
          return (
            <text
              key={`label-${point.ts_us}`}
              x={pad.left + index * slot + slot / 2}
              y={chartHeight - 8}
              textAnchor={index === 0 ? 'start' : index === series.length - 1 ? 'end' : 'middle'}
              className="chart-tick-label"
            >
              {formatLocalShortDateTime(point.ts_us)}
            </text>
          );
        })}
        {series.map((point, index) => {
          const logHeight = Math.max(0, (point.log_count / scale.max) * plotHeight);
          const errorHeight = Math.max(0, (point.error_count / scale.max) * plotHeight);
          const x = pad.left + index * slot + (slot - barWidth) / 2;
          const text = bucketText(point);
          return (
            <g key={point.ts_us}>
              <rect
                className={`volume-bar ${active === index ? 'active' : ''}`}
                x={x}
                y={yFor(point.log_count)}
                width={barWidth}
                height={logHeight}
              />
              {point.error_count > 0 ? (
                <rect
                  className="error-bar"
                  x={x}
                  y={yFor(point.error_count)}
                  width={barWidth}
                  height={Math.max(1, errorHeight)}
                />
              ) : null}
              <rect
                className={`chart-hit ${active === index ? 'active' : ''}`}
                x={pad.left + index * slot}
                y={pad.top}
                width={slot}
                height={plotHeight}
                tabIndex={0}
                role="img"
                aria-label={text}
                onPointerEnter={() => setActive(index)}
                onPointerLeave={() => setActive(null)}
                onFocus={() => setActive(index)}
                onBlur={() => setActive((current) => (current === index ? null : current))}
              />
            </g>
          );
        })}
        <line
          x1={pad.left}
          y1={pad.top + plotHeight}
          x2={chartWidth - pad.right}
          y2={pad.top + plotHeight}
          className="chart-axis"
        />
        {activePoint && active !== null ? (
          <g
            className="chart-tooltip"
            transform={`translate(${tooltipX}, ${pad.top + 4})`}
            aria-hidden="true"
          >
            <rect width={tooltipWidth} height={70} rx={5} />
            <text x={10} y={19}>{formatLocalWindowTime(activePoint.ts_us)}</text>
            <text x={10} y={37}>
              {t('Log count')}: {formatCount(activePoint.log_count)}
            </text>
            <text x={10} y={53}>
              {t('Error count')}: {formatCount(activePoint.error_count)}
            </text>
            {typeof activePoint.warn_count === 'number' ? (
              <text x={10} y={66}>
                {t('Warn count')}: {formatCount(activePoint.warn_count)}
              </text>
            ) : null}
          </g>
        ) : null}
      </svg>
    </div>
  );
}

function ServiceInstances({
  service,
  fromMs,
  onOpenInstance,
}: {
  service: string;
  fromMs: number;
  onOpenInstance: (service: string, instance: string) => void;
}): JSX.Element {
  const instances = useServiceInstances(service);
  if (instances.isLoading) return <LoadingState />;
  if (instances.error) return <ApiErrorPanel error={instances.error} />;
  const items = instances.data?.items ?? [];
  if (items.length === 0) return <p className="muted small">{t('No instances')}</p>;
  return (
    <>
      <p className="muted small">{t('Instances are ordered by last report; historical identities stay listed but are not counted as active.')}</p>
      <table className="data-table instance-table">
        <thead>
          <tr>
            <th scope="col">{t('Instance')}</th>
            <th scope="col">{t('Status')}</th>
            <th scope="col">{t('Version')}</th>
            <th scope="col">{t('Language')}</th>
            <th scope="col">{t('SDK')}</th>
            <th scope="col">{t('Last seen')}</th>
            <th scope="col">{t('Log count')}</th>
          </tr>
        </thead>
        <tbody>
          {items.map((instance) => {
            // last_seen_us is epoch microseconds; fromMs is epoch milliseconds.
            const active = instance.last_seen_us >= fromMs * 1000;
            return (
              <tr key={instance.name} className={active ? '' : 'is-stale'}>
                <td className="mono">
                  <button
                    type="button"
                    className="link-button instance-link"
                    title={t('Open logs of instance {instance}', { instance: instance.name })}
                    onClick={() => onOpenInstance(service, instance.name)}
                  >
                    {instance.name}
                  </button>
                </td>
                <td>
                  <span className={active ? 'badge badge-ok' : 'badge'}>
                    {active ? t('Active now') : t('Historical')}
                  </span>
                </td>
                <td>{instance.version}</td>
                <td>{instance.lang}</td>
                <td className="mono">{instance.sdk}</td>
                <td title={formatUtcTime(instance.last_seen_us)}>
                  {formatLocalTime(instance.last_seen_us)}
                </td>
                <td>{formatCount(instance.log_count)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </>
  );
}

/** Service overview page: usage table + stats/overview chart. */
export function ServicesPage(): JSX.Element {
  const [searchParams, setSearchParams] = useSearchParams();
  const navigate = useNavigate();
  const [expandedService, setExpandedService] = useState<string | null>(null);
  const [chartService, setChartService] = useState('');

  // The default window is computed once per mount. Calling Date.now() during
  // render would produce a new React Query key on every render and turn the
  // page into a request storm when the URL has no explicit window.
  const [defaultWindow] = useState(() => ({ fromMs: Date.now() - DAY_MS, toMs: Date.now() }));
  const fromMs = Number(searchParams.get('from')) || defaultWindow.fromMs;
  const toMs = Number(searchParams.get('to')) || defaultWindow.toMs;
  const valid = Number.isFinite(fromMs) && Number.isFinite(toMs) && fromMs < toMs;
  const queryFromMs = valid ? fromMs : defaultWindow.fromMs;
  const queryToMs = valid ? toMs : defaultWindow.toMs;
  const servicesQuery = useServices(queryFromMs, queryToMs);
  const statsQuery = useStatsOverview(queryFromMs, queryToMs, chartService || undefined, {
    enabled: valid,
  });

  const items: ServiceSummary[] = useMemo(() => servicesQuery.data?.items ?? [], [servicesQuery.data]);
  const selected = items.find((item) => item.name === expandedService) ?? null;
  const warnings = [
    ...new Set([
      ...(servicesQuery.data?.warnings ?? []),
      ...(statsQuery.data?.warnings ?? []),
    ]),
  ];

  const applyWindow = ({ fromMs: nextFrom, toMs: nextTo }: { fromMs: number; toMs: number }): void => {
    const next = new URLSearchParams(searchParams);
    next.set('from', String(Math.round(nextFrom)));
    next.set('to', String(Math.round(nextTo)));
    setSearchParams(next);
  };

  const openLogs = (service: string): void => {
    const next = new URLSearchParams({
      from: String(Math.round(fromMs)),
      to: String(Math.round(toMs)),
      service,
    });
    navigate(`/logs?${next.toString()}`);
  };

  const openInstanceLogs = (service: string, instance: string): void => {
    const next = new URLSearchParams({
      from: String(Math.round(fromMs)),
      to: String(Math.round(toMs)),
      service,
      instance,
    });
    navigate(`/logs?${next.toString()}`);
  };

  return (
    <div className="page services-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Service overview')}</h1>
          <p className="page-subtitle">{t('Showing {hours} hourly buckets', { hours: Math.max(1, Math.round((toMs - fromMs) / 3_600_000)) })}</p>
        </div>
        <TimeRangePicker
          fromMs={fromMs}
          toMs={toMs}
          onApply={applyWindow}
          maxWindowMs={THIRTY_ONE_DAYS_MS}
        />
      </header>

      <WarningsBanners warnings={warnings} />

      {servicesQuery.isLoading ? <LoadingState /> : null}
      {servicesQuery.error ? (
        <ApiErrorPanel error={servicesQuery.error} onRetry={() => void servicesQuery.refetch()} />
      ) : null}

      {servicesQuery.data ? (
        items.length === 0 ? (
          <EmptyState title={t('No services reported in this window')} />
        ) : (
          <>
            <section className="card">
              <header className="card-header">
                <h2 className="card-title">{t('Log volume')}</h2>
                <div className="card-actions">
                  <label className="field-label" htmlFor="chart-service">
                    {t('Service')}
                  </label>
                  <select
                    id="chart-service"
                    className="select"
                    value={chartService}
                    onChange={(event) => setChartService(event.target.value)}
                  >
                    <option value="">{t('All services')}</option>
                    {items.map((item) => (
                      <option key={item.name} value={item.name}>
                        {item.name}
                      </option>
                    ))}
                  </select>
                </div>
              </header>
              {statsQuery.isLoading ? <LoadingState /> : null}
              {statsQuery.error ? <ApiErrorPanel error={statsQuery.error} /> : null}
              {statsQuery.data ? <VolumeChart series={statsQuery.data.series} /> : null}
              <p className="muted small">{t('Bars: log volume, red overlay: errors')}</p>
            </section>

            <div className="table-wrap">
              <table className="data-table services-table">
                <thead>
                  <tr>
                    <th scope="col">{t('Service')}</th>
                    <th scope="col">{t('Log count')}</th>
                    <th scope="col">{t('Warn count')}</th>
                    <th scope="col">{t('Error count')}</th>
                    <th
                      scope="col"
                      title={t('Active instances seen in this window; historical identities are not counted.')}
                    >
                      {t('Active instances')}
                    </th>
                    <th scope="col">{t('Last seen')}</th>
                    <th scope="col">{t('Language')}</th>
                    <th scope="col" />
                  </tr>
                </thead>
                <tbody>
                  {items.map((service) => (
                    <Fragment key={service.name}>
                      <tr className="clickable-row" onClick={() => openLogs(service.name)}>
                        <td className="mono">{service.name}</td>
                        <td>{formatCount(service.log_count)}</td>
                        <td>{formatCount(service.warn_count)}</td>
                        <td className="error-text">{formatCount(service.error_count)}</td>
                        <td
                          title={t('{active} active in this window · {total} identities ever registered', {
                            active: formatCount(service.active_instance_count ?? service.instance_count),
                            total: formatCount(service.instance_count),
                          })}
                        >
                          {formatCount(service.active_instance_count ?? service.instance_count)}
                          {(service.active_instance_count ?? service.instance_count) !==
                          service.instance_count ? (
                            <span className="muted small">
                              {' / '}
                              {formatCount(service.instance_count)}
                            </span>
                          ) : null}
                        </td>
                        <td title={formatUtcTime(service.last_seen_us)}>
                          {formatLocalTime(service.last_seen_us)}
                        </td>
                        <td>{service.langs.join(', ')}</td>
                        <td>
                          <button
                            type="button"
                            className="link-button"
                            aria-expanded={expandedService === service.name}
                            onClick={(event) => {
                              event.stopPropagation();
                              setExpandedService((current) =>
                                current === service.name ? null : service.name,
                              );
                            }}
                          >
                            {expandedService === service.name ? t('Collapse') : t('Instances')}
                          </button>
                          <button
                            type="button"
                            className="link-button"
                            onClick={(event) => {
                              event.stopPropagation();
                              openLogs(service.name);
                            }}
                          >
                            {t('Open logs of {service}', { service: service.name })} →
                          </button>
                        </td>
                      </tr>
                      {expandedService === service.name ? (
                        <tr className="expanded-row">
                          <td colSpan={8}>
                            <h3 className="section-title">
                              {t('Instances of {service}', { service: service.name })}
                              <span className="muted small section-hint">
                                {t('{active} active in this window · {total} identities ever registered', {
                                  active: formatCount(
                                    service.active_instance_count ?? service.instance_count,
                                  ),
                                  total: formatCount(service.instance_count),
                                })}
                              </span>
                            </h3>
                            {selected ? (
                              <ServiceInstances
                                service={selected.name}
                                fromMs={queryFromMs}
                                onOpenInstance={openInstanceLogs}
                              />
                            ) : null}
                          </td>
                        </tr>
                      ) : null}
                    </Fragment>
                  ))}
                </tbody>
              </table>
              <p className="muted small">
                {t('Counts come from usage_hourly for the selected window.')}
              </p>
              <p className="muted small">
                {t(
                  'Instances: active = reported inside the selected window; total = identities ever registered (Kubernetes pod names change on restart).',
                )}
              </p>
            </div>
          </>
        )
      ) : null}
    </div>
  );
}
