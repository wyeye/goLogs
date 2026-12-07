import { useMemo } from 'react';
import type { TraceDetail, TraceServiceStat } from '../api/types';
import { t } from '../i18n';
import { formatDurationUs } from '../lib/time';
import { serviceColor } from '../lib/waterfall';

export interface ServiceLegendProps {
  trace: TraceDetail;
  /** Currently highlighted service, or null for no highlighting. */
  highlightService: string | null;
  onToggleService: (service: string) => void;
}

/** Derive per-service stats from spans when the server omits `service_stats`. */
export function deriveServiceStats(trace: TraceDetail): TraceServiceStat[] {
  const byService = new Map<string, TraceServiceStat & { firstStartUs: number }>();
  for (const span of trace.spans) {
    const stat = byService.get(span.service) ?? {
      service: span.service,
      span_count: 0,
      error_count: 0,
      busy_us: 0,
      firstStartUs: span.start_us,
    };
    stat.span_count += 1;
    if (span.status === 'ERROR') stat.error_count += 1;
    stat.busy_us += span.self_us;
    stat.firstStartUs = Math.min(stat.firstStartUs, span.start_us);
    byService.set(span.service, stat);
  }
  return [...byService.values()]
    .sort((a, b) => a.firstStartUs - b.firstStartUs || a.service.localeCompare(b.service))
    .map(({ firstStartUs: _firstStartUs, ...stat }) => stat);
}

/**
 * Service legend above the waterfall: one toggle button per service showing
 * swatch, span/error counts and busy time/share. Clicking toggles highlighting
 * (dimming every other service's spans in the waterfall).
 */
export function ServiceLegend({
  trace,
  highlightService,
  onToggleService,
}: ServiceLegendProps): JSX.Element | null {
  const stats = useMemo(
    () =>
      trace.service_stats && trace.service_stats.length > 0
        ? trace.service_stats
        : deriveServiceStats(trace),
    [trace],
  );
  if (stats.length === 0) return null;
  const totalUs = Math.max(1, trace.duration_us);

  return (
    <section className="service-legend" aria-label={t('Service legend')}>
      <div className="service-legend-head">
        <h3>{t('Services')}</h3>
        <span className="muted small">
          {t('Click a service to highlight its spans; click again to clear.')}
        </span>
      </div>
      <ul className="service-legend-items">
        {stats.map((stat) => {
          const active = highlightService === stat.service;
          const share = Math.round((stat.busy_us / totalUs) * 100);
          return (
            <li key={stat.service}>
              <button
                type="button"
                className={`legend-item ${active ? 'is-active' : ''}`}
                aria-pressed={active}
                title={t('Highlight service {service}', { service: stat.service })}
                onClick={() => onToggleService(stat.service)}
              >
                <span
                  className="legend-swatch"
                  style={{ backgroundColor: serviceColor(stat.service) }}
                  aria-hidden="true"
                />
                <span className="legend-service mono">{stat.service}</span>
                <span className="legend-meta">{t('{count} spans', { count: stat.span_count })}</span>
                {stat.error_count > 0 ? (
                  <span className="legend-errors">
                    {t('{count} errors', { count: stat.error_count })}
                  </span>
                ) : null}
                <span className="legend-busy">
                  {t('Busy {busy} · {share}%', {
                    busy: formatDurationUs(stat.busy_us),
                    share,
                  })}
                </span>
              </button>
            </li>
          );
        })}
      </ul>
    </section>
  );
}
