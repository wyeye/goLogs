import { Link } from 'react-router-dom';
import type { QueryStats, RecentGap, WarningCode } from '../api/types';
import { t } from '../i18n';
import { formatBytes, formatCount, formatLocalWindowTime } from '../lib/time';

const PATH_LABEL: Record<string, string> = {
  hot: 'Path hot',
  cold: 'Path cold',
  mixed: 'Path mixed',
};

const PATH_HINT: Record<string, string> = {
  hot: 'Path hot tooltip',
  cold: 'Path cold tooltip',
  mixed: 'Path mixed tooltip',
};

/** "scanned X segments / Y MB in Z ms" strip shown above search results. */
export function StatsStrip({ stats }: { stats?: QueryStats }): JSX.Element | null {
  if (!stats) return null;
  const pathKey = PATH_LABEL[stats.path] ?? stats.path;
  return (
    <div className="stats-strip" aria-label={t('Path: {path}', { path: t(pathKey) })}>
      <span className={`path-badge path-${stats.path}`} title={t(PATH_HINT[stats.path] ?? pathKey)}>
        {t(pathKey)}
      </span>
      <span>
        {t('Scanned {segments} segments · {bytes} in {ms} ms', {
          segments: formatCount(stats.scanned_segments ?? 0),
          bytes: formatBytes(stats.scanned_bytes ?? 0),
          ms: formatCount(stats.elapsed_ms),
        })}
      </span>
      {typeof stats.pruned_segments === 'number' ? (
        <span className="muted">
          {t('Pruned {count} segments', { count: formatCount(stats.pruned_segments) })}
        </span>
      ) : null}
      {stats.scan_truncated ? <span className="badge badge-warn">{t('Scan truncated')}</span> : null}
      {typeof stats.skipped_segments === 'number' && stats.skipped_segments > 0 ? (
        <span className="badge">{t('Skipped {count} segments', { count: formatCount(stats.skipped_segments) })}</span>
      ) : null}
    </div>
  );
}

/**
 * Warning banners for window_clamped / recent_gap / scan_truncated, plus the
 * informational chips of the additive codes segments_skipped (some S3 segments
 * could not be read and were skipped, the page is incomplete) and
 * spans_truncated (a trace hit the span cap). The UI ignores codes it does not
 * know (docs/api.md §3.1).
 */
export function WarningsBanners({
  warnings,
  recentGap,
}: {
  warnings: WarningCode[];
  recentGap?: RecentGap | null;
}): JSX.Element | null {
  const unique = [...new Set(warnings)];
  const chips = unique.filter((w) => w === 'segments_skipped' || w === 'spans_truncated');
  if (unique.length === 0) return null;
  return (
    <div className="warnings">
      {unique.includes('window_clamped') ? (
        <div className="banner banner-info" role="status">
          {t('Window clamped to retention')}
        </div>
      ) : null}
      {unique.includes('cold_unavailable') ? (
        <div className="banner banner-warn" role="status">
          {t('Cold path unavailable')}
        </div>
      ) : null}
      {unique.includes('recent_gap') ? (
        <div className="banner banner-warn" role="status">
          <span>
            {recentGap
              ? t(
                  'Logs below {level} in {from} – {to} may be missing until sealed (they appear automatically after sealing).',
                  {
                    level: recentGap.min_level,
                    from: formatLocalWindowTime(recentGap.from_us),
                    to: formatLocalWindowTime(recentGap.to_us),
                  },
                )
              : t('Recent window is incomplete')}
          </span>
          <Link to="/logs/live" className="banner-action">
            {t('Open live tail')} →
          </Link>
        </div>
      ) : null}
      {unique.includes('scan_truncated') ? (
        <div className="banner banner-warn" role="status">
          {t('Scan truncated')}
        </div>
      ) : null}
      {chips.length > 0 ? (
        <div className="warning-chips">
          {chips.includes('segments_skipped') ? (
            <span className="badge" role="status" title={t('Segments skipped tooltip')}>
              {t('Segments skipped')}
            </span>
          ) : null}
          {chips.includes('spans_truncated') ? (
            <span className="badge" role="status" title={t('Spans truncated tooltip')}>
              {t('Spans truncated')}
            </span>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}
