import { Fragment, useState } from 'react';
import { useRefreshStorageUsage, useStorageUsage } from '../api/hooks';
import type {
  StorageAppUsage,
  StorageDatabase,
  StorageObjectStore,
  StorageRedis,
  StorageUsageResponse,
} from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { LoadingState } from '../components/States';
import { t } from '../i18n';
import { formatBytes, formatCount, formatLocalTime, formatUtcTime } from '../lib/time';

/**
 * `list` returns a JSON array field as an array.
 *
 * Go marshals a nil slice to `null`, so an older server (or a degraded section)
 * can send `null` where the contract says array; reading `.length` on it would
 * crash the page. Every array read in this page goes through this helper.
 */
function list<T>(value: T[] | null | undefined): T[] {
  return Array.isArray(value) ? value : [];
}

/** Percentage of `part` in `whole`, clamped to 0..100 (0 when whole is empty). */
export function sharePercent(part: number, whole: number): number {
  if (!Number.isFinite(part) || !Number.isFinite(whole) || whole <= 0) return 0;
  return Math.min(100, Math.max(0, (part / whole) * 100));
}

function UsageBar({ percent, label }: { percent: number; label: string }): JSX.Element {
  return (
    <div
      className="usage-bar"
      role="meter"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.round(percent)}
    >
      <span style={{ width: `${percent}%` }} />
    </div>
  );
}

function Tile({
  title,
  value,
  hint,
  testId,
}: {
  title: string;
  value: string;
  hint?: string;
  testId: string;
}): JSX.Element {
  return (
    <section className="card usage-tile" data-testid={testId}>
      <h2 className="card-title usage-tile-title">{title}</h2>
      <div className="usage-tile-value">{value}</div>
      {hint ? <p className="muted small usage-tile-hint">{hint}</p> : null}
    </section>
  );
}

function storeLabel(type: StorageObjectStore['type']): string {
  return type === 'local' ? t('Local disk') : 'S3';
}

function dialectLabel(dialect: string): string {
  switch (dialect) {
    case 'postgres':
      return 'PostgreSQL';
    case 'goldendb':
      return 'GoldenDB';
    default:
      return 'MySQL';
  }
}

function Unavailable({ error }: { error?: string }): JSX.Element {
  return (
    <p className="error-text small" role="alert">
      {t('Statistics unavailable')}
      {error ? `: ${error}` : ''}
    </p>
  );
}

function DatabaseCard({ db }: { db: StorageDatabase }): JSX.Element {
  const rows: { label: string; bytes: number; detail: string }[] = [
    {
      label: t('Hot log tables'),
      bytes: db.hot_logs.total_bytes,
      detail: t('{tables} tables, {rows} rows', {
        tables: db.hot_logs.tables,
        rows: formatCount(db.hot_logs.rows),
      }),
    },
    {
      label: t('Hot span tables'),
      bytes: db.hot_spans.total_bytes,
      detail: t('{tables} tables, {rows} rows', {
        tables: db.hot_spans.tables,
        rows: formatCount(db.hot_spans.rows),
      }),
    },
    {
      label: t('Metadata tables'),
      bytes: db.meta.total_bytes,
      detail: t('{tables} tables, {rows} rows', {
        tables: db.meta.tables,
        rows: formatCount(db.meta.rows),
      }),
    },
  ];
  return (
    <section className="card" data-testid="storage-database">
      <header className="card-header">
        <div>
          <h2 className="card-title">{dialectLabel(db.dialect)}</h2>
          <p className="card-subtitle">
            {t('Data {data} · Index {index}', {
              data: formatBytes(db.data_bytes),
              index: formatBytes(db.index_bytes),
            })}
          </p>
        </div>
        <strong className="usage-card-total">{formatBytes(db.total_bytes)}</strong>
      </header>
      {!db.available ? (
        <Unavailable error={db.error} />
      ) : (
        <>
          <table className="data-table usage-table">
            <tbody>
              {rows.map((row) => (
                <tr key={row.label}>
                  <th scope="row">{row.label}</th>
                  <td className="usage-num">{formatBytes(row.bytes)}</td>
                  <td className="usage-bar-cell">
                    <UsageBar percent={sharePercent(row.bytes, db.total_bytes)} label={row.label} />
                  </td>
                  <td className="muted small">{row.detail}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <h3 className="section-title">{t('Largest tables')}</h3>
          <table className="data-table usage-table">
            <thead>
              <tr>
                <th scope="col">{t('Table')}</th>
                <th scope="col">{t('Rows (estimate)')}</th>
                <th scope="col">{t('Data')}</th>
                <th scope="col">{t('Index')}</th>
                <th scope="col">{t('Total')}</th>
              </tr>
            </thead>
            <tbody>
              {list(db.tables).slice(0, 10).map((table) => (
                <tr key={table.name}>
                  <td className="mono">{table.name}</td>
                  <td className="usage-num">{formatCount(table.rows)}</td>
                  <td className="usage-num">{formatBytes(table.data_bytes)}</td>
                  <td className="usage-num">{formatBytes(table.index_bytes)}</td>
                  <td className="usage-num">{formatBytes(table.total_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </section>
  );
}

function ObjectStoreCard({ store }: { store: StorageObjectStore }): JSX.Element {
  const ratio = store.stored_bytes > 0 ? store.raw_bytes / store.stored_bytes : 0;
  const kinds = [
    { label: t('Log segments'), usage: store.logs },
    { label: t('Span segments'), usage: store.spans },
  ];
  return (
    <section className="card" data-testid="storage-object-store">
      <header className="card-header">
        <div>
          <h2 className="card-title">{storeLabel(store.type)}</h2>
          <p className="card-subtitle">
            {t('{segments} segments, {rows} records', {
              segments: formatCount(store.segments),
              rows: formatCount(store.rows),
            })}
          </p>
        </div>
        <strong className="usage-card-total">{formatBytes(store.stored_bytes)}</strong>
      </header>
      {!store.available ? (
        <Unavailable error={store.error} />
      ) : (
        <>
          <table className="data-table usage-table">
            <tbody>
              {kinds.map(({ label, usage }) => (
                <tr key={label}>
                  <th scope="row">{label}</th>
                  <td className="usage-num">{formatBytes(usage.stored_bytes)}</td>
                  <td className="usage-bar-cell">
                    <UsageBar percent={sharePercent(usage.stored_bytes, store.stored_bytes)} label={label} />
                  </td>
                  <td className="muted small">
                    {t('{segments} segments', { segments: formatCount(usage.segments) })}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <dl className="usage-facts">
            <div>
              <dt>{t('Uncompressed size')}</dt>
              <dd>
                {formatBytes(store.raw_bytes)}
                {ratio > 0 ? ` (${ratio.toFixed(1)}×)` : ''}
              </dd>
            </div>
            <div>
              <dt>{t('Awaiting deletion')}</dt>
              <dd>
                {formatBytes(store.pending_delete_bytes)} ·{' '}
                {t('{segments} segments', { segments: formatCount(store.pending_delete_segments) })}
              </dd>
            </div>
            {store.disk ? (
              <div>
                <dt>{t('Disk free')}</dt>
                <dd>
                  {formatBytes(store.disk.free_bytes)} / {formatBytes(store.disk.total_bytes)}
                </dd>
              </div>
            ) : null}
          </dl>
          {store.disk ? (
            <UsageBar
              percent={sharePercent(store.disk.total_bytes - store.disk.free_bytes, store.disk.total_bytes)}
              label={t('Disk used')}
            />
          ) : null}
        </>
      )}
    </section>
  );
}

function RedisCard({ redis }: { redis: StorageRedis }): JSX.Element {
  const rows = [
    { label: t('Buffer streams'), bytes: redis.stream_bytes },
    { label: t('Other keys and overhead'), bytes: redis.other_bytes },
  ];
  return (
    <section className="card" data-testid="storage-redis">
      <header className="card-header">
        <div>
          <h2 className="card-title">Redis</h2>
          <p className="card-subtitle">
            {t('{keys} keys, {entries} buffered entries', {
              keys: formatCount(redis.keys),
              entries: formatCount(redis.stream_entries),
            })}
          </p>
        </div>
        <strong className="usage-card-total">{formatBytes(redis.used_bytes)}</strong>
      </header>
      {!redis.available ? (
        <Unavailable error={redis.error} />
      ) : (
        <>
          <table className="data-table usage-table">
            <tbody>
              {rows.map((row) => (
                <tr key={row.label}>
                  <th scope="row">{row.label}</th>
                  <td className="usage-num">{formatBytes(row.bytes)}</td>
                  <td className="usage-bar-cell">
                    <UsageBar percent={sharePercent(row.bytes, redis.used_bytes)} label={row.label} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <dl className="usage-facts">
            <div>
              <dt>{t('Resident set')}</dt>
              <dd>{formatBytes(redis.rss_bytes)}</dd>
            </div>
            <div>
              <dt>{t('Peak')}</dt>
              <dd>{formatBytes(redis.peak_bytes)}</dd>
            </div>
            <div>
              <dt>{t('Memory limit')}</dt>
              <dd>{redis.max_bytes > 0 ? formatBytes(redis.max_bytes) : t('Unlimited')}</dd>
            </div>
          </dl>
          {redis.max_bytes > 0 ? (
            <UsageBar percent={sharePercent(redis.used_bytes, redis.max_bytes)} label={t('Memory used')} />
          ) : null}
          {redis.error ? <p className="muted small">{t('Partial: {error}', { error: redis.error })}</p> : null}
          {list(redis.streams).length > 0 ? (
            <>
              <h3 className="section-title">{t('Largest streams')}</h3>
              <table className="data-table usage-table">
                <thead>
                  <tr>
                    <th scope="col">{t('Stream')}</th>
                    <th scope="col">{t('Entries')}</th>
                    <th scope="col">{t('Memory')}</th>
                  </tr>
                </thead>
                <tbody>
                  {list(redis.streams).slice(0, 5).map((stream) => (
                    <tr key={`${stream.stream}:${stream.partition}`}>
                      <td className="mono">
                        {stream.stream}:{'{'}
                        {stream.partition}
                        {'}'}
                      </td>
                      <td className="usage-num">{formatCount(stream.entries)}</td>
                      <td className="usage-num">{formatBytes(stream.bytes)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </>
          ) : null}
          <p className="muted small">
            {t('Redis memory is not attributed to applications: buffer streams mix all of them.')}
          </p>
        </>
      )}
    </section>
  );
}

function AppRow({
  app,
  total,
  expanded,
  onToggle,
  muted,
}: {
  app: StorageAppUsage;
  total: number;
  expanded: boolean;
  onToggle: () => void;
  muted?: boolean;
}): JSX.Element {
  const name = muted ? t('Unattributed') : app.name;
  return (
    <Fragment>
      <tr className="clickable-row" onClick={onToggle}>
        <td className={muted ? 'muted' : 'mono'}>
          <button
            type="button"
            className="link-button"
            aria-expanded={expanded}
            aria-label={`${expanded ? t('Collapse') : t('Services')}: ${name}`}
            onClick={(event) => {
              event.stopPropagation();
              onToggle();
            }}
          >
            {expanded ? '▾' : '▸'}
          </button>{' '}
          {name}
        </td>
        <td className="usage-num">{list(app.services).length}</td>
        <td className="usage-num">{formatBytes(app.object_bytes)}</td>
        <td className="usage-num">{formatBytes(app.db_bytes)}</td>
        <td className="usage-num">
          <strong>{formatBytes(app.total_bytes)}</strong>
        </td>
        <td className="usage-bar-cell">
          <UsageBar percent={sharePercent(app.total_bytes, total)} label={name} />
        </td>
      </tr>
      {expanded
        ? list(app.services).map((svc) => (
            <tr key={svc.service} className="expanded-row">
              <td className="mono usage-indent">
                {svc.service}
                {svc.shared_by_apps && svc.shared_by_apps > 1 ? (
                  <span className="muted small" title={t('Registered under several applications')}>
                    {' '}
                    ({t('shared by {count} apps', { count: svc.shared_by_apps })})
                  </span>
                ) : null}
              </td>
              <td />
              <td className="usage-num" title={t('{segments} segments', { segments: svc.object_segments })}>
                {formatBytes(svc.object_bytes)}
              </td>
              <td className="usage-num" title={t('{rows} hot rows', { rows: formatCount(svc.db_rows) })}>
                {formatBytes(svc.db_bytes)}
              </td>
              <td className="usage-num">{formatBytes(svc.total_bytes)}</td>
              <td className="usage-bar-cell">
                <UsageBar percent={sharePercent(svc.total_bytes, total)} label={svc.service} />
              </td>
            </tr>
          ))
        : null}
    </Fragment>
  );
}

function AppsTable({ data }: { data: StorageUsageResponse }): JSX.Element {
  const [open, setOpen] = useState<Set<string>>(new Set());
  const toggle = (key: string): void =>
    setOpen((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  const total = data.totals.total_bytes;
  const hasUnattributed = list(data.unattributed.services).length > 0;
  return (
    <div className="table-wrap">
      <table className="data-table usage-apps-table">
        <thead>
          <tr>
            <th scope="col">{t('Application / service')}</th>
            <th scope="col">{t('Services')}</th>
            <th scope="col">{t('Object storage')}</th>
            <th scope="col">{t('Database (estimate)')}</th>
            <th scope="col">{t('Total')}</th>
            <th scope="col">{t('Share')}</th>
          </tr>
        </thead>
        <tbody>
          {list(data.apps).map((app) => (
            <AppRow
              key={app.app_id}
              app={app}
              total={total}
              expanded={open.has(app.app_id)}
              onToggle={() => toggle(app.app_id)}
            />
          ))}
          {hasUnattributed ? (
            <AppRow
              app={data.unattributed}
              total={total}
              expanded={open.has('')}
              onToggle={() => toggle('')}
              muted
            />
          ) : null}
        </tbody>
      </table>
    </div>
  );
}

/** Storage usage page: database and object store totals plus the per-application split. */
export function StoragePage(): JSX.Element {
  const query = useStorageUsage();
  const refresh = useRefreshStorageUsage();
  const data = query.data;

  return (
    <div className="page storage-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Storage usage')}</h1>
          <p className="page-subtitle">
            {data ? (
              <span title={formatUtcTime(data.generated_us)}>
                {t('Updated {time}', { time: formatLocalTime(data.generated_us) })}
              </span>
            ) : (
              t('Database and object storage footprint per application and service')
            )}
          </p>
        </div>
        <button
          type="button"
          className="button button-secondary"
          disabled={refresh.isPending || query.isLoading}
          onClick={() => refresh.mutate()}
        >
          {refresh.isPending ? t('Refreshing…') : t('Refresh')}
        </button>
      </header>

      {query.isLoading ? <LoadingState /> : null}
      {query.error ? (
        <ApiErrorPanel error={query.error} onRetry={() => void query.refetch()} />
      ) : null}
      {refresh.error ? <ApiErrorPanel error={refresh.error} /> : null}

      {data ? (
        <>
          <div className="usage-tiles">
            <Tile
              testId="storage-total"
              title={t('Total')}
              value={formatBytes(data.totals.total_bytes)}
              hint={t('Database + object storage (disk)')}
            />
            <Tile
              testId="storage-total-db"
              title={dialectLabel(data.database.dialect)}
              value={data.database.available ? formatBytes(data.totals.database_bytes) : '-'}
              hint={t('Hot tables and metadata')}
            />
            <Tile
              testId="storage-total-store"
              title={storeLabel(data.object_store.type)}
              value={data.object_store.available ? formatBytes(data.totals.object_store_bytes) : '-'}
              hint={t('Full-fidelity log and span segments')}
            />
            <Tile
              testId="storage-total-redis"
              title="Redis"
              value={data.redis.available ? formatBytes(data.totals.redis_memory_bytes) : '-'}
              hint={t('Memory, not included in the total')}
            />
          </div>

          {list(data.warnings).length > 0 ? (
            <p className="muted small" role="status">
              {t('The report is partial: {warnings}', {
                warnings: list(data.warnings)
                  .map((warning) => t(warning))
                  .join(', '),
              })}
            </p>
          ) : null}

          <div className="usage-columns">
            <DatabaseCard db={data.database} />
            <ObjectStoreCard store={data.object_store} />
            <RedisCard redis={data.redis} />
          </div>

          <section>
            <h2 className="section-title">{t('By application and service')}</h2>
            <AppsTable data={data} />
            <p className="muted small">
              {t(
                'Object storage is exact (segment manifest). Database usage is an estimate: the size of each hot table is split by row share. Database figures come from engine statistics and can lag.',
              )}
            </p>
          </section>
        </>
      ) : null}
    </div>
  );
}
