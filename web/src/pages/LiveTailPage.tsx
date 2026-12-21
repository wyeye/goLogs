import { useMemo, useRef, useState } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import type { Level } from '../api/types';
import { useApps, useServices } from '../api/hooks';
import { LEVELS } from '../api/params';
import { useAuth } from '../app/AuthProvider';
import { ActionButton, Field, SelectField } from '../components/Form';
import { HighlightedText } from '../components/HighlightedText';
import { LevelChip } from '../components/LevelChip';
import { MultiSelect } from '../components/MultiSelect';
import { EmptyState } from '../components/States';
import { t } from '../i18n';
import { DEFAULT_MAX_ROWS, useLogStream, type LogStreamParams } from '../lib/useLogStream';
import { formatLocalTime, formatUtcTime } from '../lib/time';

const EMPTY_PARAMS: LogStreamParams = { services: [], level_min: 'INFO' };

/** Must match the server-side live-tail cap (docs/api.md §3.5). */
const STREAM_MAX_SERVICES = 15;

/** Fixed row height for the virtualized live list. */
const LIVE_ROW_HEIGHT = 26;

const STATUS_KEYS: Record<string, string> = {
  idle: 'Not subscribed',
  connecting: 'Connecting...',
  open: 'Live',
  reconnecting: 'Reconnecting...',
  error: 'Stream error',
};

/** Live Tail: SSE subscription with pause/resume, 2000-row buffer and lag notice. */
export function LiveTailPage(): JSX.Element {
  const auth = useAuth();
  const [serviceWindow] = useState(() => ({
    fromMs: Date.now() - 3_600_000,
    toMs: Date.now(),
  }));
  const [appId, setAppId] = useState('');
  const [services, setServices] = useState<string[]>([]);
  const [level, setLevel] = useState<Level>('INFO');
  const [keywordDraft, setKeywordDraft] = useState('');
  const [subscription, setSubscription] = useState<LogStreamParams | null>(null);
  const [subscriptionSeq, setSubscriptionSeq] = useState(0);
  const [formError, setFormError] = useState<string | null>(null);
  const liveScrollRef = useRef<HTMLDivElement | null>(null);

  const servicesQuery = useServices(serviceWindow.fromMs, serviceWindow.toMs, { appId });
  const appsQuery = useApps();
  const appOptions = useMemo(
    () => [
      { value: '', label: t('All applications') },
      ...(appsQuery.data?.items ?? []).map((app) => ({ value: app.id, label: app.name })),
    ],
    [appsQuery.data],
  );
  const serviceOptions = useMemo(
    () => (servicesQuery.data?.items ?? []).map((item) => ({ value: item.name, label: item.name })),
    [servicesQuery.data],
  );

  // Do not gate the stream on a console token: auth_disabled deployments have
  // no token at all. With auth enabled a missing/invalid token fails fast and
  // the hook stops reconnecting (see useLogStream).
  const stream = useLogStream(subscription ?? EMPTY_PARAMS, {
    enabled: Boolean(subscription),
    token: auth.token,
    maxRows: DEFAULT_MAX_ROWS,
    resetKey: subscriptionSeq,
  });

  const subscribe = (): void => {
    if (!appId && services.length === 0) {
      setFormError(t('Select an application or at least one service to start the live tail'));
      return;
    }
    if (services.length > STREAM_MAX_SERVICES) {
      setFormError(
        t('Choose at most {max} services for live tail', { max: STREAM_MAX_SERVICES }),
      );
      return;
    }
    if (appId && services.length === 0 && servicesQuery.data?.items.length === 0) {
      setFormError(t('This application has no services to tail'));
      return;
    }
    if (
      appId &&
      services.length === 0 &&
      (servicesQuery.data?.items.length ?? 0) > STREAM_MAX_SERVICES
    ) {
      setFormError(
        t('This application has {count} services; select at most {max}', {
          count: servicesQuery.data?.items.length ?? 0,
          max: STREAM_MAX_SERVICES,
        }),
      );
      return;
    }
    setFormError(null);
    setSubscription({ services, appId: appId || undefined, level_min: level, q: keywordDraft.trim() });
    setSubscriptionSeq((seq) => seq + 1);
  };

  const rows = useMemo(() => [...stream.rows].reverse(), [stream.rows]);
  const buffered = stream.rows.length;
  const statusKey = STATUS_KEYS[stream.status] ?? stream.status;
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => liveScrollRef.current,
    estimateSize: () => LIVE_ROW_HEIGHT,
    overscan: 8,
    getItemKey: (index) => rows[index]?.id ?? index,
  });

  return (
    <div className="page live-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Live tail')}</h1>
          <p className="page-subtitle">
            {t('Live tail streams WARN+ and INFO logs in real time over SSE. History is not replayed.')}
          </p>
        </div>
        <span className={`stream-status stream-${stream.status}`} aria-live="polite">
          <span className="status-dot" aria-hidden="true" />
          {t(statusKey)}
          {stream.status === 'reconnecting' && stream.reconnectAttempt > 0
            ? ` (${stream.reconnectAttempt})`
            : ''}
        </span>
      </header>

      {!auth.hasToken ? (
        <div className="banner banner-warn">
          <span>{t('Console token required')}</span>
          <button type="button" className="link-button" onClick={auth.openTokenDialog}>
            {t('Set console token')}
          </button>
        </div>
      ) : null}

      <form
        className="filter-bar live-form"
        onSubmit={(event) => {
          event.preventDefault();
          subscribe();
        }}
      >
        <SelectField
          label={t('Application')}
          value={appId}
          options={appOptions}
          onChange={(next) => {
            setAppId(next);
            // Selected services may not belong to the new application.
            setServices([]);
            setFormError(null);
          }}
        />
        <MultiSelect
          label={t('Services filter')}
          options={serviceOptions}
          selected={services}
          onChange={(next) => {
            setServices(next);
            setFormError(null);
          }}
          placeholder={t('Select services')}
          max={STREAM_MAX_SERVICES}
        />
        <SelectField
          label={t('Min level')}
          value={level}
          options={LEVELS.map((item) => ({ value: item, label: item }))}
          onChange={(next) => setLevel(next as Level)}
        />
        <Field label={t('Keyword')} htmlFor="live-q">
          <input
            id="live-q"
            className="input"
            type="text"
            value={keywordDraft}
            onChange={(event) => setKeywordDraft(event.target.value)}
            placeholder={t('timeout order')}
            autoComplete="off"
          />
        </Field>
        <div className="filter-actions">
          <ActionButton type="submit" variant="primary" disabled={services.length > STREAM_MAX_SERVICES}>
            {t('Subscribe')}
          </ActionButton>
          <span className="muted small">
            {services.length === 0 && appId
              ? t('All services of the application')
              : t('Selected {count}/{max}', { count: services.length, max: STREAM_MAX_SERVICES })}
          </span>
        </div>
        {formError ? (
          <p className="inline-error" role="alert">
            {formError}
          </p>
        ) : null}
      </form>

      {stream.errorMessage ? (
        <p className="inline-error" role="alert">
          {stream.errorMessage}
        </p>
      ) : null}
      {stream.lagged > 0 ? (
        <div className="banner banner-warn" role="status">
          {t('Server lagged: {count} records dropped', { count: stream.lagged })}
        </div>
      ) : null}
      {stream.overflowDropped > 0 ? (
        <div className="banner banner-warn" role="status">
          {t('Buffer limit {count} reached, oldest rows dropped', { count: DEFAULT_MAX_ROWS })}
        </div>
      ) : null}

      <div className="live-toolbar">
        <span className="muted">
          {t('{count} rows', { count: buffered })} / {DEFAULT_MAX_ROWS}
        </span>
        <div className="toolbar-actions">
          {stream.paused ? (
            <ActionButton variant="primary" onClick={stream.resume}>
              {t('Resume')}
            </ActionButton>
          ) : (
            <ActionButton variant="secondary" onClick={stream.pause}>
              {t('Pause')}
            </ActionButton>
          )}
          <ActionButton variant="ghost" onClick={stream.clear}>
            {t('Clear')}
          </ActionButton>
        </div>
      </div>

      {!subscription ? (
        <EmptyState title={t('Select an application or at least one service to start the live tail')} />
      ) : rows.length === 0 ? (
        <EmptyState title={t('Waiting for logs...')} />
      ) : (
        <div
          ref={liveScrollRef}
          className="live-rows"
          role="list"
          aria-label={t('Live tail')}
        >
          <div style={{ height: virtualizer.getTotalSize(), position: 'relative' }}>
            {virtualizer.getVirtualItems().map((virtualRow) => {
              const log = rows[virtualRow.index];
              if (!log) return null;
              return (
                <div
                  key={virtualRow.key}
                  data-index={virtualRow.index}
                  role="listitem"
                  className="live-row"
                  style={{
                    position: 'absolute',
                    top: 0,
                    left: 0,
                    right: 0,
                    height: LIVE_ROW_HEIGHT,
                    transform: `translateY(${virtualRow.start}px)`,
                  }}
                >
                  <span className="log-col-time" title={formatUtcTime(log.ts_us)}>
                    {formatLocalTime(log.ts_us)}
                  </span>
                  <LevelChip level={log.level} />
                  <span className="live-service mono">{log.service}</span>
                  <span className="live-msg" title={log.msg}>
                    <HighlightedText text={log.msg} query={subscription?.q} />
                  </span>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
