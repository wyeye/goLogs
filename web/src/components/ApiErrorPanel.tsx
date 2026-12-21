// Actionable API error panel. Each documented error code gets a concrete next
// step; TIME_RANGE_TOO_LARGE offers a "shrink to max" button that rewrites the
// URL window, INVALID_CURSOR resets pagination, UNAUTHORIZED opens the token
// dialog and SCAN_BUDGET_EXCEEDED suggests adding service/level.

import { useQueryClient } from '@tanstack/react-query';
import { useSearchParams } from 'react-router-dom';
import { ApiError } from '../api/client';
import { useAuth } from '../app/AuthProvider';
import { t } from '../i18n';
import { formatBytes, formatCount, formatDurationMs, formatLocalTime } from '../lib/time';

const ERROR_TITLES: Record<string, string> = {
  BACKEND_UNAVAILABLE: 'Backend unavailable',
  QUERY_TIMEOUT: 'Query timed out',
  RATE_LIMITED: 'Rate limited',
  INVALID_PARAM: 'Invalid parameter',
  FORBIDDEN_SERVICE: 'Service not allowed',
  FORBIDDEN: 'Forbidden',
  QUERY_BUSY: 'Query engine busy',
  CONFLICT: 'Conflict',
  TOO_MANY_STREAMS: 'Too many live streams',
};

function detailsOf(error: ApiError | null): Record<string, unknown> {
  const details = error?.details;
  return details && typeof details === 'object' ? (details as Record<string, unknown>) : {};
}

export function ApiErrorPanel({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}): JSX.Element {
  const [searchParams, setSearchParams] = useSearchParams();
  const queryClient = useQueryClient();
  const auth = useAuth();
  const apiError = error instanceof ApiError ? error : null;
  const details = detailsOf(apiError);
  const code = apiError?.code ?? 'UNKNOWN';
  const title = t(ERROR_TITLES[code] ?? 'Request failed');
  const message = apiError?.message ?? (error instanceof Error ? error.message : t('unknown error'));
  const maxWindowSeconds = apiError?.maxWindowSeconds;
  const retentionFromUs =
    typeof details.retention_from_us === 'number' ? details.retention_from_us : undefined;
  const estimatedBytes =
    typeof details.estimated_bytes === 'number' ? details.estimated_bytes : undefined;
  const estimatedSegments =
    typeof details.estimated_segments === 'number' ? details.estimated_segments : undefined;

  const updateSearch = (mutate: (next: URLSearchParams) => void): void => {
    const next = new URLSearchParams(searchParams);
    mutate(next);
    setSearchParams(next, { replace: true });
    onRetry?.();
  };

  const resetPagination = (): void => {
    if (searchParams.has('cursor')) {
      updateSearch((next) => next.delete('cursor'));
      return;
    }
    // The cursor may live only in React Query's page params (the URL does not
    // always carry it), so deleting a URL param would be a no-op. Reset the
    // failed queries to their initial page instead (resetQueries refetches the
    // active ones, so an extra onRetry would race with the reset).
    void queryClient.resetQueries({ predicate: (query) => query.state.status === 'error' });
  };

  const shrinkToMax = (): void => {
    if (!maxWindowSeconds) return;
    const rawTo = Number(searchParams.get('to'));
    const toMs = Number.isFinite(rawTo) && rawTo > 0 ? rawTo : Date.now();
    const fromMs = toMs - maxWindowSeconds * 1000;
    updateSearch((next) => {
      next.set('from', String(Math.round(fromMs)));
      next.set('to', String(Math.round(toMs)));
      next.delete('cursor');
    });
  };

  return (
    <div className="api-error-panel" role="alert">
      <div className="api-error-head">
        <h3 className="api-error-title">{title}</h3>
        <code className="api-error-code" aria-label={t('API error {code}', { code })}>
          {code}
        </code>
      </div>
      <p className="api-error-message">{message}</p>

      {code === 'TIME_RANGE_TOO_LARGE' && maxWindowSeconds ? (
        <div className="api-error-action">
          <p>
            {t('This query allows a window of at most {duration}.', {
              duration: formatDurationMs(maxWindowSeconds * 1000),
            })}
          </p>
          <button type="button" className="button button-primary" onClick={shrinkToMax}>
            {t('Shrink to max')}
          </button>
        </div>
      ) : null}

      {code === 'TIME_RANGE_OUT_OF_RETENTION' && retentionFromUs ? (
        <p className="api-error-action">
          {t('Window is entirely before the retention period. Oldest available: {time}.', {
            time: formatLocalTime(retentionFromUs),
          })}
        </p>
      ) : null}

      {code === 'SCAN_BUDGET_EXCEEDED' ? (
        <div className="api-error-action">
          <p>
            {t('Scan budget exceeded. Add a service, raise the minimum level, or shrink the window.')}
          </p>
          {estimatedSegments !== undefined || estimatedBytes !== undefined ? (
            <p className="muted small">
              {t('Estimated scan: {segments} segments / {bytes}.', {
                segments: formatCount(estimatedSegments ?? 0),
                bytes: formatBytes(estimatedBytes ?? 0),
              })}
            </p>
          ) : null}
        </div>
      ) : null}

      {code === 'INVALID_CURSOR' ? (
        <div className="api-error-action">
          <p>{t('The cursor expired (15 min) or filters changed.')}</p>
          <button type="button" className="button button-primary" onClick={resetPagination}>
            {t('Reset pagination')}
          </button>
        </div>
      ) : null}

      {code === 'FORBIDDEN_SERVICE' ? (
        <div className="api-error-action">
          <p>
            {t(
              'The console token is not allowed to query this service. Remove the service filter or use a token whose scope includes it.',
            )}
          </p>
        </div>
      ) : null}

      {code === 'QUERY_BUSY' ? (
        <div className="api-error-action">
          <p>
            {t(
              'The query engine is busy with cold reads and did not scan any data. Wait a moment and retry.',
            )}
          </p>
        </div>
      ) : null}

      {code === 'CONFLICT' ? (
        <div className="api-error-action">
          <p>
            {t(
              'This resource was modified by another request or the name already exists. Refresh the list and try again.',
            )}
          </p>
        </div>
      ) : null}

      {apiError?.isUnauthorized ? (
        <div className="api-error-action">
          <button type="button" className="button button-primary" onClick={auth.openTokenDialog}>
            {t('Set console token')}
          </button>
        </div>
      ) : null}

      {apiError?.details !== undefined && apiError.details !== null ? (
        <details className="api-error-details">
          <summary>{t('Details')}</summary>
          <pre>{JSON.stringify(apiError.details, null, 2)}</pre>
        </details>
      ) : null}

      <div className="api-error-footer">
        {onRetry ? (
          <button type="button" className="button button-secondary" onClick={onRetry}>
            {t('Retry')}
          </button>
        ) : null}
      </div>
    </div>
  );
}
