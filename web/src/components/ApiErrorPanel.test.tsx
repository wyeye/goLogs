import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { ROUTER_FUTURE } from '../app/routes';
import { describe, expect, it, vi } from 'vitest';
import { ApiError } from '../api/client';
import { formatLocalTime } from '../lib/time';
import { t } from '../i18n';
import { ApiErrorPanel } from './ApiErrorPanel';

function LocationProbe(): JSX.Element {
  const location = useLocation();
  return <div data-testid="location">{`${location.pathname}${location.search}`}</div>;
}

function renderPanel(
  error: unknown,
  initial = '/logs?from=1000&to=90000000',
  queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } }),
): QueryClient {
  render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initial]} future={ROUTER_FUTURE}>
        <ApiErrorPanel error={error} />
        <LocationProbe />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return queryClient;
}

function currentParams(): URLSearchParams {
  const raw = screen.getByTestId('location').textContent ?? '';
  const index = raw.indexOf('?');
  return new URLSearchParams(index >= 0 ? raw.slice(index + 1) : '');
}

describe('ApiErrorPanel', () => {
  it('shrinks TIME_RANGE_TOO_LARGE windows to the documented maximum', async () => {
    const user = userEvent.setup();
    renderPanel(
      new ApiError(400, 'TIME_RANGE_TOO_LARGE', 'window is too large', {
        max_window_seconds: 3600,
      }),
      '/logs?from=1000&to=90000000&service=order-svc&cursor=abc',
    );
    expect(screen.getByText(t('This query allows a window of at most {duration}.', { duration: '1h0m' }))).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Shrink to max') }));
    const params = currentParams();
    expect(params.get('to')).toBe('90000000');
    expect(params.get('from')).toBe(String(90_000_000 - 3_600_000));
    // The cursor must be dropped: the window changed.
    expect(params.get('cursor')).toBeNull();
    expect(params.get('service')).toBe('order-svc');
  });

  it('suggests narrowing the query on SCAN_BUDGET_EXCEEDED', () => {
    renderPanel(
      new ApiError(400, 'SCAN_BUDGET_EXCEEDED', 'scan budget exceeded', {
        estimated_bytes: 1024 * 1024,
        estimated_segments: 12,
      }),
    );
    expect(
      screen.getByText(
        t('Scan budget exceeded. Add a service, raise the minimum level, or shrink the window.'),
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        t('Estimated scan: {segments} segments / {bytes}.', { segments: 12, bytes: '1.0 MB' }),
      ),
    ).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: t('Shrink to max') })).not.toBeInTheDocument();
  });

  it('resets pagination on INVALID_CURSOR', async () => {
    const user = userEvent.setup();
    renderPanel(
      new ApiError(400, 'INVALID_CURSOR', 'cursor expired'),
      '/logs?from=1000&to=2000&cursor=stale',
    );
    await user.click(screen.getByRole('button', { name: t('Reset pagination') }));
    expect(currentParams().get('cursor')).toBeNull();
    expect(currentParams().get('from')).toBe('1000');
  });

  it('resets failed queries when INVALID_CURSOR has no cursor in the URL', async () => {
    const user = userEvent.setup();
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const reset = vi.spyOn(queryClient, 'resetQueries').mockResolvedValue(undefined);
    renderPanel(new ApiError(400, 'INVALID_CURSOR', 'cursor expired'), '/logs?from=1000&to=2000', queryClient);

    await user.click(screen.getByRole('button', { name: t('Reset pagination') }));
    expect(reset).toHaveBeenCalledTimes(1);
    // The URL is unchanged (there was nothing to delete), but paging is reset.
    expect(currentParams().get('from')).toBe('1000');
  });

  it('renders the retention boundary and raw details', () => {
    renderPanel(
      new ApiError(400, 'TIME_RANGE_OUT_OF_RETENTION', 'too old', {
        retention_from_us: 1_735_689_600_000_000,
      }),
    );
    expect(
      screen.getByText(
        t('Window is entirely before the retention period. Oldest available: {time}.', {
          time: formatLocalTime(1_735_689_600_000_000),
        }),
      ),
    ).toBeInTheDocument();
    expect(screen.getByText(t('Details'))).toBeInTheDocument();
  });

  it('shows the API error code and retries', async () => {
    const user = userEvent.setup();
    let retried = 0;
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter future={ROUTER_FUTURE}>
          <ApiErrorPanel
            error={new ApiError(503, 'BACKEND_UNAVAILABLE', 'mysql is down')}
            onRetry={() => {
              retried += 1;
            }}
          />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    expect(screen.getByText('BACKEND_UNAVAILABLE')).toBeInTheDocument();
    expect(screen.getByText(t('Backend unavailable'))).toBeInTheDocument();
    expect(screen.getByText('mysql is down')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: t('Retry') }));
    expect(retried).toBe(1);
  });
});

describe('ApiErrorPanel actionable codes', () => {
  it('explains FORBIDDEN_SERVICE with a Chinese title and next step', () => {
    renderPanel(new ApiError(403, 'FORBIDDEN_SERVICE', 'service not in token scope'));
    expect(screen.getByText('FORBIDDEN_SERVICE')).toBeInTheDocument();
    expect(screen.getByText(t('Service not allowed'))).toBeInTheDocument();
    expect(
      screen.getByText(
        t(
          'The console token is not allowed to query this service. Remove the service filter or use a token whose scope includes it.',
        ),
      ),
    ).toBeInTheDocument();
  });

  it('explains QUERY_BUSY as retryable and untouched', () => {
    renderPanel(new ApiError(429, 'QUERY_BUSY', 'cold read gate is busy'));
    expect(screen.getByText('QUERY_BUSY')).toBeInTheDocument();
    expect(screen.getByText(t('Query engine busy'))).toBeInTheDocument();
    expect(
      screen.getByText(
        t(
          'The query engine is busy with cold reads and did not scan any data. Wait a moment and retry.',
        ),
      ),
    ).toBeInTheDocument();
  });

  it('explains CONFLICT and how to recover', () => {
    renderPanel(new ApiError(409, 'CONFLICT', 'application was modified concurrently'));
    expect(screen.getByText('CONFLICT')).toBeInTheDocument();
    expect(screen.getByText(t('Conflict'))).toBeInTheDocument();
    expect(
      screen.getByText(
        t(
          'This resource was modified by another request or the name already exists. Refresh the list and try again.',
        ),
      ),
    ).toBeInTheDocument();
  });
});
