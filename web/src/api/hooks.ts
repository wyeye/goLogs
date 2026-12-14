// React Query hooks for every endpoint the UI uses. Query keys include the
// full filter set (and window) so cursors can never leak across windows.

import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueries,
  useQueryClient,
  type UseInfiniteQueryResult,
} from '@tanstack/react-query';
import { apiRequest, type QueryParams } from './client';
import { logQueryApiParams, type LogQueryState } from './params';
import type {
  App,
  AppListResponse,
  ApiKey,
  ChunkListResponse,
  CreateKeyResponse,
  InstanceListResponse,
  Level,
  LogContextResponse,
  LogPointHints,
  LogRecord,
  LogSearchResponse,
  Order,
  RetentionPoliciesResponse,
  RetentionPolicy,
  SamplingRule,
  SamplingRulesResponse,
  ServiceListResponse,
  SpanStatus,
  StatsOverviewResponse,
  StorageUsageResponse,
  SystemInfo,
  TraceDetail,
  TraceListResponse,
} from './types';

const MINUTE = 60_000;

/**
 * Console/system metadata (version, node id, roles, seal lag). Cached for the
 * whole session; failures (e.g. 404 on an older server) are silent and the UI
 * simply hides the optional information.
 */
export function useSystemInfo() {
  return useQuery({
    queryKey: ['system-info'],
    queryFn: ({ signal }) =>
      apiRequest<SystemInfo>('/system/info', { signal, silentUnauthorized: true }),
    staleTime: Infinity,
    gcTime: Infinity,
    retry: false,
    refetchOnWindowFocus: false,
  });
}

export interface LogSearchParams {
  from_ms: number;
  to_ms: number;
  app_id?: string;
  services: string[];
  instance?: string;
  level_min: Level;
  q?: string;
  trace_id?: string;
  span_id?: string;
  order?: Order;
  limit?: number;
}

export function logSearchParamsFromState(state: LogQueryState): LogSearchParams {
  return {
    from_ms: state.from_ms,
    to_ms: state.to_ms,
    app_id: state.app_id || undefined,
    services: state.services,
    instance: state.instance || undefined,
    level_min: state.level_min,
    q: state.q || undefined,
    trace_id: state.trace_id || undefined,
    span_id: state.span_id || undefined,
    order: state.order,
    limit: state.limit,
  };
}

export async function fetchLogs(
  params: LogSearchParams,
  cursor?: string | null,
  signal?: AbortSignal,
): Promise<LogSearchResponse> {
  const query: QueryParams = logQueryApiParams(
    {
      from_ms: params.from_ms,
      to_ms: params.to_ms,
      app_id: params.app_id || '',
      services: params.services,
      instance: params.instance || '',
      level_min: params.level_min,
      q: params.q || '',
      trace_id: params.trace_id || '',
      span_id: params.span_id || '',
      order: params.order || 'desc',
      limit: params.limit || 100,
    },
    cursor,
  );
  return apiRequest<LogSearchResponse>('/logs', { params: query, signal });
}

/** Infinite query over GET /logs; the cursor pins the original window. */
export function useLogs(
  params: LogSearchParams,
  options: { enabled?: boolean; refetchIntervalMs?: number } = {},
): UseInfiniteQueryResult<{ pages: LogSearchResponse[]; pageParams: unknown[] }, Error> {
  const enabled =
    (options.enabled ?? true) && params.from_ms > 0 && params.to_ms > params.from_ms;
  return useInfiniteQuery({
    queryKey: ['logs', params],
    queryFn: ({ pageParam, signal }) =>
      fetchLogs(params, pageParam as string | undefined, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor ?? undefined,
    enabled,
    staleTime: MINUTE,
    refetchInterval: options.refetchIntervalMs,
  });
}

export function useLogPoint(id: string, hints: LogPointHints, options: { enabled?: boolean } = {}) {
  return useQuery({
    queryKey: ['log', id, hints.service ?? '', hints.ts_us ?? 0],
    queryFn: ({ signal }) =>
      apiRequest<LogRecord>(`/logs/${encodeURIComponent(id)}`, {
        params: { service: hints.service, ts_us: hints.ts_us },
        signal,
      }),
    enabled: (options.enabled ?? true) && Boolean(id),
    staleTime: 5 * MINUTE,
    retry: false,
  });
}

export interface LogContextParams extends LogPointHints {
  before?: number;
  after?: number;
  scope?: 'instance' | 'service' | 'trace';
}

export function useLogContext(
  id: string,
  params: LogContextParams,
  options: { enabled?: boolean } = {},
) {
  return useQuery({
    queryKey: ['log-context', id, params],
    queryFn: ({ signal }) =>
      apiRequest<LogContextResponse>(`/logs/${encodeURIComponent(id)}/context`, {
        params: {
          service: params.service,
          ts_us: params.ts_us,
          before: params.before ?? 20,
          after: params.after ?? 20,
          scope: params.scope ?? 'instance',
        },
        signal,
      }),
    enabled: (options.enabled ?? true) && Boolean(id),
    staleTime: MINUTE,
    retry: false,
  });
}

export function useServices(
  fromMs: number,
  toMs: number,
  options: { enabled?: boolean; appId?: string } = {},
) {
  const appId = options.appId || '';
  return useQuery({
    queryKey: ['services', fromMs, toMs, appId],
    queryFn: ({ signal }) =>
      apiRequest<ServiceListResponse>('/services', {
        params: { from: fromMs, to: toMs, app_id: appId || undefined },
        signal,
      }),
    enabled: (options.enabled ?? true) && fromMs > 0 && toMs > fromMs,
    staleTime: MINUTE,
  });
}

export function useServiceInstances(name: string, options: { enabled?: boolean } = {}) {
  return useQuery({
    queryKey: ['service-instances', name],
    queryFn: ({ signal }) =>
      apiRequest<InstanceListResponse>(`/services/${encodeURIComponent(name)}/instances`, {
        signal,
      }),
    enabled: (options.enabled ?? true) && Boolean(name),
    staleTime: 5 * MINUTE,
  });
}

/**
 * Instance catalog of several services at once (log search's instance filter).
 * Service and instance identities are independent: callers render the exact
 * instance names, which is the only practical way to pick a random Kubernetes
 * pod name. Results are merged and deduplicated by instance name.
 */
export function useServiceInstancesFor(services: string[]) {
  const names = [...new Set(services.filter(Boolean))];
  return useQueries({
    queries: names.map((service) => ({
      queryKey: ['service-instances', service],
      queryFn: ({ signal }: { signal: AbortSignal }) =>
        apiRequest<InstanceListResponse>(`/services/${encodeURIComponent(service)}/instances`, {
          signal,
        }),
      staleTime: 5 * MINUTE,
      retry: false,
    })),
    combine: (results) => {
      const seen = new Set<string>();
      const items: (InstanceListResponse['items'][number] & { service: string })[] = [];
      for (const result of results) {
        for (const item of result.data?.items ?? []) {
          if (seen.has(item.name)) continue;
          seen.add(item.name);
          items.push({ ...item, service: result.data?.service ?? '' });
        }
      }
      items.sort((a, b) => b.last_seen_us - a.last_seen_us);
      return { items, isLoading: results.some((result) => result.isLoading) };
    },
  });
}

export interface TraceListParams {
  from_ms: number;
  to_ms: number;
  /** Application id; restricts the entry (root) service to that app. */
  app_id?: string;
  service?: string;
  /** Traces with at least one span from ANY of these services. */
  involved_services?: string[];
  name?: string;
  status?: SpanStatus;
  min_duration_ms?: number;
  sort?: 'start_desc' | 'duration_desc';
  limit?: number;
}

export function traceListApiParams(params: TraceListParams, cursor?: string | null): QueryParams {
  return {
    from: Math.round(params.from_ms),
    to: Math.round(params.to_ms),
    app_id: params.app_id || undefined,
    service: params.service || undefined,
    involved_service:
      params.involved_services && params.involved_services.length > 0
        ? params.involved_services
        : undefined,
    name: params.name || undefined,
    status: params.status || undefined,
    min_duration_ms: params.min_duration_ms ?? undefined,
    sort: params.sort || 'start_desc',
    limit: params.limit ?? 50,
    cursor: cursor || undefined,
  };
}

export function useTraces(
  params: TraceListParams,
  options: { enabled?: boolean } = {},
): UseInfiniteQueryResult<{ pages: TraceListResponse[]; pageParams: unknown[] }, Error> {
  return useInfiniteQuery({
    queryKey: ['traces', params],
    queryFn: ({ pageParam, signal }) =>
      apiRequest<TraceListResponse>('/traces', {
        params: traceListApiParams(params, pageParam as string | undefined),
        signal,
      }),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor ?? undefined,
    enabled: (options.enabled ?? true) && params.from_ms > 0 && params.to_ms > params.from_ms,
    staleTime: MINUTE,
  });
}

export function useTraceDetail(
  traceId: string,
  fromMs: number,
  toMs: number,
  options: { enabled?: boolean } = {},
) {
  return useQuery({
    queryKey: ['trace', traceId, fromMs, toMs],
    queryFn: ({ signal }) =>
      apiRequest<TraceDetail>(`/traces/${encodeURIComponent(traceId)}`, {
        params: { from: fromMs, to: toMs },
        signal,
      }),
    enabled:
      (options.enabled ?? true) && Boolean(traceId) && fromMs > 0 && toMs > fromMs,
    staleTime: MINUTE,
    retry: false,
  });
}

export function useStatsOverview(
  fromMs: number,
  toMs: number,
  service: string | undefined,
  options: { enabled?: boolean } = {},
) {
  return useQuery({
    queryKey: ['stats-overview', fromMs, toMs, service ?? ''],
    queryFn: ({ signal }) =>
      apiRequest<StatsOverviewResponse>('/stats/overview', {
        params: { from: fromMs, to: toMs, service: service || undefined, step: '1h' },
        signal,
      }),
    enabled: (options.enabled ?? true) && fromMs > 0 && toMs > fromMs,
    staleTime: 5 * MINUTE,
  });
}

export function useChunks(
  thisArg: { fromMs: number; toMs: number; service?: string } | null,
  options: { enabled?: boolean } = {},
) {
  return useQuery({
    queryKey: ['chunks', thisArg?.fromMs, thisArg?.toMs, thisArg?.service],
    queryFn: ({ signal }) =>
      apiRequest<ChunkListResponse>('/ops/chunks', {
        params: {
          from: thisArg?.fromMs,
          to: thisArg?.toMs,
          service: thisArg?.service || undefined,
        },
        signal,
      }),
    enabled:
      (options.enabled ?? true) && !!thisArg && thisArg.fromMs > 0 && thisArg.toMs > thisArg.fromMs,
    staleTime: MINUTE,
  });
}

// ---- admin ---------------------------------------------------------------

export function useApps() {
  return useQuery({
    queryKey: ['apps'],
    queryFn: ({ signal }) => apiRequest<AppListResponse>('/apps', { signal }),
    staleTime: 30_000,
  });
}

export function useCreateApp() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { name: string; quota?: { daily_bytes?: number | null; rate_bps?: number | null } }) =>
      apiRequest<App>('/apps', { method: 'POST', body: input }),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['apps'] }),
  });
}

export function useUpdateApp() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: {
      id: string;
      status?: 'ACTIVE' | 'DISABLED';
      quota?: { daily_bytes?: number | null; rate_bps?: number | null };
    }) =>
      apiRequest<App>(`/apps/${encodeURIComponent(input.id)}`, {
        method: 'PATCH',
        body: { status: input.status, quota: input.quota },
      }),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['apps'] }),
  });
}

export function useIssueKey() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (appId: string) =>
      apiRequest<CreateKeyResponse>(`/apps/${encodeURIComponent(appId)}/keys`, {
        method: 'POST',
        body: {},
      }),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['apps'] }),
  });
}

export function useRevokeKey() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { appId: string; keyId: string }) =>
      apiRequest<void>(
        `/apps/${encodeURIComponent(input.appId)}/keys/${encodeURIComponent(input.keyId)}`,
        { method: 'DELETE' },
      ),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['apps'] }),
  });
}

export function useSamplingRules(appId: string | null) {
  return useQuery({
    queryKey: ['sampling-rules', appId],
    queryFn: ({ signal }) =>
      apiRequest<SamplingRulesResponse>(
        `/apps/${encodeURIComponent(appId as string)}/sampling-rules`,
        { signal },
      ),
    enabled: Boolean(appId),
    staleTime: 30_000,
  });
}

export function useSaveSamplingRules() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { appId: string; rules: SamplingRule[] }) =>
      apiRequest<SamplingRulesResponse>(
        `/apps/${encodeURIComponent(input.appId)}/sampling-rules`,
        { method: 'PUT', body: { rules: input.rules } },
      ),
    onSuccess: (_data, input) => {
      queryClient.invalidateQueries({ queryKey: ['sampling-rules', input.appId] });
    },
  });
}

export function useRetentionPolicies() {
  return useQuery({
    queryKey: ['retention-policies'],
    queryFn: ({ signal }) => apiRequest<RetentionPoliciesResponse>('/retention-policies', { signal }),
    staleTime: 30_000,
  });
}

export function useSaveRetentionPolicies() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (items: RetentionPolicy[]) =>
      apiRequest<RetentionPoliciesResponse>('/retention-policies', {
        method: 'PUT',
        body: { items },
      }),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['retention-policies'] }),
  });
}

export type { ApiKey };

/**
 * Storage usage of the database and the object store per application/service.
 * The server caches the report for a minute; useRefreshStorageUsage asks for a
 * recomputation (also rate limited server side).
 */
export function useStorageUsage() {
  return useQuery({
    queryKey: ['storage-usage'],
    queryFn: ({ signal }) => apiRequest<StorageUsageResponse>('/storage/usage', { signal }),
    staleTime: MINUTE,
    retry: false,
  });
}

export function useRefreshStorageUsage() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () =>
      apiRequest<StorageUsageResponse>('/storage/usage', { params: { refresh: 'true' } }),
    onSuccess: (fresh) => queryClient.setQueryData(['storage-usage'], fresh),
  });
}
