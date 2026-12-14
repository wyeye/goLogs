// Response shapes of the goLogs query/admin API v1 (docs/api.md).
// These mirror the mock server in `web/mock` and the Go query API.

export type Level = 'DEBUG' | 'INFO' | 'WARN' | 'ERROR' | 'FATAL';
export type LogPath = 'hot' | 'cold' | 'mixed';
// Additive warning codes (docs/api.md §3.1): clients must ignore unknown values.
// - segments_skipped: some S3 segments could not be read and were skipped, the
//   page may be incomplete (count in stats.skipped_segments)
// - spans_truncated: a trace hit the per-trace span cap (incomplete=true)
export type WarningCode =
  | 'window_clamped'
  | 'recent_gap'
  | 'scan_truncated'
  | 'segments_skipped'
  | 'spans_truncated'
  | 'cold_unavailable';

export type SpanStatus = 'OK' | 'ERROR' | 'UNSET';
export type Order = 'desc' | 'asc';

export interface LogError {
  type?: string;
  message?: string;
  stack?: string;
}

export interface LogRecord {
  id: string;
  ts_us: number;
  level: Level;
  service: string;
  instance: string;
  trace_id: string;
  span_id: string;
  logger?: string;
  thread?: string;
  caller?: string;
  msg: string;
  fields?: Record<string, unknown>;
  error?: LogError | null;
  flags?: Record<string, boolean>;
}

export interface QueryWindow {
  from_us: number;
  to_us: number;
  clamped: boolean;
}

export interface QueryStats {
  path: LogPath | string;
  scanned_segments?: number;
  scanned_bytes?: number;
  pruned_segments?: number;
  elapsed_ms: number;
  scan_truncated?: boolean;
  /** Unreadable S3 segments skipped by the cold path (warning segments_skipped). */
  skipped_segments?: number;
}

/**
 * Range where records below `min_level` may be missing until the segment is
 * sealed (docs/api.md §3.1, warning `recent_gap`).
 */
export interface RecentGap {
  from_us: number;
  to_us: number;
  min_level: Level;
}

export interface LogSearchResponse {
  items: LogRecord[];
  next_cursor: string | null;
  window: QueryWindow;
  stats: QueryStats;
  warnings: WarningCode[];
  /** Present exactly when `warnings` contains `recent_gap`. */
  recent_gap?: RecentGap;
}

export interface LogContextResponse {
  anchor_id: string;
  scope: 'instance' | 'service' | 'trace';
  window: QueryWindow;
  items: LogRecord[];
}

export interface LogPointHints {
  service?: string;
  ts_us?: number;
}

export interface TraceSummary {
  trace_id: string;
  root_service: string;
  root_name: string;
  start_us: number;
  duration_us: number;
  status: SpanStatus;
  /**
   * Additive multi-service fields (optional for older servers): total spans,
   * distinct services (sorted, <=20) and the number of ERROR spans anywhere in
   * the trace. `status` remains the ROOT span status.
   */
  span_count?: number;
  services?: string[];
  error_count?: number;
}

/** Per-service aggregate of a trace (additive, docs/api.md §4.2). */
export interface TraceServiceStat {
  service: string;
  span_count: number;
  error_count: number;
  busy_us: number;
}

/** Cross-service parent -> child aggregate of a trace (additive). */
export interface TraceEdge {
  from: string;
  to: string;
  calls: number;
  errors: number;
  total_us: number;
}

/**
 * Remote-call CLIENT span without a child span in the trace (additive):
 * the downstream service is not instrumented, dropped by sampling or has not
 * reported yet. `peer` is peer.service, else net.peer.name, else ''.
 */
export interface UnreportedCall {
  span_id: string;
  service: string;
  name: string;
  peer: string;
}

export interface TraceListResponse {
  items: TraceSummary[];
  next_cursor: string | null;
  window: QueryWindow;
  stats: QueryStats;
  warnings: WarningCode[];
}

export interface Span {
  span_id: string;
  parent_span_id: string;
  service: string;
  instance: string;
  name: string;
  kind: string;
  start_us: number;
  duration_us: number;
  self_us: number;
  offset_us: number;
  depth: number;
  status: SpanStatus;
  status_message?: string;
  attrs?: Record<string, unknown>;
}

export interface TraceDetail {
  trace_id: string;
  start_us: number;
  duration_us: number;
  span_count: number;
  services: string[];
  status: SpanStatus;
  incomplete: boolean;
  orphan_count: number;
  spans: Span[];
  stats: {
    path: string;
    scanned_segments: number;
    elapsed_ms: number;
  };
  /** Additive degraded-path warnings (docs/api.md §4.2; unknown codes ignored). */
  warnings?: WarningCode[];
  /** Additive multi-service aggregates; older servers omit all three. */
  error_count?: number;
  service_stats?: TraceServiceStat[];
  edges?: TraceEdge[];
  unreported_calls?: UnreportedCall[];
}

export interface ServiceSummary {
  name: string;
  log_count: number;
  error_count: number;
  warn_count: number;
  last_seen_us: number;
  /** All instance identities ever registered (historical included). */
  instance_count: number;
  /**
   * Additive windowed count (docs/api.md §5): instances seen in the selected
   * window. Kubernetes pod names change on every restart, so the overview
   * shows this instead of the all-time total.
   */
  active_instance_count?: number;
  langs: string[];
}

export interface ServiceListResponse {
  items: ServiceSummary[];
  window: QueryWindow;
  warnings: WarningCode[];
}

export interface InstanceSummary {
  name: string;
  host?: string;
  version: string;
  lang: string;
  sdk: string;
  last_seen_us: number;
  log_count: number;
}

export interface InstanceListResponse {
  service: string;
  items: InstanceSummary[];
}

export interface StatsPoint {
  ts_us: number;
  log_count: number;
  bytes: number;
  warn_count: number;
  error_count: number;
}

export interface StatsOverviewResponse {
  step: string;
  service: string | null;
  series: StatsPoint[];
  window: QueryWindow;
  warnings: WarningCode[];
}

export type AppStatus = 'ACTIVE' | 'DISABLED';
export type KeyStatus = 'ACTIVE' | 'REVOKED';

export interface Quota {
  daily_bytes: number | null;
  rate_bps: number | null;
}

export interface ApiKey {
  id: string;
  app_id: string;
  prefix: string;
  status: KeyStatus;
  created_us: number;
  revoked_us?: number;
  /** Last successful authentication, epoch microseconds; absent/null = never. */
  last_used_us?: number | null;
}

export interface App {
  id: string;
  name: string;
  status: AppStatus;
  quota: Quota;
  created_us: number;
  keys: ApiKey[];
}

export interface AppListResponse {
  items: App[];
}

export interface CreateKeyResponse {
  key: ApiKey;
  plaintext: string;
}

export type SamplingAction = 'KEEP' | 'DROP' | 'SAMPLE';

export interface LevelRange {
  min: Level;
  max: Level;
}

export interface SamplingRule {
  id?: string;
  priority: number;
  service?: string;
  level_range: LevelRange;
  action: SamplingAction;
  ratio_ppm?: number;
}

export interface SamplingRulesResponse {
  rules: SamplingRule[];
}

export interface RetentionScope {
  app_id?: string;
  service?: string;
}

export interface RetentionPolicy {
  id?: string;
  scope: RetentionScope;
  hot_days: number;
  cold_days: number;
  hot_min_level: Level;
}

export interface RetentionPoliciesResponse {
  items: RetentionPolicy[];
}

export interface ChunkSummary {
  segment_id: string;
  kind: string;
  service: string;
  bucket_start_us: number;
  min_ts_us: number;
  max_ts_us: number;
  rows: number;
  raw_bytes: number;
  stored_bytes: number;
  s3_key: string;
  state: string;
}

export interface ChunkListResponse {
  items: ChunkSummary[];
  window: QueryWindow;
  warnings: WarningCode[];
}

export interface DdlStatement {
  action: string;
  kind: string;
  table: string;
  sql: string;
}

export interface DdlPlanResponse {
  days: number;
  from_date: string;
  to_date: string;
  statements: DdlStatement[];
}

export interface HealthResponse {
  status: string;
  version?: string;
}

/** Error envelope returned by the API (api.md §1.1). */
export interface ApiErrorBody {
  error: {
    code: string;
    message: string;
    details?: unknown;
  };
}

/**
 * GET /api/v1/system/info (console token auth). Older servers may answer 404;
 * the UI then hides the optional fields and never blocks.
 */
export interface SystemInfoRetention {
  hot_days: number;
  cold_days: number;
  hot_min_level: Level;
}

export interface SystemInfo {
  version: string;
  node_id: string;
  roles: string[];
  server_time_us: number;
  bucket_tz: string;
  retention: SystemInfoRetention;
  query?: { seal_lag_seconds?: number };
  chunker?: { segment_max_age_seconds?: number };
}

/** GET /api/v1/storage/usage (docs/api.md §6.5). All sizes are bytes. */
export interface StorageTotals {
  database_bytes: number;
  object_store_bytes: number;
  /** Persistent storage: database + object store. */
  total_bytes: number;
  /** Redis used_memory, reported beside (not inside) total_bytes. */
  redis_memory_bytes: number;
}

export interface StorageRedisStream {
  stream: 'buf' | 'hot';
  partition: number;
  entries: number;
  bytes: number;
}

export interface StorageRedis {
  available: boolean;
  error?: string;
  used_bytes: number;
  rss_bytes: number;
  peak_bytes: number;
  /** maxmemory; 0 means unlimited. */
  max_bytes: number;
  keys: number;
  stream_bytes: number;
  stream_entries: number;
  /** used - streams: dedupe/quota/tail/lease keys, overhead, other tenants. */
  other_bytes: number;
  streams: StorageRedisStream[];
}

export interface StorageCategory {
  tables: number;
  rows: number;
  total_bytes: number;
}

export interface StorageTable {
  name: string;
  kind: 'hot_log' | 'hot_span' | 'meta';
  rows: number;
  data_bytes: number;
  index_bytes: number;
  total_bytes: number;
}

export interface StorageDatabase {
  available: boolean;
  dialect: string;
  error?: string;
  total_bytes: number;
  data_bytes: number;
  index_bytes: number;
  hot_logs: StorageCategory;
  hot_spans: StorageCategory;
  meta: StorageCategory;
  tables: StorageTable[];
}

export interface StorageKind {
  stored_bytes: number;
  raw_bytes: number;
  segments: number;
  rows: number;
}

export interface StorageObjectStore {
  available: boolean;
  type: 's3' | 'local';
  error?: string;
  stored_bytes: number;
  raw_bytes: number;
  segments: number;
  rows: number;
  pending_delete_bytes: number;
  pending_delete_segments: number;
  logs: StorageKind;
  spans: StorageKind;
  disk?: { total_bytes: number; free_bytes: number };
}

export interface StorageServiceUsage {
  service: string;
  object_bytes: number;
  object_raw_bytes: number;
  object_segments: number;
  object_rows: number;
  pending_delete_bytes: number;
  db_bytes: number;
  db_rows: number;
  total_bytes: number;
  /** > 1: the name is registered under several applications. */
  shared_by_apps?: number;
}

export interface StorageAppUsage {
  /** Empty for the unattributed bucket. */
  app_id: string;
  name: string;
  object_bytes: number;
  pending_delete_bytes: number;
  object_segments: number;
  db_bytes: number;
  total_bytes: number;
  services: StorageServiceUsage[];
}

export interface StorageUsageResponse {
  generated_us: number;
  totals: StorageTotals;
  database: StorageDatabase;
  object_store: StorageObjectStore;
  redis: StorageRedis;
  apps: StorageAppUsage[];
  unattributed: StorageAppUsage;
  warnings: string[];
}
