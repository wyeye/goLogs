package application

// Report is the exact JSON body of GET /api/v1/storage/usage
// (web/src/api/types.ts StorageUsageResponse). Sizes are bytes.
type Report struct {
	// GeneratedUS is when the report was computed (UTC µs); a cached report keeps
	// its original time.
	GeneratedUS int64            `json:"generated_us"`
	Totals      Totals           `json:"totals"`
	Database    DatabaseUsage    `json:"database"`
	ObjectStore ObjectStoreUsage `json:"object_store"`
	// Redis is memory, not persistent storage, and cannot be attributed to
	// applications (the buffer streams mix every application's records).
	Redis RedisUsage `json:"redis"`
	// Apps lists every registered application, largest first.
	Apps []AppUsage `json:"apps"`
	// Unattributed is the usage of service names that belong to no or to several
	// applications.
	Unattributed AppUsage `json:"unattributed"`
	// Warnings lists machine readable degradations of this report.
	Warnings []string `json:"warnings"`
}

// Totals sums the two stores.
type Totals struct {
	DatabaseBytes    int64 `json:"database_bytes"`
	ObjectStoreBytes int64 `json:"object_store_bytes"`
	// TotalBytes is database + object store (persistent storage only).
	TotalBytes int64 `json:"total_bytes"`
	// RedisMemoryBytes is the Redis used_memory, reported next to, not in, the
	// persistent total.
	RedisMemoryBytes int64 `json:"redis_memory_bytes"`
}

// DatabaseUsage is the relational store footprint (engine statistics).
type DatabaseUsage struct {
	Available  bool   `json:"available"`
	Dialect    string `json:"dialect"`
	Error      string `json:"error,omitempty"`
	TotalBytes int64  `json:"total_bytes"`
	DataBytes  int64  `json:"data_bytes"`
	IndexBytes int64  `json:"index_bytes"`
	// HotLogs and HotSpans are the daily hot tables, Meta every other table
	// (apps, keys, catalog, usage_hourly, chunk_manifest, ...).
	HotLogs  CategoryUsage `json:"hot_logs"`
	HotSpans CategoryUsage `json:"hot_spans"`
	Meta     CategoryUsage `json:"meta"`
	// Tables lists the largest tables.
	Tables []TableUsage `json:"tables"`
}

// CategoryUsage sums a group of tables.
type CategoryUsage struct {
	Tables     int   `json:"tables"`
	Rows       int64 `json:"rows"`
	TotalBytes int64 `json:"total_bytes"`
}

// TableUsage is one table.
type TableUsage struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Rows       int64  `json:"rows"`
	DataBytes  int64  `json:"data_bytes"`
	IndexBytes int64  `json:"index_bytes"`
	TotalBytes int64  `json:"total_bytes"`
}

// ObjectStoreUsage is the segment footprint in S3 or the local directory.
type ObjectStoreUsage struct {
	Available bool `json:"available"`
	// Type is "s3" or "local".
	Type  string `json:"type"`
	Error string `json:"error,omitempty"`
	// StoredBytes is the size of the live (COMMITTED) objects, RawBytes their
	// uncompressed size.
	StoredBytes int64 `json:"stored_bytes"`
	RawBytes    int64 `json:"raw_bytes"`
	Segments    int64 `json:"segments"`
	Rows        int64 `json:"rows"`
	// PendingDelete* are superseded (COMPACTED) objects that stay until the
	// Janitor's grace period is over.
	PendingDeleteBytes    int64     `json:"pending_delete_bytes"`
	PendingDeleteSegments int64     `json:"pending_delete_segments"`
	Logs                  KindUsage `json:"logs"`
	Spans                 KindUsage `json:"spans"`
	// Disk is the capacity of the file system of a local store.
	Disk *DiskUsage `json:"disk,omitempty"`
}

// KindUsage is the live footprint of one segment kind.
type KindUsage struct {
	StoredBytes int64 `json:"stored_bytes"`
	RawBytes    int64 `json:"raw_bytes"`
	Segments    int64 `json:"segments"`
	Rows        int64 `json:"rows"`
}

// DiskUsage is the capacity of a local store's file system.
type DiskUsage struct {
	TotalBytes int64 `json:"total_bytes"`
	FreeBytes  int64 `json:"free_bytes"`
}

// AppUsage is the usage of one application and its services.
type AppUsage struct {
	// AppID is a decimal string; empty for the unattributed bucket.
	AppID string `json:"app_id"`
	Name  string `json:"name"`
	// ObjectBytes is exact (segment manifest); DBBytes is an estimate (hot table
	// size split by row share).
	ObjectBytes        int64          `json:"object_bytes"`
	PendingDeleteBytes int64          `json:"pending_delete_bytes"`
	ObjectSegments     int64          `json:"object_segments"`
	DBBytes            int64          `json:"db_bytes"`
	TotalBytes         int64          `json:"total_bytes"`
	Services           []ServiceUsage `json:"services"`
}

// ServiceUsage is the usage of one service.
type ServiceUsage struct {
	Service            string `json:"service"`
	ObjectBytes        int64  `json:"object_bytes"`
	ObjectRawBytes     int64  `json:"object_raw_bytes"`
	ObjectSegments     int64  `json:"object_segments"`
	ObjectRows         int64  `json:"object_rows"`
	PendingDeleteBytes int64  `json:"pending_delete_bytes"`
	DBBytes            int64  `json:"db_bytes"`
	DBRows             int64  `json:"db_rows"`
	TotalBytes         int64  `json:"total_bytes"`
	// SharedByApps > 1 means the name is registered under several applications.
	SharedByApps int `json:"shared_by_apps,omitempty"`
}

// RedisUsage is the memory footprint of the Redis instance.
type RedisUsage struct {
	Available bool   `json:"available"`
	Error     string `json:"error,omitempty"`
	// UsedBytes is used_memory of the whole instance (every key, every tenant),
	// RSSBytes the resident set, PeakBytes the peak, MaxBytes maxmemory (0 =
	// unlimited).
	UsedBytes int64 `json:"used_bytes"`
	RSSBytes  int64 `json:"rss_bytes"`
	PeakBytes int64 `json:"peak_bytes"`
	MaxBytes  int64 `json:"max_bytes"`
	// Keys is the number of keys of the instance.
	Keys int64 `json:"keys"`
	// StreamBytes is the sampled size of the durable buffer streams,
	// StreamEntries their entry count.
	StreamBytes   int64 `json:"stream_bytes"`
	StreamEntries int64 `json:"stream_entries"`
	// OtherBytes is UsedBytes - StreamBytes: dedupe, quota, live-tail and lease
	// keys, Redis overhead, and any other tenant of a shared instance. It is not
	// enumerated key by key.
	OtherBytes int64 `json:"other_bytes"`
	// Streams lists the non-empty buffer streams, largest first.
	Streams []StreamUsage `json:"streams"`
}

// StreamUsage is one buffer stream.
type StreamUsage struct {
	// Stream is "buf" (full) or "hot" (WARN+ subset).
	Stream    string `json:"stream"`
	Partition int    `json:"partition"`
	Entries   int64  `json:"entries"`
	Bytes     int64  `json:"bytes"`
}
