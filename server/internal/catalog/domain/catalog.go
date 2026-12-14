// Package domain (catalog) holds the Catalog bounded context: service and
// instance discovery plus the per node hourly usage counters
// (docs/domain-model.md §2 Service, docs/storage.md §3.1 usage_hourly).
//
// The read models (ServiceSummary, InstanceSummary, StatsPoint) mirror the Web
// UI contract in web/src/api/types.ts so the Query context can re-use them
// verbatim.
package domain

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Limits of the service/instance namespace (docs/ddl/mysql/001_meta.sql).
const (
	// MaxServiceNameLen is the maximum service name length in bytes
	// (service.name VARCHAR(128)).
	MaxServiceNameLen = 128
	// MaxInstanceNameLen is the maximum instance name length in bytes
	// (service_instance.instance VARCHAR(128)).
	MaxInstanceNameLen = 128
	// MaxAttributeLen caps version/env/host/lang/sdk values when no per-column
	// width is known. Prefer the column widths below.
	MaxAttributeLen = 128
	// Column widths of service_instance (docs/ddl/mysql/001_meta.sql). utf8mb4
	// VARCHAR(n) counts characters, so truncating by n bytes to these widths is
	// always safe; a longer value would fail the INSERT with MySQL error 1406 in
	// strict mode and the instance would never be registered (M11).
	MaxVersionLen = 64
	MaxEnvLen     = 32
	MaxHostLen    = 128
	MaxLangLen    = 16
	MaxSDKLen     = 64
	// MaxInstancesPerService is the instance cardinality cap of one service:
	// reaching it evicts the least recently seen instance instead of failing
	// ingestion, so changing identities (Kubernetes pods) keep registering.
	MaxInstancesPerService = 1000
)

// HourUS is one hour in microseconds. usage_hourly rows are keyed by the start
// of an hour in bucket_tz (docs/storage.md §3.1).
const HourUS int64 = 3600 * 1_000_000

var (
	// ErrNotFound is returned when a service or instance row does not exist.
	ErrNotFound = errors.New("catalog: not found")
	// ErrInvalidService is wrapped by service/instance validation failures.
	ErrInvalidService = errors.New("catalog: invalid service")
	// ErrUnsupportedStep is returned when StatsOverview is asked for a step
	// other than one hour.
	ErrUnsupportedStep = errors.New("catalog: unsupported step (only 1h)")
)

// Service is one row of the service table: a (app, name) pair that has been
// observed at least once. LastSeenUS is monotonic non-decreasing.
type Service struct {
	ID          int64
	AppID       int64
	Name        string
	FirstSeenUS int64
	LastSeenUS  int64
}

// Touch records a sighting: first_seen_us keeps the earliest and last_seen_us
// the latest time seen (monotonic, docs/domain-model.md §2).
func (s *Service) Touch(seenUS int64) {
	if seenUS <= 0 {
		return
	}
	if s.FirstSeenUS == 0 || seenUS < s.FirstSeenUS {
		s.FirstSeenUS = seenUS
	}
	if seenUS > s.LastSeenUS {
		s.LastSeenUS = seenUS
	}
}

// Instance is one row of the service_instance table.
type Instance struct {
	ServiceID   int64
	Instance    string
	Version     string
	Env         string
	Host        string
	Lang        string
	SDK         string
	FirstSeenUS int64
	LastSeenUS  int64
}

// Attributes returns the descriptive (non-identity, non-timestamp) fields.
type Attributes struct {
	Version, Env, Host, Lang, SDK string
}

// Attributes returns the descriptive fields of the instance.
func (i Instance) Attributes() Attributes {
	return Attributes{Version: i.Version, Env: i.Env, Host: i.Host, Lang: i.Lang, SDK: i.SDK}
}

// Touch records a sighting of the instance and merges non-empty attributes:
// empty values never overwrite a known value, timestamps stay monotonic.
func (i *Instance) Touch(seenUS int64, attrs Attributes) {
	if seenUS <= 0 {
		seenUS = i.LastSeenUS
	}
	if i.FirstSeenUS == 0 || (seenUS > 0 && seenUS < i.FirstSeenUS) {
		i.FirstSeenUS = seenUS
	}
	if seenUS > i.LastSeenUS {
		i.LastSeenUS = seenUS
	}
	i.Version = mergeAttr(i.Version, attrs.Version)
	i.Env = mergeAttr(i.Env, attrs.Env)
	i.Host = mergeAttr(i.Host, attrs.Host)
	i.Lang = mergeAttr(i.Lang, attrs.Lang)
	i.SDK = mergeAttr(i.SDK, attrs.SDK)
}

// mergeAttr keeps old when new is empty.
func mergeAttr(old, new string) string {
	if new == "" {
		return old
	}
	return new
}

// ValidateServiceName checks a service name (non-empty, <= MaxServiceNameLen
// bytes, no control characters). It trims surrounding spaces in ServiceName.
func ValidateServiceName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidService)
	}
	if len(name) > MaxServiceNameLen {
		return fmt.Errorf("%w: name %q longer than %d bytes", ErrInvalidService, name, MaxServiceNameLen)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: name %q contains control characters", ErrInvalidService, name)
		}
	}
	return nil
}

// NormalizeName trims spaces and truncates a service/instance name to its column
// width. The result may be empty (an empty instance name is allowed and means
// "unknown instance"; an empty service name must be rejected by the caller).
func NormalizeName(name string, maxLen int) string {
	name = strings.TrimSpace(name)
	if len(name) > maxLen {
		name = strings.ToValidUTF8(name[:maxLen], "")
	}
	return name
}

// ValidateInstanceName checks an instance name. It may be empty (the instance is
// unknown) but must not exceed MaxInstanceNameLen bytes nor contain control
// characters.
func ValidateInstanceName(name string) error {
	if len(name) > MaxInstanceNameLen {
		return fmt.Errorf("%w: instance name longer than %d bytes", ErrInvalidService, MaxInstanceNameLen)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: instance name contains control characters", ErrInvalidService)
		}
	}
	return nil
}

// NormalizeAttribute trims and truncates a descriptive attribute value to the
// width of its service_instance column (see MaxVersionLen, MaxEnvLen, ...).
func NormalizeAttribute(v string, maxLen int) string {
	return NormalizeName(v, maxLen)
}

// UsageRow is one row of usage_hourly: the absolute cumulative counters of one
// (service, hour, node) triple (docs/decisions.md D-11). Collectors overwrite
// their own row every flush, so every value is a total, never a delta.
type UsageRow struct {
	ServiceID      int64
	HourUS         int64
	NodeID         string
	AppID          int64
	Records        int64
	Bytes          int64
	DroppedRecords int64
	DroppedBytes   int64
	WarnCount      int64
	ErrorCount     int64
	UpdatedUS      int64
}

// UsageTotals is the SUM over usage_hourly nodes and hours.
type UsageTotals struct {
	Records        int64
	Bytes          int64
	DroppedRecords int64
	DroppedBytes   int64
	WarnCount      int64
	ErrorCount     int64
}

// Add accumulates o into t.
func (t *UsageTotals) Add(o UsageTotals) {
	t.Records += o.Records
	t.Bytes += o.Bytes
	t.DroppedRecords += o.DroppedRecords
	t.DroppedBytes += o.DroppedBytes
	t.WarnCount += o.WarnCount
	t.ErrorCount += o.ErrorCount
}

// UsagePoint is one hour of summed usage (StatsOverview series point).
type UsagePoint struct {
	HourUS         int64
	Records        int64
	Bytes          int64
	DroppedRecords int64
	DroppedBytes   int64
	WarnCount      int64
	ErrorCount     int64
}

// ServiceSummary is one item of GET /services (web/src/api/types.ts
// ServiceSummary plus the Catalog fields the UI does not use yet).
//
// InstanceCount is the number of instance identities ever registered for the
// service (historical included: on Kubernetes the pod name, i.e. the default
// instance, changes on every restart). ActiveInstanceCount counts only the
// instances whose last sighting falls inside the requested window, which is
// what the console shows as "active instances".
type ServiceSummary struct {
	Name                string   `json:"name"`
	AppID               int64    `json:"app_id"`
	Records             int64    `json:"log_count"`
	Bytes               int64    `json:"bytes"`
	WarnCount           int64    `json:"warn_count"`
	ErrorCount          int64    `json:"error_count"`
	InstanceCount       int      `json:"instance_count"`
	ActiveInstanceCount int      `json:"active_instance_count"`
	LastSeenUS          int64    `json:"last_seen_us"`
	Langs               []string `json:"langs"`
}

// InstanceSummary is one item of GET /services/{name}/instances.
//
// usage_hourly has no instance dimension, so LogCount cannot be derived from it
// and is always 0 here; the Query context may fill it from the hot tables.
type InstanceSummary struct {
	Name       string `json:"name"`
	Host       string `json:"host,omitempty"`
	Version    string `json:"version"`
	Lang       string `json:"lang"`
	SDK        string `json:"sdk"`
	LastSeenUS int64  `json:"last_seen_us"`
	LogCount   int64  `json:"log_count"`
}

// StatsPoint is one item of the /stats/overview series.
type StatsPoint struct {
	HourUS     int64 `json:"ts_us"`
	Records    int64 `json:"log_count"`
	Bytes      int64 `json:"bytes"`
	WarnCount  int64 `json:"warn_count"`
	ErrorCount int64 `json:"error_count"`
	Dropped    int64 `json:"dropped"`
}

// ServiceRepository persists services and instances.
type ServiceRepository interface {
	// UpsertService inserts the service when unknown and touches its
	// last_seen_us (monotonic). It returns the service id.
	UpsertService(ctx context.Context, appID int64, name string, seenUS int64) (int64, error)
	// GetService returns one service or ErrNotFound.
	GetService(ctx context.Context, appID int64, name string) (*Service, error)
	// ListServices returns services ordered by (name, app_id); a non-nil appID
	// filters by application.
	ListServices(ctx context.Context, appID *int64) ([]Service, error)
	// UpsertInstance inserts or updates one instance. created reports whether a
	// new row was inserted; when the service already holds
	// MaxInstancesPerService instances the least recently seen one is evicted
	// to make room for the new identity (created=true).
	UpsertInstance(ctx context.Context, inst Instance) (created bool, err error)
	// ListInstances returns the instances of one service ordered by
	// (last_seen_us desc, instance asc).
	ListInstances(ctx context.Context, serviceID int64) ([]Instance, error)
	// ListInstancesByServices returns the instances of several services.
	ListInstancesByServices(ctx context.Context, serviceIDs []int64) ([]Instance, error)
}

// UsageRepository persists and reads usage_hourly.
type UsageRepository interface {
	// UpsertNodeHourly writes absolute per-node totals: every row replaces the
	// stored row of its (service_id, hour_us, node_id) key
	// (docs/decisions.md D-11).
	UpsertNodeHourly(ctx context.Context, rows []UsageRow) error
	// SumByService sums usage_hourly over the nodes and the hours overlapping
	// rng (see HourRange), keyed by service_id. A non-nil appID filters by
	// application.
	SumByService(ctx context.Context, rng kernel.TimeRange, appID *int64) (map[int64]UsageTotals, error)
	// SumByHour sums usage_hourly per hour for the given services over the hours
	// overlapping rng, ordered by hour_us ascending. A nil serviceIDs slice
	// means "all services"; an empty non-nil slice means "no service" and
	// returns no rows (used when a requested service name is unknown).
	SumByHour(ctx context.Context, rng kernel.TimeRange, serviceIDs []int64) ([]UsagePoint, error)
}

// HourStartUS returns the start of the hour containing us in loc (nil means
// UTC). Hour buckets in usage_hourly are aligned to bucket_tz
// (docs/storage.md §3.1).
func HourStartUS(us int64, loc *time.Location) int64 {
	if loc == nil {
		loc = time.UTC
	}
	t := time.UnixMicro(us).In(loc)
	y, m, d := t.Date()
	return time.Date(y, m, d, t.Hour(), 0, 0, 0, loc).UnixMicro()
}

// HourRange expands rng to the whole hour buckets it touches: the start is
// floored to the hour, the end is raised to the next hour. It is the range the
// usage_hourly queries use because a row covers a full hour.
func HourRange(rng kernel.TimeRange, loc *time.Location) kernel.TimeRange {
	from := HourStartUS(rng.FromUS(), loc)
	to := HourStartUS(rng.ToUS(), loc)
	if rng.ToUS() > to {
		to += HourUS
	}
	if to <= from {
		to = from + HourUS
	}
	return kernel.MustTimeRange(from, to)
}

// SortedLangs returns the unique, non-empty langs of insts sorted ascending.
func SortedLangs(insts []Instance) []string {
	set := make(map[string]struct{}, len(insts))
	for _, in := range insts {
		if in.Lang != "" {
			set[in.Lang] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for l := range set {
		out = append(out, l)
	}
	sort.Strings(out)
	return out
}
