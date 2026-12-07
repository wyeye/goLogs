// Package hotlog implements the hot log day-table repository on MySQL 8.0
// (development/CI) and GoldenDB (production): log_hot_YYYYMMDD tables holding
// the WARN+ records, selected by event time and bucketed by receive day
// (docs/storage.md §3.3, §4).
//
// This file holds the TableRouter, which maps an event-time query window to the
// candidate receive-day tables. It is shared with the tracing hot-span
// repository (package hotspan).
package hotlog

import (
	"errors"
	"fmt"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Time-correction bounds the collector applies to event times
// (docs/architecture.md §9): an event time lies in [recv-24h, recv+5min]. The
// router widens an event-time window by exactly these amounts to find every
// receive day that may hold matching rows (docs/storage.md §4.3).
const (
	// PastSkew is how far an event time may precede its receive time (ts_past_skew).
	PastSkew = 24 * time.Hour
	// FutureSkew is how far an event time may follow its receive time (ts_future_skew).
	FutureSkew = 5 * time.Minute
)

// DefaultMaxTables bounds the number of candidate day tables of one query. It is
// a safety valve only: the query window policy (docs/api.md §2) keeps real
// windows at a handful of days.
const DefaultMaxTables = 400

// ErrTooManyTables is returned by Tables when the window spans more candidate
// day tables than the router allows.
var ErrTooManyTables = errors.New("hotlog: query window spans too many day tables")

// RouterConfig configures a Router.
type RouterConfig struct {
	// Prefix is the day-table prefix: sqldb.PrefixLogHot or sqldb.PrefixSpanHot.
	Prefix string
	// Location is bucket_tz, the time zone the day tables are bucketed in
	// (nil means Asia/Shanghai, the configured default).
	Location *time.Location
	// RetentionDays clamps the candidate tables to the last n days (including
	// today); 0 means no clamp. Days dropped by retention are not queried.
	RetentionDays int
	// MaxTables overrides DefaultMaxTables.
	MaxTables int
	// Clock provides "today" for the retention clamp (nil means SystemClock).
	Clock kernel.Clock
}

// defaultBucketTZ is the bucket_tz default (docs/architecture.md §9).
const defaultBucketTZ = "Asia/Shanghai"

// Router maps event times and event-time windows to hot day tables
// (docs/storage.md §4.3).
type Router struct {
	prefix        string
	loc           *time.Location
	retentionDays int
	maxTables     int
	clock         kernel.Clock
}

// NewRouter validates cfg and returns a Router. It performs no I/O.
func NewRouter(cfg RouterConfig) (*Router, error) {
	if cfg.Prefix == "" {
		return nil, errors.New("hotlog: router prefix is required")
	}
	if err := sqldb.ValidateTableName(cfg.Prefix + "20060102"); err != nil {
		return nil, fmt.Errorf("hotlog: router prefix %q: %w", cfg.Prefix, err)
	}
	loc := cfg.Location
	if loc == nil {
		l, err := time.LoadLocation(defaultBucketTZ)
		if err != nil {
			return nil, fmt.Errorf("hotlog: load bucket_tz %q: %w", defaultBucketTZ, err)
		}
		loc = l
	}
	if cfg.RetentionDays < 0 {
		return nil, fmt.Errorf("hotlog: negative retention days %d", cfg.RetentionDays)
	}
	maxTables := cfg.MaxTables
	if maxTables == 0 {
		maxTables = DefaultMaxTables
	}
	if maxTables < 0 {
		return nil, fmt.Errorf("hotlog: negative MaxTables %d", maxTables)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	return &Router{
		prefix:        cfg.Prefix,
		loc:           loc,
		retentionDays: cfg.RetentionDays,
		maxTables:     maxTables,
		clock:         clock,
	}, nil
}

// Prefix returns the day-table prefix.
func (r *Router) Prefix() string { return r.prefix }

// Location returns bucket_tz.
func (r *Router) Location() *time.Location { return r.loc }

// Table returns the day table that stores a row received at recvUS: the receive
// calendar day in bucket_tz (docs/storage.md §3.3). This is the write route.
func (r *Router) Table(recvUS int64) string {
	return sqldb.DayTableName(r.prefix, time.UnixMicro(recvUS).UTC(), r.loc)
}

// RouteWrite is Table under the name used by docs/domain-model.md §4: the write
// route of a record, i.e. the day table of its receive time.
func (r *Router) RouteWrite(recvUS int64) string { return r.Table(recvUS) }

// Tables returns the candidate day tables of the event-time window [fromUS, toUS),
// in ascending day order (docs/storage.md §4.3): every receive day covering
// [from-5min, to+24h), clamped to the retention period when configured.
//
// It returns nil (and no error) for an empty window (fromUS >= toUS).
func (r *Router) Tables(fromUS, toUS int64) ([]string, error) {
	if fromUS >= toUS {
		return nil, nil
	}
	// Widen by the time-correction bounds: a matching row's receive time lies in
	// [ts-24h-? , ts+5min]; inverting, a row received at recv can carry an event
	// time in [recv-24h, recv+5min]. So the receive days that can hold an event
	// in [from, to) are the days of [from-5min, to+24h).
	lo := fromUS - FutureSkew.Microseconds()
	hi := toUS + PastSkew.Microseconds()
	if r.retentionDays > 0 {
		minUS := r.retentionFloorUS()
		if lo < minUS {
			lo = minUS
		}
		if lo >= hi {
			return nil, nil
		}
	}
	tables := sqldb.DayTables(r.prefix, time.UnixMicro(lo).UTC(), time.UnixMicro(hi).UTC(), r.loc)
	if r.maxTables > 0 && len(tables) > r.maxTables {
		return nil, fmt.Errorf("%w: [%d,%d) spans %d days (max %d)",
			ErrTooManyTables, fromUS, toUS, len(tables), r.maxTables)
	}
	return tables, nil
}

// retentionFloorUS returns the bucket_tz midnight of the oldest retained day:
// today - RetentionDays days.
func (r *Router) retentionFloorUS() int64 {
	now := r.clock.Now().In(r.loc)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, r.loc)
	return day.AddDate(0, 0, -r.retentionDays).UnixMicro()
}

// DayStart returns the bucket_tz midnight of the calendar day containing t.
func (r *Router) DayStart(t time.Time) time.Time {
	in := t.In(r.loc)
	return time.Date(in.Year(), in.Month(), in.Day(), 0, 0, 0, 0, r.loc)
}
