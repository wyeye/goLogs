package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// DefaultFlushInterval is how often the aggregator overwrites the per-node
// usage_hourly rows (docs/architecture.md §3.2: "每 10s").
const DefaultFlushInterval = 10 * time.Second

// finalFlushTimeout bounds the flush performed when Run's context is cancelled.
const finalFlushTimeout = 15 * time.Second

// DefaultMaxUsageRows bounds the in-memory (app, service, hour) counters. With
// ingest.max_services_per_app the natural size is apps × services × 2 hours; the
// budget is a safety net against an application that keeps inventing names
// (R1-004).
const DefaultMaxUsageRows = 200_000

// ServiceIDResolver resolves (app, service) to a service id, inserting the
// service when it is unknown. *Registry implements it.
type ServiceIDResolver interface {
	ServiceID(ctx context.Context, appID int64, service string) (int64, error)
}

// UsageAggregatorConfig configures a UsageAggregator.
type UsageAggregatorConfig struct {
	// NodeID identifies this collector node in usage_hourly.node_id. Required.
	NodeID string
	// FlushInterval is the flush period (default DefaultFlushInterval).
	FlushInterval time.Duration
	// Location is bucket_tz, used to align hour buckets (default UTC).
	Location *time.Location
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives flush errors; optional.
	Logger *slog.Logger
	// Tick, when non-nil, replaces the wall-clock ticker of Run (tests).
	Tick <-chan time.Time
	// MaxRows bounds the in-memory (app, service, hour) counters (default
	// DefaultMaxUsageRows). New counters are dropped (and counted) above it.
	MaxRows int
	// OnRowsDropped is called with the number of dropped counters; optional.
	OnRowsDropped func(n int)
}

func (c UsageAggregatorConfig) withDefaults() UsageAggregatorConfig {
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultFlushInterval
	}
	if c.Location == nil {
		c.Location = time.UTC
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.MaxRows <= 0 {
		c.MaxRows = DefaultMaxUsageRows
	}
	return c
}

// usageKey identifies one in-memory cumulative counter.
type usageKey struct {
	appID   int64
	service string
	hourUS  int64
}

// usageEntry is the in-memory absolute total of one (app, service, hour).
type usageEntry struct {
	row     catalog.UsageRow
	flushed bool
}

// UsageAggregator accumulates ingestion/domain.UsageDelta values and overwrites
// absolute per-node totals in usage_hourly every FlushInterval
// (docs/decisions.md D-11). Counters of the current and previous hour are kept
// in memory, so a flush is idempotent and an hour that is no longer reported is
// dropped only after it was written at least once.
type UsageAggregator struct {
	cfg      UsageAggregatorConfig
	repo     catalog.UsageRepository
	resolver ServiceIDResolver

	mu   sync.Mutex
	rows map[usageKey]*usageEntry

	statsMu sync.Mutex
	flushes uint64
	written uint64
	errors  uint64
	dropped uint64
}

var _ ingestiondomain.UsageSink = (*UsageAggregator)(nil)

// UsageStats is a snapshot of the aggregator counters (observability).
type UsageStats struct {
	Flushes uint64
	Rows    uint64
	Errors  uint64
	// Dropped counts usage counters that were not recorded because the row
	// budget (config MaxRows) was full.
	Dropped uint64
}

// NewUsageAggregator returns an aggregator writing through repo and resolving
// service ids through resolver.
func NewUsageAggregator(cfg UsageAggregatorConfig, repo catalog.UsageRepository, resolver ServiceIDResolver) (*UsageAggregator, error) {
	if repo == nil {
		return nil, errors.New("catalog: nil UsageRepository")
	}
	if resolver == nil {
		return nil, errors.New("catalog: nil ServiceIDResolver")
	}
	if cfg.NodeID == "" {
		return nil, errors.New("catalog: empty usage NodeID")
	}
	return &UsageAggregator{
		cfg:      cfg.withDefaults(),
		repo:     repo,
		resolver: resolver,
		rows:     make(map[usageKey]*usageEntry),
	}, nil
}

// Record accumulates one usage delta. It is goroutine-safe and never blocks on
// IO (ingestion calls it on the hot path).
func (a *UsageAggregator) Record(d ingestiondomain.UsageDelta) {
	if d.Service == "" || d.HourUS <= 0 {
		return
	}
	key := usageKey{appID: d.AppID, service: d.Service, hourUS: d.HourUS}
	a.mu.Lock()
	e, ok := a.rows[key]
	if !ok {
		if len(a.rows) >= a.cfg.MaxRows {
			a.mu.Unlock()
			a.countDropped(1)
			return
		}
		e = &usageEntry{row: catalog.UsageRow{
			HourUS: key.hourUS,
			NodeID: a.cfg.NodeID,
			AppID:  key.appID,
		}}
		a.rows[key] = e
	}
	e.row.Records += d.Records
	e.row.Bytes += d.Bytes
	e.row.DroppedRecords += d.DroppedRecords
	e.row.DroppedBytes += d.DroppedBytes
	e.row.WarnCount += d.WarnCount
	e.row.ErrorCount += d.ErrorCount
	a.mu.Unlock()
}

// Flush writes the current absolute totals. Rows of the current and previous
// hour are always rewritten; rows of older hours are written once more (if that
// never succeeded) and then dropped. Only the rows that were written are marked
// as such, so a failed flush is retried by the next one.
func (a *UsageAggregator) Flush(ctx context.Context) error {
	now := a.cfg.Clock.Now()
	currentHour := catalog.HourStartUS(now.UnixMicro(), a.cfg.Location)
	a.mu.Lock()
	type pending struct {
		key usageKey
		e   *usageEntry
		// row is a snapshot of e.row taken while a.mu is held: Record mutates
		// the live row under the same lock, so copying it after unlocking would
		// be a data race (HI-13).
		row catalog.UsageRow
	}
	todo := make([]pending, 0, len(a.rows))
	for k, e := range a.rows {
		if k.hourUS+2*catalog.HourUS <= currentHour && e.flushed {
			delete(a.rows, k) // finalized: two hours old and already written
			continue
		}
		todo = append(todo, pending{key: k, e: e, row: e.row})
	}
	a.mu.Unlock()
	if len(todo) == 0 {
		return nil
	}

	rows := make([]catalog.UsageRow, 0, len(todo))
	owner := make([]pending, 0, len(todo))
	var resolveErr error
	// Resolve every (app, service) once per flush instead of once per hour row:
	// a busy service has two live hour buckets, so this halves the metadata
	// statements (R1-004).
	resolved := make(map[usageKey]int64, len(todo))
	for _, p := range todo {
		resolveKey := usageKey{appID: p.key.appID, service: p.key.service}
		if id, ok := resolved[resolveKey]; ok {
			row := p.row
			row.ServiceID = id
			row.UpdatedUS = now.UnixMicro()
			rows = append(rows, row)
			owner = append(owner, p)
			continue
		}
		serviceID, err := a.resolver.ServiceID(ctx, p.key.appID, p.key.service)
		if err != nil {
			a.countError()
			a.logError("resolve service id", p.key.service, err)
			if resolveErr == nil {
				resolveErr = err
			}
			continue
		}
		resolved[resolveKey] = serviceID
		row := p.row
		row.ServiceID = serviceID
		row.UpdatedUS = now.UnixMicro()
		rows = append(rows, row)
		owner = append(owner, p)
	}
	if len(rows) == 0 {
		if resolveErr != nil {
			return fmt.Errorf("catalog: usage flush: %w", resolveErr)
		}
		return nil
	}
	if err := a.repo.UpsertNodeHourly(ctx, rows); err != nil {
		a.countError()
		return fmt.Errorf("catalog: usage flush: %w", err)
	}
	a.mu.Lock()
	for _, p := range owner {
		p.e.flushed = true
		p.e.row.UpdatedUS = now.UnixMicro()
	}
	for _, p := range owner {
		if p.key.hourUS+2*catalog.HourUS <= currentHour {
			delete(a.rows, p.key)
		}
	}
	a.mu.Unlock()
	a.statsMu.Lock()
	a.flushes++
	a.written += uint64(len(rows))
	a.statsMu.Unlock()
	if resolveErr != nil {
		// The written rows are safe; the skipped ones are retried next flush.
		return fmt.Errorf("catalog: usage flush: %w", resolveErr)
	}
	return nil
}

// Run flushes every FlushInterval until ctx is cancelled, then performs one
// final flush with a fresh timeout so a graceful shutdown does not lose the last
// window. It returns nil on a clean cancellation.
func (a *UsageAggregator) Run(ctx context.Context) error {
	var tick <-chan time.Time
	if a.cfg.Tick != nil {
		tick = a.cfg.Tick
	} else {
		t := time.NewTicker(a.cfg.FlushInterval)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalFlushTimeout)
			err := a.Flush(fctx)
			cancel()
			if err != nil {
				a.logError("final flush", "", err)
				return err
			}
			return nil
		case <-tick:
			if err := a.Flush(ctx); err != nil {
				a.logError("flush", "", err)
			}
		}
	}
}

// Stats returns a snapshot of the aggregator counters.
func (a *UsageAggregator) Stats() UsageStats {
	a.statsMu.Lock()
	defer a.statsMu.Unlock()
	return UsageStats{Flushes: a.flushes, Rows: a.written, Errors: a.errors, Dropped: a.dropped}
}

// PendingRows reports how many hour counters are held in memory.
func (a *UsageAggregator) PendingRows() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.rows)
}

// countDropped records counters that did not fit into the row budget.
func (a *UsageAggregator) countDropped(n int) {
	if n <= 0 {
		return
	}
	a.statsMu.Lock()
	a.dropped += uint64(n)
	a.statsMu.Unlock()
	if a.cfg.OnRowsDropped != nil {
		a.cfg.OnRowsDropped(n)
	}
	if a.cfg.Logger != nil {
		a.cfg.Logger.Warn("catalog: usage row budget exhausted, dropping new counters",
			"dropped", n, "budget", a.cfg.MaxRows)
	}
}

func (a *UsageAggregator) countError() {
	a.statsMu.Lock()
	a.errors++
	a.statsMu.Unlock()
}

func (a *UsageAggregator) logError(op, service string, err error) {
	if a.cfg.Logger == nil {
		return
	}
	a.cfg.Logger.Warn("catalog: usage aggregator", "op", op, "service", service, "node", a.cfg.NodeID, "err", err)
}
