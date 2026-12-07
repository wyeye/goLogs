package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/migrations"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Planner defaults.
const (
	// DefaultLookaheadDays is how many future days of hot tables are ensured
	// (docs/architecture.md §9: ddl_lookahead_days = 3).
	DefaultLookaheadDays = 3
	// DefaultWatchInterval is the missing-table巡检 period (hourly).
	DefaultWatchInterval = time.Hour
	// MaxPlanDays caps DDLPlan (a year of day tables plus slack is plenty).
	MaxPlanDays = 400
	// dateLayout is the YYYY-MM-DD layout of from_date/to_date in the API.
	dateLayout = "2006-01-02"
	// daySuffixLayout is the YYYYMMDD layout of day-table suffixes.
	daySuffixLayout = "20060102"
	// expiredDropDays is how many already expired days the DDL plan emits DROP
	// statements for (the two most recent ones, like the UI mock).
	expiredDropDays = 2
)

// DayTableDB is the sqldb surface the planner needs: which of the given tables
// do not exist (sqldb.DB implements it with "SELECT 1 FROM t LIMIT 0", which
// works with a DML-only application account, docs/storage.md §4.2).
type DayTableDB interface {
	CheckTables(ctx context.Context, tables []string) (missing []string, err error)
}

// DayTableCreator creates the hot day tables of the given calendar days (both
// kinds, in loc) with a DDL-capable account. sqldb.DayTableCreator implements it
// over database.ddl_dsn. Every implementation must be idempotent (CREATE TABLE
// IF NOT EXISTS): the planner never asks for anything else.
type DayTableCreator interface {
	EnsureDayTables(ctx context.Context, days []time.Time, loc *time.Location) error
}

// DDLStatement is one entry of a DDL plan (web/src/api/types.ts DdlStatement).
type DDLStatement struct {
	Action string `json:"action"`
	Kind   string `json:"kind"`
	Table  string `json:"table"`
	SQL    string `json:"sql"`
}

// DDLPlan is the DBA script for a range of days: CREATE statements for the day
// tables today..today+Days-1 and DROP statements for the most recently expired
// days (docs/api.md §6 GET /ops/ddl-plan).
type DDLPlan struct {
	Days       int            `json:"days"`
	FromDate   string         `json:"from_date"`
	ToDate     string         `json:"to_date"`
	Statements []string       `json:"statements"`
	Items      []DDLStatement `json:"-"`
}

// TablePlannerConfig configures a TablePlanner.
type TablePlannerConfig struct {
	// DB probes table existence. Required for MissingTables/Watch.
	DB DayTableDB
	// Dialect renders the day-table DDL ("mysql" default, "goldendb",
	// "postgres").
	Dialect string
	// Location is bucket_tz used for the receive-day buckets (default UTC).
	Location *time.Location
	// Creator creates the missing day tables when set (database.ddl_dsn).
	// Only EnsureTables and Watch use it; MissingTables and CheckOnce (the /readyz
	// probe) stay read-only. Nil = the DBA creates the tables.
	Creator DayTableCreator
	// Policies supplies hot_days for the DROP statements (optional; defaults
	// are used when nil).
	Policies PolicyResolver
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger is optional.
	Logger *slog.Logger
	// LookaheadDays is the default number of future days of Watch
	// (default DefaultLookaheadDays).
	LookaheadDays int
	// WatchInterval is the Watch period (default DefaultWatchInterval).
	WatchInterval time.Duration
	// OnMissing is called by Watch with the number of missing tables (the way
	// metrics and /readyz wire the gauge; the package has no Prometheus
	// dependency).
	OnMissing func(n int, tables []string)
}

func (c TablePlannerConfig) withDefaults() (TablePlannerConfig, error) {
	if c.Location == nil {
		c.Location = time.UTC
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.LookaheadDays <= 0 {
		c.LookaheadDays = DefaultLookaheadDays
	}
	if c.WatchInterval <= 0 {
		c.WatchInterval = DefaultWatchInterval
	}
	if _, err := migrations.NormalizeDialect(c.Dialect); err != nil {
		return c, err
	}
	return c, nil
}

// TablePlanner computes which hot day tables must be created or dropped and
// renders the DBA DDL plan (docs/storage.md §4.2, docs/api.md §6).
type TablePlanner struct {
	cfg TablePlannerConfig
}

// NewTablePlanner returns a planner.
func NewTablePlanner(cfg TablePlannerConfig) (*TablePlanner, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &TablePlanner{cfg: cfg}, nil
}

// MissingTables returns the log_hot_/span_hot_ tables of the days
// today..today+lookaheadDays (inclusive) that do not exist, in ascending date
// and kind order. A negative lookahead is rejected.
func (p *TablePlanner) MissingTables(ctx context.Context, now time.Time, lookaheadDays int, loc *time.Location) ([]string, error) {
	if lookaheadDays < 0 {
		return nil, fmt.Errorf("retention: negative lookahead days %d", lookaheadDays)
	}
	if p.cfg.DB == nil {
		return nil, errors.New("retention: table planner has no DayTableDB")
	}
	if loc == nil {
		loc = p.cfg.Location
	}
	candidates := dayTableNames(now, lookaheadDays, loc)
	missing, err := p.cfg.DB.CheckTables(ctx, candidates)
	if err != nil {
		return nil, fmt.Errorf("retention: check day tables: %w", err)
	}
	return missing, nil
}

// CheckOnce runs MissingTables with the configured lookahead and reports the
// result through OnMissing. It is also the /readyz entry point, so it never
// creates anything.
func (p *TablePlanner) CheckOnce(ctx context.Context) ([]string, error) {
	missing, err := p.MissingTables(ctx, p.cfg.Clock.Now(), p.cfg.LookaheadDays, p.cfg.Location)
	if err != nil {
		return nil, err
	}
	p.report(missing)
	return missing, nil
}

// report publishes the missing tables (gauge callback and warning log).
func (p *TablePlanner) report(missing []string) {
	if p.cfg.OnMissing != nil {
		p.cfg.OnMissing(len(missing), missing)
	}
	if len(missing) > 0 && p.cfg.Logger != nil {
		p.cfg.Logger.Warn("retention: hot day tables are missing", "count", len(missing), "tables", missing)
	}
}

// HasCreator reports whether the planner can create missing day tables itself.
func (p *TablePlanner) HasCreator() bool { return p.cfg.Creator != nil }

// EnsureTables creates the missing day tables of today..today+lookaheadDays with
// the configured Creator and returns the tables that are still missing. Without
// a Creator it is MissingTables.
//
// Creation is fail-soft: when the Creator fails (DDL account unreachable, rights
// missing, ...) the error is logged and the still-missing tables are returned,
// exactly as if the DBA had not created them yet. Several nodes may race to
// create the same table; the tables are re-checked after a failure, and a table
// that exists by then counts as created.
func (p *TablePlanner) EnsureTables(ctx context.Context, now time.Time, lookaheadDays int, loc *time.Location) ([]string, error) {
	missing, err := p.MissingTables(ctx, now, lookaheadDays, loc)
	if err != nil || len(missing) == 0 || p.cfg.Creator == nil {
		return missing, err
	}
	if loc == nil {
		loc = p.cfg.Location
	}
	days := p.missingDays(now, lookaheadDays, loc, missing)
	createErr := p.cfg.Creator.EnsureDayTables(ctx, days, loc)
	// Re-check whatever the outcome: it is the source of truth, and it absorbs
	// the race with another node that created the same tables.
	still, err := p.MissingTables(ctx, now, lookaheadDays, loc)
	if err != nil {
		return nil, err
	}
	if p.cfg.Logger != nil {
		created := len(missing) - len(still)
		switch {
		case createErr != nil && len(still) > 0:
			p.cfg.Logger.Error("retention: creating hot day tables with the DDL account failed; "+
				"hand the plan to the DBA (golog-ddl plan) or fix database.ddl_dsn",
				"err", createErr, "created", created, "still_missing", still)
		case created > 0:
			p.cfg.Logger.Info("retention: hot day tables created with the DDL account",
				"created", created, "days", len(days))
		}
	}
	return still, nil
}

// missingDays returns the distinct calendar days (in loc, ascending) that have at
// least one of the missing tables.
func (p *TablePlanner) missingDays(now time.Time, lookaheadDays int, loc *time.Location, missing []string) []time.Time {
	want := make(map[string]bool, len(missing))
	for _, m := range missing {
		want[m] = true
	}
	today := calendarDay(now, loc)
	var days []time.Time
	for i := 0; i <= lookaheadDays; i++ {
		day := today.AddDate(0, 0, i)
		for _, kind := range sqldb.DayTableKinds() {
			if want[sqldb.DayTableName(kind.Prefix(), day, loc)] {
				days = append(days, day)
				break
			}
		}
	}
	return days
}

// ensureOnce is one Watch round: create what is missing (when a Creator is
// configured) and publish what is still missing.
func (p *TablePlanner) ensureOnce(ctx context.Context) error {
	missing, err := p.EnsureTables(ctx, p.cfg.Clock.Now(), p.cfg.LookaheadDays, p.cfg.Location)
	if err != nil {
		return err
	}
	p.report(missing)
	return nil
}

// Watch runs one round immediately and then every WatchInterval until ctx is
// cancelled. A round creates the missing tables first when a Creator is
// configured, then reports what is still missing.
func (p *TablePlanner) Watch(ctx context.Context) {
	if err := p.ensureOnce(ctx); err != nil && ctx.Err() == nil && p.cfg.Logger != nil {
		p.cfg.Logger.Error("retention: missing table check failed", "err", err)
	}
	t := time.NewTicker(p.cfg.WatchInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.ensureOnce(ctx); err != nil && ctx.Err() == nil && p.cfg.Logger != nil {
				p.cfg.Logger.Error("retention: missing table check failed", "err", err)
			}
		}
	}
}

// ExpiredTables filters existing table names down to the day tables older than
// hotDays days (today - hotDays in loc). Names that are not day tables are
// ignored; the result is ordered by date and then kind.
func (p *TablePlanner) ExpiredTables(ctx context.Context, now time.Time, hotDays int, loc *time.Location, existing []string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hotDays < 0 {
		return nil, fmt.Errorf("retention: negative hot days %d", hotDays)
	}
	if loc == nil {
		loc = p.cfg.Location
	}
	cutoff := calendarDay(now, loc).AddDate(0, 0, -hotDays).Format(daySuffixLayout)
	type entry struct{ label, prefix, name string }
	var found []entry
	seen := make(map[string]bool, len(existing))
	for _, name := range existing {
		if seen[name] {
			continue
		}
		for _, kind := range sqldb.DayTableKinds() {
			day, ok := sqldb.ParseDayTable(kind.Prefix(), name)
			if !ok {
				continue
			}
			label := day.Format(daySuffixLayout)
			if label >= cutoff {
				continue
			}
			seen[name] = true
			found = append(found, entry{label: label, prefix: kind.Prefix(), name: name})
		}
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].label != found[j].label {
			return found[i].label < found[j].label
		}
		return found[i].prefix < found[j].prefix
	})
	out := make([]string, 0, len(found))
	for _, e := range found {
		out = append(out, e.name)
	}
	return out, nil
}

// DDLPlan renders the DDL for the next days days plus the DROP statements of the
// most recently expired day tables. It is idempotent (CREATE TABLE IF NOT EXISTS
// / DROP TABLE IF EXISTS) so the DBA can re-run it safely.
func (p *TablePlanner) DDLPlan(ctx context.Context, now time.Time, days int, loc *time.Location) (DDLPlan, error) {
	if err := ctx.Err(); err != nil {
		return DDLPlan{}, err
	}
	if days < 1 || days > MaxPlanDays {
		return DDLPlan{}, fmt.Errorf("retention: days must be in 1..%d, got %d", MaxPlanDays, days)
	}
	if loc == nil {
		loc = p.cfg.Location
	}
	today := calendarDay(now, loc)
	out := DDLPlan{
		Days:     days,
		FromDate: today.Format(dateLayout),
		ToDate:   today.AddDate(0, 0, days-1).Format(dateLayout),
	}
	for i := 0; i < days; i++ {
		day := today.AddDate(0, 0, i)
		for _, kind := range sqldb.DayTableKinds() {
			item, err := p.createStatement(kind, day, loc)
			if err != nil {
				return DDLPlan{}, err
			}
			out.Items = append(out.Items, item)
			out.Statements = append(out.Statements, item.SQL)
		}
	}
	hotDays := p.hotDays(ctx)
	for i := 0; i < expiredDropDays; i++ {
		// ExpiredTables drops every day before today-hotDays, so the day
		// today-hotDays is still live (the hot router queries it); the first
		// dropped day is today-(hotDays+1) (HI-10b).
		day := today.AddDate(0, 0, -(hotDays + 1 + i))
		for _, kind := range sqldb.DayTableKinds() {
			table := sqldb.DayTableName(kind.Prefix(), day, loc)
			item := DDLStatement{
				Action: "DROP",
				Kind:   kindLabel(kind),
				Table:  table,
				SQL:    migrations.DropTableSQL(p.cfg.Dialect, table),
			}
			out.Items = append(out.Items, item)
			out.Statements = append(out.Statements, item.SQL)
		}
	}
	return out, nil
}

// createStatement renders the CREATE TABLE statement of one day table.
func (p *TablePlanner) createStatement(kind sqldb.DayTableKind, day time.Time, loc *time.Location) (DDLStatement, error) {
	label := calendarDay(day, loc).Format(daySuffixLayout)
	sql, err := migrations.RenderDayTableSQL(p.cfg.Dialect, string(kind), label)
	if err != nil {
		return DDLStatement{}, fmt.Errorf("retention: render %s day table for %s: %w", kind, label, err)
	}
	return DDLStatement{
		Action: "CREATE",
		Kind:   kindLabel(kind),
		Table:  sqldb.DayTableName(kind.Prefix(), day, loc),
		SQL:    sql,
	}, nil
}

// hotDays resolves the global hot retention; it falls back to the built-in
// default when no resolver is configured or the lookup fails.
func (p *TablePlanner) hotDays(ctx context.Context) int {
	days := domain.DefaultHotDays
	if p.cfg.Policies == nil {
		return days
	}
	policy, err := p.cfg.Policies.Resolve(ctx, 0, "")
	if err != nil {
		if p.cfg.Logger != nil {
			p.cfg.Logger.Warn("retention: resolve global policy for the DDL plan", "err", err)
		}
		return days
	}
	if policy.HotDays > 0 {
		days = policy.HotDays
	}
	return days
}

// dayTableNames returns the log and span day tables of today..today+days in
// ascending date, then kind order.
func dayTableNames(now time.Time, days int, loc *time.Location) []string {
	today := calendarDay(now, loc)
	out := make([]string, 0, (days+1)*len(sqldb.DayTableKinds()))
	for i := 0; i <= days; i++ {
		day := today.AddDate(0, 0, i)
		for _, kind := range sqldb.DayTableKinds() {
			out = append(out, sqldb.DayTableName(kind.Prefix(), day, loc))
		}
	}
	return out
}

// calendarDay returns local midnight of the day containing t in loc.
func calendarDay(t time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	y, m, d := t.In(loc).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, loc)
}

// kindLabel renders "log_hot"/"span_hot", the kind values of the UI contract.
func kindLabel(kind sqldb.DayTableKind) string {
	return strings.TrimSuffix(kind.Prefix(), "_")
}
