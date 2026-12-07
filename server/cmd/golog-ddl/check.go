package main

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// Day-table lookahead defaults (docs/storage.md §4.2: ddl_lookahead_days = 3).
const (
	defaultLookahead = 3
	maxLookahead     = 30
)

// runCheck implements "golog-ddl check".
func runCheck(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check", stderr)
	var o commonOptions
	o.register(fs)
	dsn := fs.String("dsn", "", "database to check (required, user:pass@tcp(host:port)/dbname)")
	lookahead := fs.Int("lookahead", defaultLookahead, "days after today whose day tables must exist (0..30)")
	todayFlag := fs.String("today", "", "reference day as YYYY-MM-DD (default: today in --tz)")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 0 {
		return fail(stderr, exitUsage, "check: unexpected argument %q", fs.Arg(0))
	}
	if strings.TrimSpace(*dsn) == "" {
		return fail(stderr, exitUsage, "check: --dsn is required")
	}
	if *lookahead < 0 || *lookahead > maxLookahead {
		return fail(stderr, exitUsage, "check: --lookahead must be in 0..%d, got %d", maxLookahead, *lookahead)
	}
	dialect, loc, kinds, err := o.resolve()
	if err != nil {
		return fail(stderr, exitUsage, "check: %v", err)
	}
	today, err := parseDay(*todayFlag, loc, time.Now())
	if err != nil {
		return fail(stderr, exitUsage, "check: --today: %v", err)
	}
	staticNames, err := migrations.StaticTableNames(dialect)
	if err != nil {
		return fail(stderr, exitError, "check: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), dsnTimeout)
	defer cancel()
	report, err := checkDatabase(ctx, checkOptions{
		dsn:         *dsn,
		dialect:     dialect,
		loc:         loc,
		kinds:       kinds,
		today:       today,
		lookahead:   *lookahead,
		staticNames: staticNames,
	})
	if err != nil {
		return fail(stderr, exitError, "check: %v", err)
	}
	if err := writeCheck(stdout, report); err != nil {
		return fail(stderr, exitError, "check: %v", err)
	}
	if report.missingCount() > 0 {
		return exitMissing
	}
	return exitOK
}

// checkOptions are the resolved inputs of a check.
type checkOptions struct {
	dsn         string
	dialect     string
	loc         *time.Location
	kinds       []tableKind
	today       time.Time
	lookahead   int
	staticNames []string
}

// checkReport is the outcome of a check.
type checkReport struct {
	dialect       string
	schema        string
	loc           *time.Location
	today         time.Time
	lookahead     int
	kinds         []tableKind
	staticChecked int
	dayChecked    int
	firstDay      time.Time
	lastDay       time.Time
	missingStatic []string
	missingDay    []string
}

// missingCount returns the number of missing tables.
func (r checkReport) missingCount() int { return len(r.missingStatic) + len(r.missingDay) }

// checkDatabase connects and verifies the static tables plus the day tables for
// today..today+lookahead.
func checkDatabase(ctx context.Context, o checkOptions) (checkReport, error) {
	db, err := sqldb.Open(ctx, sqldb.Config{DSN: o.dsn, Dialect: o.dialect, MaxOpenConns: 4, MaxIdleConns: 2})
	if err != nil {
		return checkReport{}, err
	}
	defer func() { _ = db.Close() }()

	report := checkReport{
		dialect:       o.dialect,
		schema:        db.Schema(),
		loc:           o.loc,
		today:         o.today,
		lookahead:     o.lookahead,
		kinds:         o.kinds,
		staticChecked: len(o.staticNames),
		firstDay:      o.today,
		lastDay:       o.today.AddDate(0, 0, o.lookahead),
	}
	missingStatic, err := db.CheckTables(ctx, o.staticNames)
	if err != nil {
		return checkReport{}, err
	}
	report.missingStatic = missingStatic

	var dayTables []string
	for day := report.firstDay; !day.After(report.lastDay); day = day.AddDate(0, 0, 1) {
		for _, k := range o.kinds {
			dayTables = append(dayTables, sqldb.DayTableName(k.prefix, day, o.loc))
		}
	}
	report.dayChecked = len(dayTables)
	missingDay, err := db.CheckTables(ctx, dayTables)
	if err != nil {
		return checkReport{}, err
	}
	report.missingDay = missingDay
	return report, nil
}

// writeCheck renders the check report.
func writeCheck(w io.Writer, r checkReport) error {
	if _, err := fmt.Fprintf(w,
		"-- goLogs DDL check: dialect=%s schema=%s tz=%s today=%s lookahead=%d kinds=%s\n",
		r.dialect, r.schema, r.loc, r.today.Format(dateLayout), r.lookahead, kindsString(r.kinds)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "-- static tables checked: %d\n", r.staticChecked); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "-- day tables checked: %d (%s..%s)\n",
		r.dayChecked, r.firstDay.Format(dateLayout), r.lastDay.Format(dateLayout)); err != nil {
		return err
	}
	if r.missingCount() == 0 {
		_, err := fmt.Fprintf(w, "OK: all %d tables exist.\n", r.staticChecked+r.dayChecked)
		return err
	}
	if len(r.missingStatic) > 0 {
		if _, err := fmt.Fprintf(w, "MISSING static tables (%d): %s\n", len(r.missingStatic), strings.Join(r.missingStatic, " ")); err != nil {
			return err
		}
	}
	if len(r.missingDay) > 0 {
		if _, err := fmt.Fprintf(w, "MISSING day tables (%d): %s\n", len(r.missingDay), strings.Join(r.missingDay, " ")); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "Run \"golog-ddl plan\" to generate the missing CREATE TABLE statements.")
	return err
}
