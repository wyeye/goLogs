package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// dsnTimeout bounds the database round trips of expire --dsn and check.
const dsnTimeout = 60 * time.Second

// runExpire implements "golog-ddl expire".
func runExpire(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("expire", stderr)
	var o commonOptions
	o.register(fs)
	keepDays := fs.Int("keep-days", -1, "hot-table retention in days (required, >= 0)")
	todayFlag := fs.String("today", "", "reference day as YYYY-MM-DD (default: today in --tz)")
	dsn := fs.String("dsn", "", "list the day tables that exist in this database (user:pass@tcp(host:port)/dbname)")
	fromFlag := fs.String("from", "", "first day of an explicit range as YYYY-MM-DD")
	toFlag := fs.String("to", "", "last day of an explicit range (inclusive) as YYYY-MM-DD")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 0 {
		return fail(stderr, exitUsage, "expire: unexpected argument %q", fs.Arg(0))
	}
	if *keepDays < 0 {
		return fail(stderr, exitUsage, "expire: --keep-days is required and must be >= 0")
	}
	if *dsn != "" && (*fromFlag != "" || *toFlag != "") {
		return fail(stderr, exitUsage, "expire: --dsn and --from/--to are mutually exclusive")
	}
	if *dsn == "" && (*fromFlag == "" || *toFlag == "") {
		return fail(stderr, exitUsage, "expire: either --dsn or both --from and --to are required")
	}
	dialect, loc, kinds, err := o.resolve()
	if err != nil {
		return fail(stderr, exitUsage, "expire: %v", err)
	}
	now := time.Now()
	today, err := parseDay(*todayFlag, loc, now)
	if err != nil {
		return fail(stderr, exitUsage, "expire: --today: %v", err)
	}
	cutoff := today.AddDate(0, 0, -*keepDays)
	cutoffLabel := dayLabel(cutoff, loc)

	report := expireReport{
		dialect:  dialect,
		loc:      loc,
		today:    today,
		cutoff:   cutoff,
		keepDays: *keepDays,
		kinds:    kinds,
	}
	if *dsn != "" {
		ctx, cancel := context.WithTimeout(context.Background(), dsnTimeout)
		defer cancel()
		schema, names, err := listDayTables(ctx, *dsn, dialect)
		if err != nil {
			return fail(stderr, exitError, "expire: %v", err)
		}
		report.source = "database " + schema
		report.tables = expiredFromExisting(names, kinds, cutoffLabel)
	} else {
		fromDay, err := parseDay(*fromFlag, loc, now)
		if err != nil {
			return fail(stderr, exitUsage, "expire: --from: %v", err)
		}
		toDay, err := parseDay(*toFlag, loc, now)
		if err != nil {
			return fail(stderr, exitUsage, "expire: --to: %v", err)
		}
		if toDay.Before(fromDay) {
			return fail(stderr, exitUsage, "expire: --to (%s) is before --from (%s)", *toFlag, *fromFlag)
		}
		report.source = fmt.Sprintf("date range %s..%s", fromDay.Format(dateLayout), toDay.Format(dateLayout))
		report.tables = expiredFromRange(fromDay, toDay, kinds, loc, cutoffLabel)
	}
	if err := writeExpire(stdout, report); err != nil {
		return fail(stderr, exitError, "expire: %v", err)
	}
	return exitOK
}

// expireReport is a rendered expire script.
type expireReport struct {
	dialect  string
	loc      *time.Location
	today    time.Time
	cutoff   time.Time
	keepDays int
	kinds    []tableKind
	source   string
	tables   []string
}

// writeExpire renders the expire script.
func writeExpire(w io.Writer, r expireReport) error {
	if _, err := fmt.Fprintf(w,
		"-- goLogs DDL expire: dialect=%s tz=%s today=%s keep_days=%d cutoff=%s kinds=%s\n",
		r.dialect, r.loc, r.today.Format(dateLayout), r.keepDays, r.cutoff.Format(dateLayout), kindsString(r.kinds)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "-- source: %s\n", r.source); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w,
		"-- Hot day tables dated before %s are expired; the application only deletes S3 segments and manifest rows, the DBA drops the tables.\n",
		r.cutoff.Format(dateLayout)); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	if len(r.tables) == 0 {
		_, err := fmt.Fprintln(w, "-- nothing to drop")
		return err
	}
	for _, t := range r.tables {
		// PostgreSQL identifiers are double-quoted; MySQL/GoldenDB tables stay
		// bare (the generated names are lowercase and never keywords).
		if _, err := fmt.Fprintln(w, migrations.DropTableSQL(r.dialect, t)); err != nil {
			return err
		}
	}
	return nil
}

// expiredFromRange returns the day tables of [from, to] (inclusive) whose date is
// strictly before cutoffLabel.
func expiredFromRange(from, to time.Time, kinds []tableKind, loc *time.Location, cutoffLabel string) []string {
	var out []string
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		if dayLabel(day, loc) >= cutoffLabel {
			continue
		}
		for _, k := range kinds {
			out = append(out, k.prefix+dayLabel(day, loc))
		}
	}
	return out
}

// expiredFromExisting filters existing table names down to the day tables of the
// requested kinds whose date is strictly before cutoffLabel, ordered by date and
// then by canonical kind order.
func expiredFromExisting(names []string, kinds []tableKind, cutoffLabel string) []string {
	type key struct{ label, kind string }
	found := make(map[key]bool)
	labels := make(map[string]bool)
	for _, name := range names {
		for _, k := range kinds {
			day, ok := sqldb.ParseDayTable(k.prefix, name)
			if !ok {
				continue
			}
			label := day.Format(daySuffixLayout)
			if label >= cutoffLabel {
				continue
			}
			found[key{label: label, kind: k.name}] = true
			labels[label] = true
		}
	}
	sorted := make([]string, 0, len(labels))
	for label := range labels {
		sorted = append(sorted, label)
	}
	sort.Strings(sorted)
	out := make([]string, 0, len(sorted)*len(kinds))
	for _, label := range sorted {
		for _, k := range kinds {
			if found[key{label: label, kind: k.name}] {
				out = append(out, k.prefix+label)
			}
		}
	}
	return out
}

// listDayTables opens dsn and returns the schema name plus every table name in
// that schema. Existing tables are listed through the dialect's
// information_schema query (the CLI runs with the DBA's credentials, unlike the
// application which only probes tables with SELECT ... LIMIT 0): MySQL/GoldenDB
// list the DSN database, PostgreSQL lists the current schema (current_schema(),
// i.e. the configured search_path).
func listDayTables(ctx context.Context, dsn, dialect string) (schema string, names []string, err error) {
	db, err := sqldb.Open(ctx, sqldb.Config{DSN: dsn, Dialect: dialect, MaxOpenConns: 2, MaxIdleConns: 1})
	if err != nil {
		return "", nil, err
	}
	defer func() { _ = db.Close() }()
	schema = db.Schema()
	if schema == "" {
		return "", nil, fmt.Errorf("--dsn must select a database (user:pass@tcp(host:port)/dbname)")
	}
	rows, err := db.QueryContext(ctx, db.Dialect.ListTablesSQL())
	if err != nil {
		return "", nil, fmt.Errorf("list tables of %s: %w", schema, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", nil, fmt.Errorf("list tables of %s: %w", schema, err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return "", nil, fmt.Errorf("list tables of %s: %w", schema, err)
	}
	return schema, names, nil
}
