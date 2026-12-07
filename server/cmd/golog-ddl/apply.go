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

// applyMaxDays caps "apply --days" like plan does.
const applyMaxDays = planMaxDays

// applyTimeout bounds one apply run (every statement is a CREATE TABLE IF NOT
// EXISTS, so even a few hundred day tables finish well within it).
const applyTimeout = 5 * time.Minute

// runApply implements "golog-ddl apply".
//
// It executes the same CREATE statements "plan" prints, directly against --dsn,
// so a scheduler (cron, a Kubernetes CronJob) can keep the upcoming hot day
// tables in place with a dedicated DDL account while golog-server itself keeps
// DML rights only (docs/storage.md §4.2). It only ever creates: it never drops
// or alters an existing table, and every statement is idempotent.
func runApply(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("apply", stderr)
	var o commonOptions
	o.register(fs)
	dsn := fs.String("dsn", "", "database to apply to (required, user:pass@tcp(host:port)/dbname; needs CREATE/INDEX rights)")
	fromFlag := fs.String("from", "", "first day to create as YYYY-MM-DD (default: today in --tz)")
	days := fs.Int("days", defaultLookahead+1, "number of consecutive days to create, 1..400 (default lookahead+1 = 4)")
	withStatic := fs.Bool("with-static", false, "also create the static tables and add missing indexes/columns")
	dryRun := fs.Bool("dry-run", false, "only report what would be created, execute nothing")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 0 {
		return fail(stderr, exitUsage, "apply: unexpected argument %q", fs.Arg(0))
	}
	if strings.TrimSpace(*dsn) == "" {
		return fail(stderr, exitUsage, "apply: --dsn is required")
	}
	if *days < 1 || *days > applyMaxDays {
		return fail(stderr, exitUsage, "apply: --days must be in 1..%d, got %d", applyMaxDays, *days)
	}
	dialect, loc, kinds, err := o.resolve()
	if err != nil {
		return fail(stderr, exitUsage, "apply: %v", err)
	}
	from, err := parseDay(*fromFlag, loc, time.Now())
	if err != nil {
		return fail(stderr, exitUsage, "apply: --from: %v", err)
	}
	staticNames, err := migrations.StaticTableNames(dialect)
	if err != nil {
		return fail(stderr, exitError, "apply: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), applyTimeout)
	defer cancel()
	report, err := applyDatabase(ctx, applyOptions{
		dsn:         *dsn,
		dialect:     dialect,
		loc:         loc,
		kinds:       kinds,
		from:        from,
		days:        *days,
		withStatic:  *withStatic,
		dryRun:      *dryRun,
		staticNames: staticNames,
	})
	// Print what was done even when a later statement failed: the operator needs
	// to know which tables now exist.
	if werr := writeApply(stdout, report, err != nil); werr != nil && err == nil {
		err = werr
	}
	if err != nil {
		return fail(stderr, exitError, "apply: %v", err)
	}
	return exitOK
}

// applyOptions are the resolved inputs of an apply.
type applyOptions struct {
	dsn         string
	dialect     string
	loc         *time.Location
	kinds       []tableKind
	from        time.Time
	days        int
	withStatic  bool
	dryRun      bool
	staticNames []string
}

// applyReport is the outcome of an apply.
type applyReport struct {
	dialect       string
	schema        string
	loc           *time.Location
	from          time.Time
	days          int
	kinds         []tableKind
	dryRun        bool
	staticApplied bool
	missingStatic []string // static tables that did not exist before
	created       []string // day tables created (dry-run: that would be created)
	existed       int      // day tables that were already there
	// connected is set once the database accepted the connection; before that
	// there is nothing to report.
	connected bool
	// blind is set when the existing tables could not be probed (the account has
	// no SELECT right): every wanted table was then sent as CREATE TABLE IF NOT
	// EXISTS, and created/existed cannot be told apart. blindReason says why.
	blind       bool
	blindReason string
	ensured     []string // blind mode: the day tables that were ensured
}

// applyDatabase connects with the DDL account and creates the missing static
// tables (with --with-static) and the day tables of from..from+days-1.
func applyDatabase(ctx context.Context, o applyOptions) (applyReport, error) {
	report := applyReport{
		dialect: o.dialect,
		loc:     o.loc,
		from:    o.from,
		days:    o.days,
		kinds:   o.kinds,
		dryRun:  o.dryRun,
	}
	db, err := sqldb.Open(ctx, sqldb.Config{DSN: o.dsn, Dialect: o.dialect, MaxOpenConns: 2, MaxIdleConns: 1})
	if err != nil {
		return report, err
	}
	defer func() { _ = db.Close() }()
	report.schema = db.Schema()
	report.connected = true

	if o.withStatic {
		missing, err := db.CheckTables(ctx, o.staticNames)
		if err != nil {
			return report, err
		}
		report.missingStatic = missing
		if !o.dryRun {
			if err := sqldb.ApplyStaticDDL(ctx, db); err != nil {
				return report, err
			}
			report.staticApplied = true
		}
	}

	type dayTable struct {
		name string
		kind sqldb.DayTableKind
		day  time.Time
	}
	var want []dayTable
	var names []string
	for i := 0; i < o.days; i++ {
		day := o.from.AddDate(0, 0, i)
		for _, k := range o.kinds {
			name := sqldb.DayTableName(k.prefix, day, o.loc)
			want = append(want, dayTable{name: name, kind: sqldb.DayTableKind(k.name), day: day})
			names = append(names, name)
		}
	}
	// Probing existence needs SELECT on the day tables. A DDL account that only
	// has CREATE cannot probe, but it does not need to: CREATE TABLE IF NOT
	// EXISTS is idempotent. --dry-run has nothing to report without the probe.
	missing, probeErr := db.CheckTables(ctx, names)
	if probeErr != nil {
		if o.dryRun {
			return report, fmt.Errorf("--dry-run needs SELECT on the day tables to see what exists: %w", probeErr)
		}
		report.blind = true
		report.blindReason = probeErr.Error()
		for _, t := range want {
			if err := sqldb.CreateDayTable(ctx, db, t.kind, t.day, o.loc); err != nil {
				return report, err
			}
			report.ensured = append(report.ensured, t.name)
		}
		return report, nil
	}
	missingSet := make(map[string]bool, len(missing))
	for _, m := range missing {
		missingSet[m] = true
	}
	for _, t := range want {
		if !missingSet[t.name] {
			report.existed++
			continue
		}
		if !o.dryRun {
			if err := sqldb.CreateDayTable(ctx, db, t.kind, t.day, o.loc); err != nil {
				return report, err
			}
		}
		report.created = append(report.created, t.name)
	}
	return report, nil
}

// writeApply renders the apply report. failed suppresses the closing "OK" line:
// what was done before the failure is still listed, because the operator needs
// to know which tables now exist. Nothing is printed when the connection itself
// failed.
func writeApply(w io.Writer, r applyReport, failed bool) error {
	if !r.connected {
		return nil
	}
	verb := "created"
	if r.dryRun {
		verb = "would create"
		if _, err := fmt.Fprintln(w, "-- dry-run: nothing was executed"); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w,
		"-- goLogs DDL apply: dialect=%s schema=%s tz=%s from=%s days=%d kinds=%s\n",
		r.dialect, r.schema, r.loc, r.from.Format(dateLayout), r.days, kindsString(r.kinds)); err != nil {
		return err
	}
	if len(r.missingStatic) > 0 {
		if _, err := fmt.Fprintf(w, "static tables %s (%d): %s\n", verb, len(r.missingStatic), strings.Join(r.missingStatic, " ")); err != nil {
			return err
		}
	}
	if r.staticApplied {
		if _, err := fmt.Fprintln(w, "static DDL applied (missing tables, indexes and columns are in place)"); err != nil {
			return err
		}
	}
	if r.blind {
		if _, err := fmt.Fprintf(w,
			"-- note: existing tables could not be probed (%s); every table was sent as CREATE TABLE IF NOT EXISTS,\n"+
				"-- so created and already-existing tables are not told apart (grant SELECT to see the difference)\n",
			r.blindReason); err != nil {
			return err
		}
		if len(r.ensured) > 0 {
			if _, err := fmt.Fprintf(w, "day tables ensured (%d): %s\n", len(r.ensured), strings.Join(r.ensured, " ")); err != nil {
				return err
			}
		}
		if failed {
			return nil
		}
		_, err := fmt.Fprintf(w, "OK: %d day tables ensured.\n", len(r.ensured))
		return err
	}
	if len(r.created) > 0 {
		if _, err := fmt.Fprintf(w, "day tables %s (%d): %s\n", verb, len(r.created), strings.Join(r.created, " ")); err != nil {
			return err
		}
	}
	if failed {
		return nil
	}
	_, err := fmt.Fprintf(w, "OK: %d day tables already existed, %d %s.\n",
		r.existed, len(r.created), strings.TrimPrefix(verb, "would "))
	return err
}
