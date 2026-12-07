package main

import (
	"fmt"
	"io"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// planMaxDays caps "plan --days" (a year of day tables plus slack is plenty for
// one DBA review round; docs/storage.md §4.2).
const planMaxDays = 400

// runPlan implements "golog-ddl plan".
func runPlan(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("plan", stderr)
	var o commonOptions
	o.register(fs)
	from := fs.String("from", "", "first day to plan as YYYY-MM-DD (required)")
	days := fs.Int("days", 0, "number of consecutive days to plan, 1..400 (required)")
	withStatic := fs.Bool("with-static", false, "also print the static DDL first")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 0 {
		return fail(stderr, exitUsage, "plan: unexpected argument %q", fs.Arg(0))
	}
	if *from == "" {
		return fail(stderr, exitUsage, "plan: --from is required")
	}
	if *days < 1 || *days > planMaxDays {
		return fail(stderr, exitUsage, "plan: --days must be in 1..%d, got %d", planMaxDays, *days)
	}
	dialect, loc, kinds, err := o.resolve()
	if err != nil {
		return fail(stderr, exitUsage, "plan: %v", err)
	}
	start, err := time.ParseInLocation(dateLayout, *from, loc)
	if err != nil {
		return fail(stderr, exitUsage, "plan: invalid --from %q (want YYYY-MM-DD)", *from)
	}
	opts := planOptions{
		dialect:    dialect,
		loc:        loc,
		from:       start,
		days:       *days,
		kinds:      kinds,
		withStatic: *withStatic,
	}
	if err := writePlan(stdout, opts); err != nil {
		return fail(stderr, exitError, "plan: %v", err)
	}
	return exitOK
}

// planOptions are the resolved inputs of a plan.
type planOptions struct {
	dialect    string
	loc        *time.Location
	from       time.Time
	days       int
	kinds      []tableKind
	withStatic bool
}

// writePlan renders the plan script.
func writePlan(w io.Writer, o planOptions) error {
	if _, err := fmt.Fprintf(w,
		"-- goLogs DDL plan: dialect=%s tz=%s from=%s days=%d kinds=%s\n",
		o.dialect, o.loc, o.from.Format(dateLayout), o.days, kindsString(o.kinds)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w,
		"-- Day tables are named by the receive-time calendar date in %s; review with a DBA before executing.\n",
		o.loc); err != nil {
		return err
	}
	if o.withStatic {
		files, err := migrations.Static(o.dialect)
		if err != nil {
			return err
		}
		if err := writeStaticFiles(w, files); err != nil {
			return err
		}
	}
	for i := 0; i < o.days; i++ {
		day := o.from.AddDate(0, 0, i)
		for _, k := range o.kinds {
			name := sqldb.DayTableName(k.prefix, day, o.loc)
			ddl, err := migrations.RenderDayTableSQL(o.dialect, k.name, day.Format(daySuffixLayout))
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintf(w, "\n-- %s (day %s, tz %s)\n%s\n", name, day.Format(dateLayout), o.loc, ddl); err != nil {
				return err
			}
		}
	}
	return nil
}
