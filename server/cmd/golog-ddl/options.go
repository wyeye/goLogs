package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// defaultTZ is the default bucket time zone (docs/glossary.md: bucket_tz).
const defaultTZ = "Asia/Shanghai"

// tableKind is one hot day-table family: a CLI name plus its table prefix.
type tableKind struct {
	name   string
	prefix string
}

var (
	kindLog  = tableKind{name: migrations.KindLog, prefix: sqldb.PrefixLogHot}
	kindSpan = tableKind{name: migrations.KindSpan, prefix: sqldb.PrefixSpanHot}
)

// allKinds is the canonical kind order used in output.
var allKinds = []tableKind{kindLog, kindSpan}

// commonOptions holds the flags shared by plan, expire and check.
type commonOptions struct {
	dialect string
	tz      string
	kinds   string
}

// register adds the shared flags to fs.
func (o *commonOptions) register(fs *flag.FlagSet) {
	fs.StringVar(&o.dialect, "dialect", migrations.DirMySQL, "SQL dialect: mysql, goldendb or postgres")
	fs.StringVar(&o.tz, "tz", defaultTZ, "bucket time zone used for the day-table date (IANA name, e.g. Asia/Shanghai)")
	fs.StringVar(&o.kinds, "kinds", "log,span", "comma-separated day-table kinds: log,span")
}

// resolve validates the shared flags and returns the normalised dialect, the
// bucket location and the selected kinds in canonical order.
func (o *commonOptions) resolve() (dialect string, loc *time.Location, kinds []tableKind, err error) {
	dialect, err = migrations.NormalizeDialect(o.dialect)
	if err != nil {
		return "", nil, nil, err
	}
	loc, err = loadLocation(o.tz)
	if err != nil {
		return "", nil, nil, err
	}
	kinds, err = parseKinds(o.kinds)
	if err != nil {
		return "", nil, nil, err
	}
	return dialect, loc, kinds, nil
}

// loadLocation resolves an IANA time zone name; "UTC" and "" select UTC.
func loadLocation(name string) (*time.Location, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "utc":
		return time.UTC, nil
	case "local":
		return time.Local, nil
	}
	loc, err := time.LoadLocation(strings.TrimSpace(name))
	if err != nil {
		return nil, fmt.Errorf("unknown time zone %q: %w", name, err)
	}
	return loc, nil
}

// parseKinds parses the --kinds flag into the canonical kind order. An empty
// value selects every kind (like the flag default); empty list items and
// duplicated kinds are tolerated; a non-empty value selecting nothing is an
// error.
func parseKinds(s string) ([]tableKind, error) {
	if strings.TrimSpace(s) == "" {
		return allKinds, nil
	}
	selected := make(map[string]bool, len(allKinds))
	for _, part := range strings.Split(s, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		found := false
		for _, k := range allKinds {
			if k.name == name {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown kind %q (want %q or %q)", part, migrations.KindLog, migrations.KindSpan)
		}
		selected[name] = true
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("no day-table kind selected (want %q and/or %q)", migrations.KindLog, migrations.KindSpan)
	}
	out := make([]tableKind, 0, len(selected))
	for _, k := range allKinds {
		if selected[k.name] {
			out = append(out, k)
		}
	}
	return out, nil
}

// kindsString renders kinds as "log,span".
func kindsString(kinds []tableKind) string {
	names := make([]string, len(kinds))
	for i, k := range kinds {
		names[i] = k.name
	}
	return strings.Join(names, ",")
}

// parseDay parses a YYYY-MM-DD flag value as midnight in loc. An empty value
// means "today in loc" (now supplies the wall clock for tests).
func parseDay(value string, loc *time.Location, now time.Time) (time.Time, error) {
	if strings.TrimSpace(value) == "" {
		y, m, d := now.In(loc).Date()
		return time.Date(y, m, d, 0, 0, 0, 0, loc), nil
	}
	t, err := time.ParseInLocation(dateLayout, strings.TrimSpace(value), loc)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid date %q (want YYYY-MM-DD)", value)
	}
	return t, nil
}

// dayLabel renders the calendar date of t in loc as YYYYMMDD, which sorts
// chronologically as a string.
func dayLabel(t time.Time, loc *time.Location) string {
	return t.In(loc).Format(daySuffixLayout)
}
