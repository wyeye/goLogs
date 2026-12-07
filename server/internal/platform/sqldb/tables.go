package sqldb

import (
	"fmt"
	"strings"
	"time"
)

// Hot day-table prefixes (docs/storage.md §3.3). The full name is the prefix plus
// the receive-time calendar date as YYYYMMDD in the bucket time zone.
const (
	// PrefixLogHot is the prefix of the daily hot log tables (log_hot_YYYYMMDD).
	PrefixLogHot = "log_hot_"
	// PrefixSpanHot is the prefix of the daily hot span tables (span_hot_YYYYMMDD).
	PrefixSpanHot = "span_hot_"
)

// dayLayout is the YYYYMMDD suffix layout of a day table.
const dayLayout = "20060102"

// orUTC returns loc or time.UTC when loc is nil.
func orUTC(loc *time.Location) *time.Location {
	if loc == nil {
		return time.UTC
	}
	return loc
}

// dayStart returns local midnight of the calendar day containing t in loc (nil
// means UTC).
func dayStart(t time.Time, loc *time.Location) time.Time {
	loc = orUTC(loc)
	y, m, d := t.In(loc).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, loc)
}

// DayTableName returns the day-table name for the calendar date of day in loc,
// e.g. DayTableName(PrefixLogHot, t, locShanghai) == "log_hot_20250101".
func DayTableName(prefix string, day time.Time, loc *time.Location) string {
	return prefix + dayStart(day, loc).Format(dayLayout)
}

// DayTables returns the day tables for every calendar day touched by the
// half-open window [from, to) in loc (nil means UTC), in ascending order. It
// returns nil when the window is empty (from >= to).
//
// This is the low-level name computation only: mapping an event-time query
// window to receive-time day tables (widened by the collector's time correction
// and intersected with the retention period) is TableRouter's job
// (docs/storage.md §4.3).
func DayTables(prefix string, from, to time.Time, loc *time.Location) []string {
	if !from.Before(to) {
		return nil
	}
	loc = orUTC(loc)
	first := dayStart(from, loc)
	last := dayStart(to.Add(-time.Nanosecond), loc)
	var out []string
	for d := first; !d.After(last); d = d.AddDate(0, 0, 1) {
		out = append(out, prefix+d.Format(dayLayout))
	}
	return out
}

// ParseDayTable parses a day-table name. It returns the calendar date as
// midnight UTC and whether name matches prefix followed by exactly eight digits
// forming a valid YYYYMMDD date in range 1000-9999.
func ParseDayTable(prefix, name string) (time.Time, bool) {
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok || len(rest) != 8 {
		return time.Time{}, false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return time.Time{}, false
		}
	}
	t, err := time.ParseInLocation(dayLayout, rest, time.UTC)
	if err != nil || t.Format(dayLayout) != rest {
		return time.Time{}, false
	}
	return t, true
}

// Placeholders returns n comma-separated "?" placeholders ("" for n <= 0).
func Placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(2*n - 1)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
	}
	return b.String()
}

// InPlaceholders returns n parenthesised placeholders, e.g. "(?,?,?)", suitable
// for an IN list ("" for n <= 0).
func InPlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	return "(" + Placeholders(n) + ")"
}

// DayTableKind names a hot day-table family.
type DayTableKind string

// The hot day-table families, matching migrations.KindLog/KindSpan.
const (
	// KindLog is the log hot day-table family.
	KindLog DayTableKind = "log"
	// KindSpan is the span hot day-table family.
	KindSpan DayTableKind = "span"
)

// Prefix returns the table-name prefix of the kind.
func (k DayTableKind) Prefix() string {
	switch DayTableKind(strings.ToLower(strings.TrimSpace(string(k)))) {
	case KindSpan:
		return PrefixSpanHot
	case KindLog:
		return PrefixLogHot
	default:
		return ""
	}
}

// DayTableKinds returns the hot day-table families in a stable order (log, span).
func DayTableKinds() []DayTableKind { return []DayTableKind{KindLog, KindSpan} }

// dayTableName validates a kind and returns the day-table name.
func dayTableName(kind DayTableKind, day time.Time, loc *time.Location) (string, error) {
	prefix := kind.Prefix()
	if prefix == "" {
		return "", fmt.Errorf("sqldb: unknown day-table kind %q", string(kind))
	}
	return DayTableName(prefix, day, loc), nil
}
