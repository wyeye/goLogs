package application

import "time"

// dayString returns the daily-quota key ("yyyymmdd") of t in the bucket
// timezone, matching the `golog:quota:{app}:{yyyymmdd}` key of
// docs/architecture.md §3.1.1.
func dayString(t time.Time, loc *time.Location) string {
	return t.In(loc).Format("20060102")
}

// hourStartUS returns the UTC microsecond timestamp of the start of t's hour in
// the bucket timezone, the granularity of usage_hourly.
func hourStartUS(t time.Time, loc *time.Location) int64 {
	lt := t.In(loc)
	start := time.Date(lt.Year(), lt.Month(), lt.Day(), lt.Hour(), 0, 0, 0, loc)
	return start.UTC().UnixMicro()
}

// untilNextDay returns the time from t until the next midnight in loc.
func untilNextDay(t time.Time, loc *time.Location) time.Duration {
	lt := t.In(loc)
	next := time.Date(lt.Year(), lt.Month(), lt.Day()+1, 0, 0, 0, 0, loc)
	return next.Sub(t)
}
