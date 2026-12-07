package kernel

import (
	"errors"
	"math"
	"time"
)

var (
	// ErrTimeRangeRequired is returned by any query entry point that receives
	// the zero TimeRange. Every data query MUST carry a time range.
	ErrTimeRangeRequired = errors.New("kernel: time range is required")
	// ErrTimeRangeInvalid is returned when from >= to.
	ErrTimeRangeInvalid = errors.New("kernel: invalid time range (from must be < to)")
)

// TimeRange is the half-open interval [from, to) in UTC epoch microseconds.
// The zero value is "unset" and is rejected by all query entry points; the
// only way to build a usable value is NewTimeRange.
type TimeRange struct {
	from, to int64
}

// NewTimeRange validates and builds a range.
func NewTimeRange(fromUS, toUS int64) (TimeRange, error) {
	if fromUS >= toUS {
		return TimeRange{}, ErrTimeRangeInvalid
	}
	return TimeRange{from: fromUS, to: toUS}, nil
}

// MustTimeRange is NewTimeRange that panics; for tests and constants only.
func MustTimeRange(fromUS, toUS int64) TimeRange {
	r, err := NewTimeRange(fromUS, toUS)
	if err != nil {
		panic(err)
	}
	return r
}

// IsZero reports whether r is the unset zero value.
func (r TimeRange) IsZero() bool { return r.from == 0 && r.to == 0 }

// FromUS returns the inclusive start.
func (r TimeRange) FromUS() int64 { return r.from }

// ToUS returns the exclusive end.
func (r TimeRange) ToUS() int64 { return r.to }

// Size returns to - from, saturated at math.MaxInt64 when the span does not fit
// in a time.Duration. The conversion from microseconds to nanoseconds would
// otherwise overflow (spans longer than ~292 years) and could turn negative.
func (r TimeRange) Size() time.Duration {
	span := uint64(r.to) - uint64(r.from)
	if span > uint64(math.MaxInt64/int64(time.Microsecond)) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(span) * time.Microsecond
}

// Contains reports whether ts ∈ [from, to).
func (r TimeRange) Contains(tsUS int64) bool { return tsUS >= r.from && tsUS < r.to }

// Overlaps reports whether the closed interval [minUS, maxUS] intersects r.
func (r TimeRange) Overlaps(minUS, maxUS int64) bool { return minUS < r.to && maxUS >= r.from }

// Expand widens the range by before/after (both must be >= 0).
func (r TimeRange) Expand(before, after time.Duration) TimeRange {
	return TimeRange{from: r.from - before.Microseconds(), to: r.to + after.Microseconds()}
}

// ClampFrom raises the start to minFromUS. ok is false when nothing is left
// (the whole range is earlier than minFromUS). clamped reports whether the
// start was changed.
func (r TimeRange) ClampFrom(minFromUS int64) (out TimeRange, clamped bool, ok bool) {
	if r.to <= minFromUS {
		return TimeRange{}, false, false
	}
	if r.from < minFromUS {
		return TimeRange{from: minFromUS, to: r.to}, true, true
	}
	return r, false, true
}

// UnixMicro converts a time to epoch microseconds.
func UnixMicro(t time.Time) int64 { return t.UnixMicro() }

// TimeFromMicro converts epoch microseconds to a UTC time.
func TimeFromMicro(us int64) time.Time { return time.UnixMicro(us).UTC() }
