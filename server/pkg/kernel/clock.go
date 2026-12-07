package kernel

import (
	"encoding/json"
	"sync"
	"time"
)

// Clock abstracts time for deterministic tests.
type Clock interface {
	Now() time.Time
}

// SystemClock is the wall clock.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

// FakeClock is a manually advanced Clock for tests.
type FakeClock struct {
	mu sync.Mutex
	t  time.Time
}

// NewFakeClock starts the clock at t.
func NewFakeClock(t time.Time) *FakeClock { return &FakeClock{t: t} }

// Now returns the current fake time.
func (c *FakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

// Advance moves the clock forward by d.
func (c *FakeClock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// Set sets the clock.
func (c *FakeClock) Set(t time.Time) { c.mu.Lock(); c.t = t; c.mu.Unlock() }

// Flags are per-record bit flags. Bit values are part of the storage format.
type Flags uint16

const (
	// FlagTsSkewed: event time was corrected to receive time by the collector.
	FlagTsSkewed Flags = 1 << 0
	// FlagTruncated: a field was truncated or dropped to fit protocol limits.
	FlagTruncated Flags = 1 << 1
)

// Has reports whether all bits in f are set.
func (fl Flags) Has(f Flags) bool { return fl&f == f }

type flagsJSON struct {
	TsSkewed  bool `json:"ts_skewed,omitempty"`
	Truncated bool `json:"truncated,omitempty"`
}

// MarshalJSON encodes flags as an object of booleans (false values omitted).
func (fl Flags) MarshalJSON() ([]byte, error) {
	return json.Marshal(flagsJSON{TsSkewed: fl.Has(FlagTsSkewed), Truncated: fl.Has(FlagTruncated)})
}

// UnmarshalJSON decodes the object form.
func (fl *Flags) UnmarshalJSON(b []byte) error {
	var v flagsJSON
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	var out Flags
	if v.TsSkewed {
		out |= FlagTsSkewed
	}
	if v.Truncated {
		out |= FlagTruncated
	}
	*fl = out
	return nil
}
