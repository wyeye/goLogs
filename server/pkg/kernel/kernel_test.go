package kernel

import (
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

func TestParseLevel(t *testing.T) {
	cases := map[string]Level{"trace": LevelDebug, "DEBUG": LevelDebug, "Info": LevelInfo, "warning": LevelWarn, "WARN": LevelWarn, "error": LevelError, "critical": LevelFatal, "FATAL": LevelFatal}
	for in, want := range cases {
		got, ok := ParseLevel(in)
		if !ok || got != want {
			t.Errorf("ParseLevel(%q)=%v,%v want %v", in, got, ok, want)
		}
	}
	if _, ok := ParseLevel("nope"); ok {
		t.Error("expected failure")
	}
	b, _ := json.Marshal(LevelWarn)
	if string(b) != `"WARN"` {
		t.Errorf("got %s", b)
	}
	var l Level
	if err := json.Unmarshal([]byte(`"error"`), &l); err != nil || l != LevelError {
		t.Errorf("unmarshal: %v %v", l, err)
	}
}

func TestIDs(t *testing.T) {
	if _, err := ParseTraceID("00000000000000000000000000000000"); err == nil {
		t.Error("all-zero trace id must be invalid")
	}
	if _, err := ParseTraceID("4BF92F3577B34DA6A3CE929D0E0E4736"); err == nil {
		t.Error("upper-case must be invalid")
	}
	if id, err := ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736"); err != nil || !id.Valid() {
		t.Error("valid trace id rejected")
	}
	if _, err := ParseSpanID("00f067aa0ba902b7"); err != nil {
		t.Error(err)
	}
	if id, err := ParseSpanID(""); err != nil || id != "" {
		t.Error("empty span id must be allowed")
	}
	for i := 0; i < 100; i++ {
		if !NewTraceID().Valid() || !NewSpanID().Valid() {
			t.Fatal("generated invalid id")
		}
	}
	if len(NewSegmentID()) != 32 {
		t.Error("segment id length")
	}
}

func TestSnowflake(t *testing.T) {
	sf, err := NewSnowflake(7)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	var prev RecordID
	for i := 0; i < 10000; i++ { // > 4096 per ms forces ms advance
		id := sf.Next(at)
		if id <= prev {
			t.Fatalf("not increasing: %d <= %d", id, prev)
		}
		prev = id
		if id.Node() != 7 {
			t.Fatal("node bits")
		}
	}
	if d := prev.Time().Sub(at); d < 0 || d > 10*time.Millisecond {
		t.Errorf("embedded time off by %v", d)
	}
	// going backwards in time must not break monotonicity
	if id := sf.Next(at.Add(-time.Hour)); id <= prev {
		t.Error("backwards time produced smaller id")
	}
	if _, err := NewSnowflake(1024); err == nil {
		t.Error("node 1024 must be rejected")
	}
}

func TestSnowflakeConcurrentUnique(t *testing.T) {
	sf, _ := NewSnowflake(1)
	var mu sync.Mutex
	seen := map[RecordID]bool{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				id := sf.Next(time.Now())
				mu.Lock()
				if seen[id] {
					t.Errorf("duplicate id %d", id)
				}
				seen[id] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

// TestSnowflakeRevoke is the R1-005 regression test: once the node-id lease is
// lost the generator must refuse to mint ids instead of producing ids that a new
// owner of the same node will collide with.
func TestSnowflakeRevoke(t *testing.T) {
	sf, err := NewSnowflake(9)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	if _, err := sf.NextID(at); err != nil {
		t.Fatalf("a live generator must allocate: %v", err)
	}
	if sf.Revoked() {
		t.Fatal("a fresh generator must not be revoked")
	}
	sf.Revoke()
	sf.Revoke() // idempotent
	if !sf.Revoked() {
		t.Fatal("Revoke must be observable")
	}
	id, err := sf.NextID(at)
	if !errors.Is(err, ErrNodeLeaseLost) {
		t.Fatalf("NextID after Revoke: err = %v, want ErrNodeLeaseLost", err)
	}
	if id != 0 {
		t.Fatalf("NextID after Revoke returned id %d, want 0", id)
	}
	if id := sf.Next(at); id != 0 {
		t.Fatalf("Next after Revoke returned id %d, want 0", id)
	}

	// Concurrent Revoke during allocation: no id may be minted after Revoke
	// returned. Every goroutine that gets an id must have started before.
	live, _ := NewSnowflake(3)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = live.NextID(at)
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	live.Revoke()
	if _, err := live.NextID(at); !errors.Is(err, ErrNodeLeaseLost) {
		t.Fatalf("NextID after concurrent Revoke: err = %v", err)
	}
	close(stop)
	wg.Wait()
	if got := live.Next(at); got != 0 {
		t.Fatalf("id %d minted after Revoke", got)
	}
}

func TestRecordIDJSON(t *testing.T) {
	id := RecordID(7280000000000001)
	b, _ := json.Marshal(id)
	if string(b) != `"7280000000000001"` {
		t.Fatalf("got %s", b)
	}
	var back RecordID
	if err := json.Unmarshal(b, &back); err != nil || back != id {
		t.Fatalf("roundtrip: %v %v", back, err)
	}
	if err := json.Unmarshal([]byte(`7280000000000001`), &back); err != nil {
		t.Fatal("bare number must be accepted")
	}
	if _, err := ParseRecordID("abc"); err == nil {
		t.Error("expected error")
	}
}

func TestTimeRange(t *testing.T) {
	var zero TimeRange
	if !zero.IsZero() {
		t.Error("zero")
	}
	if _, err := NewTimeRange(5, 5); err != ErrTimeRangeInvalid {
		t.Errorf("want invalid, got %v", err)
	}
	r := MustTimeRange(100, 200)
	if r.IsZero() || !r.Contains(100) || r.Contains(200) || r.Size() != 100*time.Microsecond {
		t.Error("basic semantics")
	}
	if !r.Overlaps(0, 100) || r.Overlaps(0, 99) || !r.Overlaps(199, 300) || r.Overlaps(200, 300) {
		t.Error("overlap semantics")
	}
	if e := r.Expand(time.Microsecond*10, time.Microsecond*20); e.FromUS() != 90 || e.ToUS() != 220 {
		t.Error("expand")
	}
	if c, clamped, ok := r.ClampFrom(150); !ok || !clamped || c.FromUS() != 150 || c.ToUS() != 200 {
		t.Error("clamp partial")
	}
	if _, _, ok := r.ClampFrom(300); ok {
		t.Error("clamp fully out must fail")
	}
	if c, clamped, ok := r.ClampFrom(50); !ok || clamped || c != r {
		t.Error("clamp none")
	}
}

// TestTimeRangeSizeSaturates guards HI-03: converting a span longer than
// math.MaxInt64 nanoseconds to time.Duration must saturate instead of wrapping
// negative, otherwise a window check based on Size passes.
func TestTimeRangeSizeSaturates(t *testing.T) {
	const maxUS = int64(math.MaxInt64) / int64(time.Microsecond)
	atLimit, err := NewTimeRange(0, maxUS)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := atLimit.Size(), time.Duration(maxUS)*time.Microsecond; got != want {
		t.Fatalf("Size at the limit = %d, want %d", got, want)
	}
	over, err := NewTimeRange(0, maxUS+1)
	if err != nil {
		t.Fatal(err)
	}
	if got := over.Size(); got != time.Duration(math.MaxInt64) {
		t.Fatalf("Size over the limit = %d, want MaxInt64 (positive saturation)", got)
	}
	if over.Size() < 0 {
		t.Fatal("saturated Size must not be negative")
	}
	// The historical repro: a span of ~292000 years used to wrap negative.
	huge, err := NewTimeRange(100_000_000_000_000, 18_467_440_737_095_000)
	if err != nil {
		t.Fatal(err)
	}
	if huge.Size() != time.Duration(math.MaxInt64) {
		t.Fatalf("huge span Size = %d, want MaxInt64", huge.Size())
	}
}

func TestFlagsJSON(t *testing.T) {
	b, _ := json.Marshal(FlagTsSkewed | FlagTruncated)
	if string(b) != `{"ts_skewed":true,"truncated":true}` {
		t.Fatalf("got %s", b)
	}
	var f Flags
	if err := json.Unmarshal(b, &f); err != nil || f != FlagTsSkewed|FlagTruncated {
		t.Fatal("roundtrip")
	}
}
