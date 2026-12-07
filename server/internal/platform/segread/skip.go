package segread

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// Segment error reasons reported by SegmentErrorReason. They are the labels of
// the golog_cold_segment_error_total counter (docs/architecture.md §7).
const (
	// ReasonCorrupt: the object is not a valid segment (bad CRC, offsets, JSON).
	ReasonCorrupt = "corrupt"
	// ReasonNotGlseg: the object does not carry the glseg signature.
	ReasonNotGlseg = "not_glseg"
	// ReasonUnsupportedVersion: the segment was written by a newer format.
	ReasonUnsupportedVersion = "unsupported_version"
	// ReasonNotFound: the object is missing (deleted early by retention, ...).
	ReasonNotFound = "not_found"
	// ReasonRead: any other read failure (S3 5xx, timeout of one GET, ...).
	ReasonRead = "read"
)

// SegmentErrorReason maps a segment read failure to its metric label. A footer
// load that timed out on its own detached deadline (ErrFooterLoadTimeout) is a
// read failure, not a query cancellation: ReasonRead (D2).
func SegmentErrorReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, glseg.ErrNotGlseg):
		return ReasonNotGlseg
	case errors.Is(err, glseg.ErrUnsupportedVersion):
		return ReasonUnsupportedVersion
	case errors.Is(err, glseg.ErrCorrupt):
		return ReasonCorrupt
	case errors.Is(err, objstore.ErrNotFound):
		return ReasonNotFound
	case errors.Is(err, ErrFooterLoadTimeout):
		return ReasonRead
	}
	return ReasonRead
}

// SkipTracker records the segments one query had to skip because they could not
// be read (R1-009: one corrupted, truncated or already-deleted object must not
// fail every query that overlaps it). It is safe for concurrent use and is
// shared by the footer-read and the block-read stages of a query.
//
// The zero value is usable; a nil *SkipTracker ignores every failure.
type SkipTracker struct {
	mu       sync.Mutex
	skipped  map[string]struct{}
	firstErr error
	onError  func(reason string)
}

// NewSkipTracker returns a tracker that calls onError once per skipped segment
// with the reason of SegmentErrorReason. onError may be nil.
func NewSkipTracker(onError func(reason string)) *SkipTracker {
	return &SkipTracker{onError: onError}
}

// Skip records that the segment id could not be read because of err. It reports
// whether the query must stop instead of skipping the segment: a context error
// (cancelled query, expired timeout) is never a segment-level failure, and a
// footer load that timed out on its own detached deadline (ErrFooterLoadTimeout)
// is a skippable read failure because the caller's context is still alive (D2).
//
// Repeated failures of the same segment only count once.
func (t *SkipTracker) Skip(id string, err error) (fatal bool) {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// A busy process-wide read gate (docs/perf-design.md §3 Q2) is a query-level
	// condition, not a property of the segment: the query must abort with
	// ErrGateBusy (HTTP 429 QUERY_BUSY) instead of skipping segments that were
	// never read — and must not count them in golog_cold_segment_error_total.
	if errors.Is(err, ErrGateBusy) {
		return true
	}
	reason := SegmentErrorReason(err)
	if t == nil {
		return false
	}
	t.mu.Lock()
	if t.skipped == nil {
		t.skipped = make(map[string]struct{}, 4)
	}
	if _, seen := t.skipped[id]; !seen {
		t.skipped[id] = struct{}{}
		if t.firstErr == nil {
			t.firstErr = fmt.Errorf("%s segment %q: %w", reason, id, err)
		}
	} else {
		reason = "" // count and report only the first failure of a segment
	}
	hook := t.onError
	t.mu.Unlock()
	if reason != "" && hook != nil {
		hook(reason)
	}
	return false
}

// Count returns the number of distinct skipped segments.
func (t *SkipTracker) Count() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.skipped)
}

// FirstError returns the first segment-level failure, or nil.
func (t *SkipTracker) FirstError() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.firstErr
}

// AllFailed reports whether every one of the candidates segments was skipped and
// therefore nothing could be scanned.
func (t *SkipTracker) AllFailed(candidates int) bool {
	if candidates <= 0 {
		return false
	}
	return t.Count() >= candidates
}

// Fatal returns the error a query must return when it could not read a single
// one of its candidates (R1-009: skip bad segments, but never pretend an empty
// result when everything failed), or nil when at least one segment survived.
func (t *SkipTracker) Fatal(candidates int) error {
	if !t.AllFailed(candidates) {
		return nil
	}
	return fmt.Errorf("segread: all %d candidate segment(s) could not be read: %w", candidates, t.FirstError())
}
