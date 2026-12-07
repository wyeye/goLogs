// Package dlq is the shared dead-letter store of the S3 write path: the Chunker
// and the HotIndexer both quarantine the raw payload of a DurableBuffer entry
// they can never process, so an operator can recover it instead of it being
// acknowledged and lost (R1-016).
//
// One key layout, one metadata schema, one implementation — the two callers only
// differ in the stage label:
//
//	dlq/<stage>/<kind>/dt=<yyyymmdd>/p<partition>/<entry-id>-<reason>.ndjson
//
//	stage      "chunker" or "indexer" (the metric label of golog_deadletter_total)
//	kind       "log", "span" or "unknown"
//	dt         UTC date of the receive time of the entry (stable across retries)
//	p<n>       DurableBuffer partition (stream entry ids are only unique per stream)
//	reason     the short reason label of the caller ("undecodable_lines", ...)
//
// Objects under the "dlq/" prefix are never touched by the Compactor's orphan GC
// (it only scans "logs/" and "spans/"), have no retention of their own and are
// not read by the query path: operators list the prefix, recover what they need
// and delete it.
//
// The key is derived from the entry, not from the wall clock, so a payload that
// is dead-lettered twice (after a crash replay) overwrites exactly the same
// object instead of multiplying it.
package dlq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Prefix is the object key prefix of the dead-letter area. Buffer payloads are
// written below it; the Compactor's orphan GC never scans it.
const Prefix = "dlq/"

// Stage labels: the producing role, used as the "stage" label of
// golog_deadletter_total and as the second key segment.
const (
	// StageChunker marks a payload quarantined while sealing segments.
	StageChunker = "chunker"
	// StageIndexer marks a payload quarantined while indexing hot rows.
	StageIndexer = "indexer"
)

// Kind labels of the quarantined payload.
const (
	// KindLog is a log buffer entry.
	KindLog = "log"
	// KindSpan is a span buffer entry.
	KindSpan = "span"
	// KindUnknown is an entry of a kind the caller does not know.
	KindUnknown = "unknown"
)

// maxKeyPartLen bounds the sanitised entry id (buffer entry ids are short stream
// ids; this only defends against a hostile one).
const maxKeyPartLen = 64

// Record is one quarantined buffer payload.
type Record struct {
	// Stage is the producing role (StageChunker or StageIndexer, required).
	Stage string
	// Kind is the payload kind (KindLog, KindSpan or KindUnknown).
	Kind string
	// Reason is the short reason label the caller reports to its metrics and
	// logs ("undecodable_lines", "malformed_ndjson", ...).
	Reason string
	// EntryID is the DurableBuffer stream entry id (for recovery).
	EntryID string
	// Partition is the DurableBuffer partition of the entry.
	Partition int
	// Service is the service of the entry, if known.
	Service string
	// RecvUS is the receive time of the entry in UTC microseconds. When it is
	// non-zero it determines the dt= key segment, which makes the key stable
	// across retries.
	RecvUS int64
	// BucketStartUS is the receive-hour bucket the entry belongs to (0 = unknown).
	BucketStartUS int64
	// Count is the number of records the entry carried (metadata only).
	Count int
	// Payload is the raw NDJSON of the entry; it is written unchanged.
	Payload []byte
}

// Writer stores quarantined payloads in an object store. It is safe for
// concurrent use.
type Writer struct {
	store  objstore.Store
	prefix string
	clock  kernel.Clock
}

// NewWriter returns a Writer storing below prefix ("" means Prefix). The prefix
// gets exactly one trailing "/" and is normalised (no leading/trailing spaces).
func NewWriter(store objstore.Store, prefix string) (*Writer, error) {
	return NewWriterWithClock(store, prefix, kernel.SystemClock{})
}

// NewWriterWithClock is NewWriter with an explicit clock (the fallback for the
// dt= segment of a payload without a receive time, and for tests).
func NewWriterWithClock(store objstore.Store, prefix string, clock kernel.Clock) (*Writer, error) {
	if store == nil {
		return nil, errors.New("dlq: object store is required")
	}
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		prefix = strings.TrimSuffix(Prefix, "/")
	}
	return &Writer{store: store, prefix: prefix + "/", clock: clock}, nil
}

// Prefix returns the normalised object key prefix of the writer (with its
// trailing "/").
func (w *Writer) Prefix() string { return w.prefix }

// Key returns the object key of r:
//
//	<prefix><stage>/<kind>/dt=<yyyymmdd>/p<partition>/<entry-id>-<reason>.ndjson
func (w *Writer) Key(r Record) string {
	stage := sanitize(r.Stage, StageUnknown)
	kind := sanitize(r.Kind, KindUnknown)
	reason := sanitize(r.Reason, "unknown")
	id := sanitize(r.EntryID, "unknown")
	return w.prefix + stage + "/" + kind + "/dt=" + day(r, w.clock) + "/p" +
		strconv.Itoa(r.Partition) + "/" + id + "-" + reason + ".ndjson"
}

// StageUnknown is the stage label used for a record without a stage; it never
// comes from the two callers, it only keeps the key well formed.
const StageUnknown = "unknown"

// day returns the UTC yyyymmdd of the receive time of r (or of now when the
// record carries no receive time).
func day(r Record, clock kernel.Clock) string {
	var t time.Time
	if r.RecvUS > 0 {
		t = time.UnixMicro(r.RecvUS)
	} else if clock != nil {
		t = clock.Now()
	} else {
		t = time.Now()
	}
	return t.UTC().Format("20060102")
}

// Write stores the payload of r and returns nil once it is durable. The caller
// may only acknowledge (and thereby forget) the buffer entry afterwards.
//
// Writing the same record twice overwrites the same key with identical bytes, so
// a crash replay cannot duplicate it.
func (w *Writer) Write(ctx context.Context, r Record) error {
	if w == nil || w.store == nil {
		return errors.New("dlq: writer has no object store")
	}
	if ctx == nil {
		return errors.New("dlq: nil context")
	}
	if r.Stage == "" {
		return errors.New("dlq: record has no stage")
	}
	key := w.Key(r)
	meta := map[string]string{
		"golog-dlq-stage":       sanitize(r.Stage, StageUnknown),
		"golog-dlq-reason":      r.Reason,
		"golog-kind":            sanitize(r.Kind, KindUnknown),
		"golog-service":         r.Service,
		"golog-entry-id":        r.EntryID,
		"golog-entry-bytes":     strconv.Itoa(len(r.Payload)),
		"golog-entry-count":     strconv.Itoa(r.Count),
		"golog-recv-us":         strconv.FormatInt(r.RecvUS, 10),
		"golog-partition":       strconv.Itoa(r.Partition),
		"golog-bucket-start-us": strconv.FormatInt(r.BucketStartUS, 10),
	}
	if err := w.store.Put(ctx, key, bytes.NewReader(r.Payload), int64(len(r.Payload)), meta); err != nil {
		return fmt.Errorf("dlq: put %q: %w", key, err)
	}
	return nil
}

// sanitize makes s safe for one object key segment: everything outside
// [A-Za-z0-9._-] becomes '_', the result is bounded and never empty.
func sanitize(s, fallback string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return fallback
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s) && len(out) < maxKeyPartLen; i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.':
			out = append(out, c)
		default:
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return fallback
	}
	return string(out)
}
