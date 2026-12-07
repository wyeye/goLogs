package indexer

import (
	"context"
	"errors"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/dlq"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// Dead-letter reasons.
const (
	// DeadLetterMalformed: the payload is not the NDJSON of its kind, or at least
	// one of its lines could not be decoded.
	DeadLetterMalformed = "malformed_ndjson"
	// DeadLetterUnknownKind: the buffer entry carries a kind the indexer does not
	// know.
	DeadLetterUnknownKind = "unknown_kind"
)

// DeadLetterSink stores a buffer entry that the indexer can never index, so the
// payload can be recovered by an operator instead of being acknowledged and lost
// (R1-016). WriteDeadLetter must be durable: the caller acknowledges the entry
// only after it returned nil.
type DeadLetterSink interface {
	// WriteDeadLetter stores the raw entry. reason is one of the DeadLetter*
	// labels. The entry is immutable, so the implementation may keep Payload
	// after returning.
	WriteDeadLetter(ctx context.Context, e buffer.Entry, reason string) error
}

// ObjectDeadLetter is a DeadLetterSink that stores poison payloads as immutable
// objects in the object store (S3 quarantine) through platform/dlq, i.e. under
//
//	dlq/indexer/<kind>/dt=<yyyymmdd>/p<partition>/<entry-id>-<reason>.ndjson
//
// the same layout the Chunker uses (stage=chunker). Objects are never
// overwritten for different entries (the entry id and the reason are part of the
// key) and have no retention of their own: operators list the "dlq/" prefix and
// delete what they processed.
type ObjectDeadLetter struct {
	writer *dlq.Writer
}

var _ DeadLetterSink = (*ObjectDeadLetter)(nil)

// NewObjectDeadLetter returns a sink writing below prefix ("" means dlq.Prefix).
// The store is required.
func NewObjectDeadLetter(store objstore.Store, prefix string) (*ObjectDeadLetter, error) {
	if store == nil {
		return nil, errors.New("indexer: DeadLetter object store is required")
	}
	writer, err := dlq.NewWriter(store, prefix)
	if err != nil {
		return nil, err
	}
	return &ObjectDeadLetter{writer: writer}, nil
}

// WriteDeadLetter implements DeadLetterSink.
func (o *ObjectDeadLetter) WriteDeadLetter(ctx context.Context, e buffer.Entry, reason string) error {
	kind := dlq.KindUnknown
	switch e.Kind {
	case buffer.KindLog:
		kind = dlq.KindLog
	case buffer.KindSpan:
		kind = dlq.KindSpan
	}
	return o.writer.Write(ctx, dlq.Record{
		Stage:     dlq.StageIndexer,
		Kind:      kind,
		Reason:    reason,
		EntryID:   e.ID,
		Partition: e.Partition,
		Service:   e.Service,
		RecvUS:    e.RecvUS,
		Count:     e.Count,
		Payload:   e.Payload,
	})
}

// DeadLetterReporter receives every payload the Indexer quarantined; it is the
// indexer-side counterpart of the Chunker's DeadLetterMetrics and maps to the
// golog_deadletter_total{stage="indexer",reason} counter (docs/architecture.md
// §7). Implementations must be safe for concurrent use.
type DeadLetterReporter interface {
	// DeadLettered reports one quarantined entry: its kind, the reason label and
	// the quarantined payload size.
	DeadLettered(kind buffer.Kind, reason string, bytes int64)
}

// ObservingDeadLetterSink decorates a DeadLetterSink and reports every
// successful write to rep. A nil rep (or nil next) leaves the sink unchanged, so
// the composition root can wire it unconditionally.
type ObservingDeadLetterSink struct {
	next DeadLetterSink
	rep  DeadLetterReporter
}

var _ DeadLetterSink = (*ObservingDeadLetterSink)(nil)

// NewObservingDeadLetterSink returns a sink that reports the payloads it wrote
// to rep. It returns next unchanged when rep is nil.
func NewObservingDeadLetterSink(next DeadLetterSink, rep DeadLetterReporter) DeadLetterSink {
	if rep == nil || next == nil {
		return next
	}
	return &ObservingDeadLetterSink{next: next, rep: rep}
}

// WriteDeadLetter implements DeadLetterSink.
func (s *ObservingDeadLetterSink) WriteDeadLetter(ctx context.Context, e buffer.Entry, reason string) error {
	if s == nil || s.next == nil {
		return errors.New("indexer: dead-letter sink is not configured")
	}
	if err := s.next.WriteDeadLetter(ctx, e, reason); err != nil {
		return err
	}
	if s.rep != nil {
		s.rep.DeadLettered(e.Kind, reason, int64(len(e.Payload)))
	}
	return nil
}
