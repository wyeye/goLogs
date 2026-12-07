package chunker

import (
	"context"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/dlq"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// Quarantine describes one buffer entry whose payload could not be decoded
// (R1-016: a poison entry must never be acknowledged and dropped silently).
type Quarantine struct {
	// Entry is the original buffer entry; its Payload is written unchanged.
	Entry buffer.Entry
	// Partition is the buffer partition the entry was read from.
	Partition int
	// BucketStartUS is the receive-hour bucket the entry belongs to.
	BucketStartUS int64
	// Reason is the metric/log label of the quarantine ("undecodable_lines").
	Reason string
}

// DeadLetterSink makes the payload of an undecodable entry durable so an operator
// can recover it, before the Chunker acknowledges (and thereby forgets) the entry.
// Implementations must be safe for concurrent use.
type DeadLetterSink interface {
	// Put stores the payload of q and returns nil once it is durable.
	Put(ctx context.Context, q Quarantine) error
}

// ObjectDeadLetter is the default DeadLetterSink: it writes the raw payloads to
// the object store through platform/dlq, i.e. under
//
//	dlq/chunker/<kind>/dt=<yyyymmdd>/p<partition>/<entry-id>-<reason>.ndjson
//
// which is the same layout the HotIndexer uses (stage=indexer) and which the
// Compactor's orphan GC does not touch (it only scans logs/ and spans/), so
// quarantined payloads stay until an operator removes them.
type ObjectDeadLetter struct {
	writer *dlq.Writer
}

var _ DeadLetterSink = (*ObjectDeadLetter)(nil)

// NewObjectDeadLetter returns a sink writing to store below prefix ("" means
// dlq.Prefix).
func NewObjectDeadLetter(store objstore.Store, prefix string) *ObjectDeadLetter {
	writer, err := dlq.NewWriter(store, prefix)
	if err != nil {
		// A nil store is a wiring bug; the sink reports it on every Put instead of
		// panicking at construction time.
		return &ObjectDeadLetter{}
	}
	return &ObjectDeadLetter{writer: writer}
}

// Put implements DeadLetterSink.
func (d *ObjectDeadLetter) Put(ctx context.Context, q Quarantine) error {
	kind := dlq.KindLog
	if q.Entry.Kind == buffer.KindSpan {
		kind = dlq.KindSpan
	}
	return d.writer.Write(ctx, dlq.Record{
		Stage:         dlq.StageChunker,
		Kind:          kind,
		Reason:        q.Reason,
		EntryID:       q.Entry.ID,
		Partition:     q.Partition,
		Service:       q.Entry.Service,
		RecvUS:        q.Entry.RecvUS,
		BucketStartUS: q.BucketStartUS,
		Count:         q.Entry.Count,
		Payload:       q.Entry.Payload,
	})
}
