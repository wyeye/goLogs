package chunker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
)

// Chunker consumes the chunker group of every buffer partition and commits
// glseg segments. It is safe to call FlushAll and the statistics accessors from
// another goroutine while Run is active.
type Chunker struct {
	cfg     Config
	loc     *time.Location
	log     *slog.Logger
	metrics Metrics

	running atomic.Bool
	// openRawLog/openRawSpan are the NDJSON bytes held by open, sealing and
	// pending builders, including the sealed ones that still wait for their
	// upload (they keep their rows in memory until the commit succeeded).
	openRawLog  atomic.Int64
	openRawSpan atomic.Int64
	// sealing counts builders that are being sealed/committed right now.
	sealing atomic.Int64

	// flushMu serializes flushes and the shutdown hand-off to closeConsumers:
	// once Run set closed, no new FlushAll may touch the spool directory.
	flushMu sync.Mutex
	closed  bool // guarded by flushMu

	// mu guards builders, pending and consumers.
	mu        sync.Mutex
	builders  map[builderKey]*segmentBuilder
	pending   []*segmentBuilder
	consumers map[int]buffer.Consumer

	// spoolMu guards spoolDir and spoolUnlock: the private per-process spool
	// directory of the spool files and the release function of its advisory lock
	// (see openSpoolDir).
	spoolMu     sync.Mutex
	spoolDir    string
	spoolUnlock func()

	// deferredMu guards deferredAcks: the entries of a partition whose
	// acknowledgement failed outside a builder commit (empty/unknown-kind/
	// quarantined payload, routing guard) and that tick retries through the
	// partition's current consumer. deferredOverflow records that the cap was
	// already logged for a partition.
	deferredMu       sync.Mutex
	deferredAcks     map[int]map[string]struct{}
	deferredOverflow map[int]bool
	// quarantineRetry holds, per partition, the undecodable entries whose
	// dead-letter write failed. They stay unacknowledged until a later tick
	// managed to quarantine them; without the retry they would sit in the
	// pending list (pinning the buffer's trim floor) until the next restart.
	quarantineRetry map[int][]quarantineJob
	// quarantineRetryBytes is, per partition, the payload bytes held by
	// quarantineRetry. The queue is bounded by entry count and by a byte budget
	// (maxQuarantineRetryBytes), so a burst of maximum-size entries cannot hold
	// gigabytes per partition outside c.openRawLog/openRawSpan (the chunker's
	// memory accounting).
	quarantineRetryBytes map[int]int64

	// refMu guards entryRefs: for every read-but-unacknowledged buffer entry the
	// number of builders that hold its records. The entry is acknowledged only
	// when the last of them committed (R1-006), so a mixed payload that fed
	// several builders is not acknowledged by the first commit. Entry ids are
	// only unique per partition (two streams can produce the same "<ms>-<seq>"),
	// so the key carries the partition.
	refMu     sync.Mutex
	entryRefs map[entryRefKey]int
}

// New validates cfg and returns a Chunker. It performs no I/O.
func New(cfg Config) (*Chunker, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if n := cfg.Buffer.Partitions(); n < 1 {
		return nil, fmt.Errorf("chunker: buffer reports %d partitions", n)
	}
	return &Chunker{
		cfg:                  cfg,
		loc:                  cfg.BucketLocation,
		log:                  cfg.Logger,
		metrics:              cfg.Metrics,
		builders:             make(map[builderKey]*segmentBuilder),
		consumers:            make(map[int]buffer.Consumer),
		entryRefs:            make(map[entryRefKey]int),
		deferredAcks:         make(map[int]map[string]struct{}),
		deferredOverflow:     make(map[int]bool),
		quarantineRetry:      make(map[int][]quarantineJob),
		quarantineRetryBytes: make(map[int]int64),
	}, nil
}

// LeaseName returns the lease name of a partition: "chunker:<partition>"
// (docs/architecture.md §3.1: one consumer per group and partition).
func LeaseName(partition int) string { return fmt.Sprintf("%s:%d", GroupName, partition) }

// Run consumes every partition until ctx is done: one worker goroutine per
// partition, each wrapped in lease.RunWithLease(LeaseName(p)) when Leases is
// configured. On shutdown it flushes every open builder with a fresh 30s
// context (best effort, so a cancelled worker context does not lose segments)
// and returns ctx.Err().
func (c *Chunker) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("chunker: nil context")
	}
	if !c.running.CompareAndSwap(false, true) {
		return errors.New("chunker: Run is already running")
	}
	defer c.running.Store(false)
	c.flushMu.Lock()
	c.closed = false
	c.flushMu.Unlock()

	// Segment files of this process live in a private spool directory with an
	// advisory lock, so a second chunker on the same host (shared /tmp) can tell
	// a live spool from a crashed one instead of deleting it by age.
	if err := c.openSpoolDir(); err != nil {
		return err
	}
	defer c.closeSpoolDir()

	// A crashed predecessor may have left spool files behind; they are only
	// removed after a commit succeeded, so sweep the ones of dead owners at start
	// (N-04). The private directory of this process is skipped by its lock.
	if dirs, files := c.sweepSpoolFiles(); dirs > 0 || files > 0 {
		c.log.Info("chunker: removed stale spool files",
			"dirs", dirs, "files", files, "parent", c.cfg.TempDir)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	partitions := c.cfg.Buffer.Partitions()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			err := c.runPartitionWithLease(runCtx, partition)
			if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			c.log.Error("chunker partition worker stopped", "partition", partition, "error", err)
			cancel() // a failed worker must not leave the others consuming forever
		}(p)
	}
	wg.Wait()
	cancel()

	// Best-effort flush: the run context is already cancelled, so use a fresh
	// one (docs/architecture.md §3: nothing may be lost on a graceful shutdown).
	// The partition consumers stay open until the flush acknowledged the
	// entries; only then are they closed. Holding flushMu across the final
	// flush, the retries and closeConsumers guarantees that every flush
	// goroutine converged before Run returns and the deferred closeSpoolDir
	// removes the spool directory (no goroutine may still spool a file).
	fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), flushTimeout)
	var flushErr error
	func() {
		c.flushMu.Lock()
		defer c.flushMu.Unlock()
		flushErr = c.flushWhereLocked(fctx, nil)
		// Retry the acknowledgements that failed outside a builder commit through
		// the consumers that are still open (the buffered entries stay pending
		// otherwise), and give a recovered dead-letter sink one last chance at the
		// quarantines that are still queued (best effort: what fails stays pending).
		for p := 0; p < partitions; p++ {
			c.retryDeferredAcks(fctx, p)
			c.retryQuarantines(fctx, p)
		}
		fcancel()
		c.closed = true
		c.closeConsumers()
	}()
	if flushErr != nil {
		c.log.Error("chunker shutdown flush incomplete", "error", flushErr)
	}

	switch {
	case firstErr != nil:
		return errors.Join(firstErr, flushErr)
	case flushErr != nil:
		return flushErr
	default:
		return ctx.Err() // context.Canceled for a graceful shutdown
	}
}

// setConsumer remembers the consumer of a partition so the shutdown flush can
// acknowledge entries after the worker returned.
func (c *Chunker) setConsumer(partition int, cons buffer.Consumer) {
	c.mu.Lock()
	c.consumers[partition] = cons
	c.mu.Unlock()
}

// ownsPartition reports whether this process currently has an open consumer for
// partition. A builder whose partition is no longer owned must not keep retrying
// with the acker of a closed consumer (HI-07/N-04).
func (c *Chunker) ownsPartition(partition int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.consumers[partition] != nil
}

// ackerFor returns the Ack method of the partition's current consumer, if this
// process still owns it. The acker is resolved at commit time instead of being
// captured in the builder, so a builder that survives a lease loss cannot pin
// refs by acknowledging through a closed consumer (HI-07/N-04).
func (c *Chunker) ackerFor(partition int) (acker, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cons := c.consumers[partition]
	if cons == nil {
		return nil, false
	}
	return cons.Ack, true
}

// closeConsumers closes every partition consumer.
func (c *Chunker) closeConsumers() {
	c.mu.Lock()
	cons := make([]buffer.Consumer, 0, len(c.consumers))
	for p, cc := range c.consumers {
		cons = append(cons, cc)
		delete(c.consumers, p)
	}
	c.mu.Unlock()
	for _, cc := range cons {
		if err := cc.Close(); err != nil {
			c.log.Warn("close buffer consumer", "error", err)
		}
	}
	// The deferred acks of this process are dropped: an entry that is still
	// unacknowledged stays in the buffer and the next owner re-reads it.
	c.dropAllDeferredAcks()
	c.dropAllQuarantineRetries()
	// The entries of a builder that could not be committed stay in the buffer's
	// pending list; the next owner replays them. Only the spool files and the
	// references must not survive the shutdown (spool leak).
	c.discardPending(-1, true, "shutdown")
}

// runPartitionWithLease runs the partition worker, guarded by the Redis lease
// when leasing is configured. Taking over a partition (the previous owner died)
// makes the worker's consumer recover the group's unacknowledged entries.
func (c *Chunker) runPartitionWithLease(ctx context.Context, partition int) error {
	run := func(runCtx context.Context) error { return c.runPartition(runCtx, partition) }
	if c.cfg.Leases == nil {
		return run(ctx)
	}
	name := LeaseName(partition)
	// A lost lease (Redis failover, long pause) only concerns this partition:
	// commit what the worker holds, drop its consumer and go back to acquiring
	// the lease. It must not take the other partitions (or the process) down.
	for {
		err := c.cfg.Leases.RunWithLease(ctx, name, c.cfg.NodeID, c.cfg.LeaseTTL, run)
		if !errors.Is(err, lease.ErrLost) || ctx.Err() != nil {
			return err
		}
		c.log.Warn("chunker partition lease lost; flushing and re-acquiring", "partition", partition, "error", err)
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushTimeout)
		if ferr := c.flushPartition(fctx, partition); ferr != nil {
			c.log.Error("chunker flush after lease loss incomplete", "partition", partition, "error", ferr)
		}
		cancel()
		c.closeConsumer(partition)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(leaseRetryDelay):
		}
	}
}

// leaseRetryDelay spaces the re-acquisition of a lost partition lease.
const leaseRetryDelay = time.Second

// errPartitionLost reports that this process no longer owns a partition, so a
// builder of it must be discarded instead of acknowledged (HI-07/N-04).
var errPartitionLost = errors.New("chunker: partition no longer owned")

// Spool files are named golog-seg-<random>.glseg by segmentBuilder.encode, inside
// the per-process spool directory (spool.go).
const (
	spoolFilePrefix = "golog-seg-"
	spoolFileSuffix = ".glseg"
)

// closeConsumer closes the consumer of one partition.
func (c *Chunker) closeConsumer(partition int) {
	// Best effort: retry the deferred acks while the consumer is still open. What
	// still fails stays pending in the buffer for the next owner of the partition.
	rctx, cancel := context.WithTimeout(context.Background(), ackRetryTimeout)
	c.retryDeferredAcks(rctx, partition)
	cancel()

	c.mu.Lock()
	cons := c.consumers[partition]
	delete(c.consumers, partition)
	c.mu.Unlock()
	if cons != nil {
		if err := cons.Close(); err != nil {
			c.log.Warn("close buffer consumer", "partition", partition, "error", err)
		}
	}
	// This process can no longer acknowledge the partition's entries; the next
	// owner's recovery re-reads them, so the retry set is dropped.
	c.dropDeferredAcks(partition)
	c.dropQuarantineRetries(partition)
	// A pending builder of this partition can no longer be acknowledged through
	// this process. Discard it (without acking) so it neither pins entry refs
	// nor keeps re-uploading to S3 every tick (HI-07/N-04).
	c.discardPending(partition, false, "partition lease lost")
}

// runPartition reads entries of one partition until ctx is done.
func (c *Chunker) runPartition(ctx context.Context, partition int) error {
	cons, err := c.cfg.Buffer.NewConsumer(GroupName, partition, c.cfg.NodeID)
	if err != nil {
		return fmt.Errorf("chunker: partition %d: new consumer: %w", partition, err)
	}
	c.setConsumer(partition, cons)

	pause := time.Duration(0)
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		// Backpressure (R1-003): while too many commits are failing or too much
		// data is spooled, do not read new entries at all. The entries stay in the
		// durable buffer (the collector's own backpressure pushes back upstream),
		// so this is a pause and not data loss; tick keeps retrying the pending
		// commits while we wait.
		if c.backpressured() {
			c.tick(ctx, partition)
			if pause == 0 {
				pause = backpressureMinDelay
			} else if pause *= 2; pause > backpressureMaxDelay {
				pause = backpressureMaxDelay
			}
			if err := sleepCtx(ctx, pause, backpressureMaxDelay); err != nil {
				return err
			}
			continue
		}
		pause = 0

		entries, err := cons.Read(ctx, c.readBatch(), c.cfg.ReadBlock)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if errors.Is(err, buffer.ErrClosed) {
				return fmt.Errorf("chunker: partition %d: %w", partition, err)
			}
			// A buffer hiccup must not kill the service; the unacked entries stay
			// pending and are re-read once the consumer recovers.
			c.log.Error("chunker buffer read failed", "partition", partition, "error", err)
			if err := sleepCtx(ctx, readRetryDelay, readRetryDelay); err != nil {
				return err
			}
			continue
		}
		if err := c.handleEntries(ctx, partition, cons, entries); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("chunker: partition %d: %w", partition, err)
		}
		c.tick(ctx, partition)
	}
}

// handleEntries decodes the entries of one Read and routes their records into
// the partition's builders.
func (c *Chunker) handleEntries(ctx context.Context, partition int, cons buffer.Consumer, entries []buffer.Entry) error {
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.handleEntry(ctx, partition, cons, e)
	}
	return nil
}

// handleEntry decodes one entry and adds its records to the matching builders.
// The entry is acknowledged only by the builder commits (or, for a payload that
// cannot be decoded at all, only after it was quarantined in the dead-letter
// sink, R1-016).
func (c *Chunker) handleEntry(ctx context.Context, partition int, cons buffer.Consumer, e buffer.Entry) {
	kind, ok := segmentKindOf(e.Kind)
	if !ok {
		c.log.Warn("chunker: dropping entry of unknown kind", "entry_id", e.ID, "kind", uint8(e.Kind))
		c.metrics.EntriesRead(e.Kind, 1, 0, 0)
		c.ackNow(ctx, partition, cons, e.ID)
		return
	}
	recvUS := e.RecvUS
	if recvUS <= 0 {
		// A producer that forgot recv_us must not create an already ancient
		// bucket; use the seal clock instead.
		recvUS = c.nowUS()
	}
	bucket := BucketStart(recvUS, c.loc)

	switch kind {
	case domain.SegmentLog:
		recs, malformed := decodeLogs(e.Payload)
		c.metrics.EntriesRead(e.Kind, 1, len(recs), malformed)
		if !c.acceptPayload(ctx, partition, bucket, cons, e, kind, len(recs), malformed) {
			return
		}
		// Hold one guard reference while the entry is routed to all of its
		// builders. Without it the first group's builder could seal and commit
		// synchronously and acknowledge the entry before the next group was even
		// added (CR-01); a crash would then lose that group's rows.
		c.refAdd(partition, e.ID)
		for _, g := range groupLogs(recs, e.Service) {
			c.addLogGroup(ctx, partition, bucket, g.service, g.recs, e.ID, recvUS)
		}
		c.releaseEntryGuard(ctx, partition, cons, e.ID)
	case domain.SegmentSpan:
		spans, malformed := decodeSpans(e.Payload)
		c.metrics.EntriesRead(e.Kind, 1, len(spans), malformed)
		if !c.acceptPayload(ctx, partition, bucket, cons, e, kind, len(spans), malformed) {
			return
		}
		c.refAdd(partition, e.ID)
		for _, g := range groupSpans(spans, e.Service) {
			c.addSpanGroup(ctx, partition, bucket, g.service, g.recs, e.ID, recvUS)
		}
		c.releaseEntryGuard(ctx, partition, cons, e.ID)
	}
}

// releaseEntryGuard releases the routing guard reference of an entry. The
// entry is acknowledged only if no builder holds a reference any more; a failed
// ack is queued in the deferred ack set and retried on the next tick through the
// partition's current consumer (Ack is idempotent).
func (c *Chunker) releaseEntryGuard(ctx context.Context, partition int, cons buffer.Consumer, id string) {
	if err := c.ackCommitted(ctx, partition, cons.Ack, []string{id}); err != nil {
		// ackCommitted restored the guard reference on failure. This reference
		// has no builder whose retry could release it again, so drop it here:
		// leaving it would keep the entry's ref count above zero forever and a
		// later builder could never acknowledge it. The entry's rows are already
		// committed; its ack is retried from the deferred ack set, and if that
		// keeps failing it stays pending in the buffer until the next owner's
		// recovery re-reads and re-acknowledges it (at worst it is stored twice
		// and deduplicated by id at query time).
		c.refRelease(partition, []string{id})
		c.deferAck(partition, id)
		c.log.Warn("chunker: acknowledge after routing entry failed; entry stays pending",
			"entry_id", id, "partition", partition, "error", err)
	}
}

// acceptPayload applies the poison-entry rule of R1-016 and reports whether the
// decoded records have to be stored.
//
//   - Some lines decoded, some did not: the entry is stored and acknowledged as
//     before; the undecodable lines are counted by Metrics.EntriesRead.
//   - Nothing decoded and nothing was malformed (empty payload, blank lines):
//     there is nothing to keep, acknowledge immediately.
//   - Nothing decoded but lines were malformed: the payload is quarantined in the
//     dead-letter sink and only then acknowledged. If the quarantine write fails
//     the entry stays unacknowledged (no silent data loss).
func (c *Chunker) acceptPayload(ctx context.Context, partition int, bucket int64, cons buffer.Consumer, e buffer.Entry, kind domain.SegmentKind, records, malformed int) bool {
	if records > 0 {
		if malformed > 0 {
			c.log.Warn("chunker: undecodable lines dropped from a partially decodable entry",
				"entry_id", e.ID, "kind", kind.String(), "malformed_lines", malformed, "records", records)
		}
		return true
	}
	if malformed == 0 {
		c.ackNow(ctx, partition, cons, e.ID)
		return false
	}
	if err := c.quarantine(ctx, partition, bucket, e, kind); err != nil {
		c.log.Error("chunker: quarantining an undecodable entry failed; leaving it unacknowledged and retrying",
			"entry_id", e.ID, "kind", kind.String(), "malformed_lines", malformed,
			"payload_bytes", len(e.Payload), "error", err)
		c.deferQuarantine(partition, quarantineJob{entry: e, bucket: bucket, kind: kind})
		return false
	}
	c.ackNow(ctx, partition, cons, e.ID)
	return false
}

// quarantine writes the raw payload of an undecodable entry to the dead-letter
// sink (R1-016).
func (c *Chunker) quarantine(ctx context.Context, partition int, bucket int64, e buffer.Entry, kind domain.SegmentKind) error {
	const reason = "undecodable_lines"
	q := Quarantine{Entry: e, Partition: partition, BucketStartUS: bucket, Reason: reason}
	if err := c.cfg.DeadLetter.Put(ctx, q); err != nil {
		return err
	}
	if m, ok := c.metrics.(DeadLetterMetrics); ok {
		m.DeadLettered(kind, reason, int64(len(e.Payload)))
	}
	return nil
}

// addLogGroup adds the log records of one service to its builder, sealing it
// right away when it reached the size target.
func (c *Chunker) addLogGroup(ctx context.Context, partition int, bucket int64, service string, recs []domain.LogRecord, entryID string, recvUS int64) {
	key := builderKey{partition: partition, kind: domain.SegmentLog, service: service, bucketStartUS: bucket}
	c.addToBuilder(ctx, key, entryID, recvUS, func(b *segmentBuilder) int {
		before := b.rawBytes()
		b.addLogRecords(recs)
		return b.rawBytes() - before
	})
}

// addSpanGroup adds the spans of one service to its builder.
func (c *Chunker) addSpanGroup(ctx context.Context, partition int, bucket int64, service string, spans []tracingdomain.Span, entryID string, recvUS int64) {
	key := builderKey{partition: partition, kind: domain.SegmentSpan, service: service, bucketStartUS: bucket}
	c.addToBuilder(ctx, key, entryID, recvUS, func(b *segmentBuilder) int {
		before := b.rawBytes()
		b.addSpans(spans)
		return b.rawBytes() - before
	})
}

// addToBuilder gets (or opens) the builder of key, adds the rows through add and
// seals the builder when it reached the segment target size.
func (c *Chunker) addToBuilder(ctx context.Context, key builderKey, entryID string, recvUS int64, add func(*segmentBuilder) int) {
	for {
		b := c.getOrCreate(key)
		b.mu.Lock()
		if b.sealing {
			// The builder was sealed concurrently; a fresh one is opened.
			b.mu.Unlock()
			continue
		}
		delta := add(b)
		if b.addEntry(entryID, recvUS) {
			// The entry fed this builder; it may only be acknowledged once every
			// builder it fed committed (R1-006). The reference is taken under b.mu
			// so a concurrent FlushAll cannot commit the builder in between.
			c.refAdd(key.partition, entryID)
		}
		raw := b.rawBytes()
		rows := b.rows
		b.mu.Unlock()

		c.rawAdd(key.kind, int64(delta))
		if rows > 0 && raw >= c.cfg.SegmentTargetRawBytes {
			if c.detach(b) {
				c.seal(ctx, b)
			}
		}
		return
	}
}

// getOrCreate returns the builder of key, opening one when needed.
func (c *Chunker) getOrCreate(key builderKey) *segmentBuilder {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, ok := c.builders[key]; ok {
		return b
	}
	b := newSegmentBuilder(key, c.cfg, c.nowUS())
	c.builders[key] = b
	return b
}

// detach marks b sealed and removes it from the open set; only the caller that
// wins the race may commit it.
func (c *Chunker) detach(b *segmentBuilder) bool {
	b.mu.Lock()
	if b.sealing {
		b.mu.Unlock()
		return false
	}
	b.sealing = true
	b.mu.Unlock()

	c.mu.Lock()
	if c.builders[b.key] == b {
		delete(c.builders, b.key)
	}
	c.mu.Unlock()
	c.sealing.Add(1)
	return true
}

// seal commits one detached builder.
func (c *Chunker) seal(ctx context.Context, b *segmentBuilder) {
	if err := c.finish(ctx, b); err != nil {
		c.log.Error("segment not committed; keeping its entries for the next tick",
			"kind", b.key.kind.String(), "service", b.key.service,
			"partition", b.key.partition, "error", err)
	}
}

// finish runs the commit protocol and updates the accounting. A failed commit
// keeps the builder (with its entry ids and its spool file) in the pending list,
// so nothing is ever acknowledged or dropped before the manifest insert
// succeeded.
func (c *Chunker) finish(ctx context.Context, b *segmentBuilder) error {
	defer c.sealing.Add(-1)
	err := c.commitWithRetries(ctx, b)
	if err != nil {
		if errors.Is(err, errPartitionLost) || !c.ownsPartition(b.key.partition) {
			// The partition was taken over. The entries were never acknowledged,
			// so they are still in the new owner's pending list; discarding the
			// builder prevents a stale acker from pinning refs forever and
			// removes its spool file (HI-07/N-04).
			c.discard(b, "partition no longer owned")
			return nil
		}
		c.pushPending(b)
		return err
	}
	// The rows were taken out of the gauge when the builder was spooled (see
	// commitWithRetries); only a builder that never spooled still holds bytes.
	b.mu.Lock()
	raw := int64(0)
	if !b.dropped {
		raw = int64(b.rawBytes())
	}
	b.mu.Unlock()
	if raw > 0 {
		c.rawAdd(b.key.kind, -raw)
	}
	b.reset()
	return nil
}

// ackNow acknowledges one entry that produced no rows (empty payload, unknown
// kind, only malformed lines). A failure is not fatal: the id is queued in the
// deferred ack set and retried on the next tick through the partition's current
// consumer, while the entry stays pending in the buffer until then.
func (c *Chunker) ackNow(ctx context.Context, partition int, cons buffer.Consumer, id string) {
	if err := cons.Ack(ctx, id); err != nil {
		c.deferAck(partition, id)
		c.log.Warn("acknowledge entry without rows; retrying on the next tick",
			"entry_id", id, "partition", partition, "error", err)
	}
}

// ackRetryTimeout bounds the best-effort deferred-ack retry when a partition's
// consumer is about to close (closeConsumer).
const ackRetryTimeout = 5 * time.Second

// maxDeferredAcksPerPartition bounds the retry set of one partition. Dropping an
// id from it is safe: the entry remains pending in the buffer, so the next owner
// of the partition re-reads it (the retry set is only an optimisation that avoids
// a duplicate segment until then).
const maxDeferredAcksPerPartition = 100_000

// deferAck records that the acknowledgement of an entry of partition failed
// outside a builder commit (empty payload, unknown kind, quarantined payload or
// the routing guard of an already committed entry). tick retries the set through
// the partition's current consumer; if that keeps failing the next owner of the
// partition re-reads the entry, which is at-least-once safe.
func (c *Chunker) deferAck(partition int, id string) {
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	set := c.deferredAcks[partition]
	if set == nil {
		set = make(map[string]struct{})
		c.deferredAcks[partition] = set
	}
	if _, ok := set[id]; ok {
		return
	}
	if len(set) >= maxDeferredAcksPerPartition {
		if !c.deferredOverflow[partition] {
			c.deferredOverflow[partition] = true
			c.log.Warn("chunker: deferred ack set is full; further unacknowledged entries stay pending for the next owner",
				"partition", partition, "max_entries", maxDeferredAcksPerPartition)
		}
		return
	}
	set[id] = struct{}{}
}

// retryDeferredAcks retries the entries of partition whose acknowledgement failed
// outside a builder commit, through the partition's CURRENT consumer (ackerFor).
// Successfully acknowledged ids leave the set; on failure they are kept for the
// next tick (Ack is idempotent, so a re-acknowledged id is harmless).
func (c *Chunker) retryDeferredAcks(ctx context.Context, partition int) {
	ids := c.deferredSnapshot(partition)
	if len(ids) == 0 {
		return
	}
	ac, owned := c.ackerFor(partition)
	if !owned {
		return
	}
	if err := ac(ctx, ids...); err != nil {
		c.log.Debug("chunker: deferred acknowledge retry failed",
			"partition", partition, "entries", len(ids), "error", err)
		return
	}
	c.clearDeferred(partition, ids)
	c.log.Debug("chunker: acknowledged deferred entries", "partition", partition, "entries", len(ids))
}

// deferredSnapshot returns a copy of the deferred ack ids of partition.
func (c *Chunker) deferredSnapshot(partition int) []string {
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	set := c.deferredAcks[partition]
	if len(set) == 0 {
		return nil
	}
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	return ids
}

// clearDeferred removes the acknowledged ids from the deferred set of partition.
func (c *Chunker) clearDeferred(partition int, ids []string) {
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	set := c.deferredAcks[partition]
	for _, id := range ids {
		delete(set, id)
	}
	if len(set) == 0 {
		delete(c.deferredAcks, partition)
		delete(c.deferredOverflow, partition)
	}
}

// dropDeferredAcks forgets the deferred acks of partition: this process no
// longer owns it, so the next owner's recovery re-reads the entries.
func (c *Chunker) dropDeferredAcks(partition int) {
	c.deferredMu.Lock()
	delete(c.deferredAcks, partition)
	delete(c.deferredOverflow, partition)
	c.deferredMu.Unlock()
}

// dropAllDeferredAcks forgets every deferred ack (shutdown).
func (c *Chunker) dropAllDeferredAcks() {
	c.deferredMu.Lock()
	c.deferredAcks = make(map[int]map[string]struct{})
	c.deferredOverflow = make(map[int]bool)
	c.deferredMu.Unlock()
}

// DeferredAcks returns the number of entries of partition whose acknowledgement
// is waiting for the tick retry (statistics and tests).
func (c *Chunker) DeferredAcks(partition int) int {
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	return len(c.deferredAcks[partition])
}

// quarantineJob is an undecodable entry waiting for a successful dead-letter
// write.
type quarantineJob struct {
	entry  buffer.Entry
	bucket int64
	kind   domain.SegmentKind
}

// maxQuarantineRetriesPerPartition bounds the entry count of the retry queue and
// maxQuarantineRetryBytes its payload bytes (each entry is at most
// buffer.MaxEntryBytes, so the count cap alone would allow tens of MiB per
// partition). Entries beyond either bound stay pending in the buffer for the next
// owner of the partition, as before.
const (
	maxQuarantineRetriesPerPartition = 32
	maxQuarantineRetryBytes          = 8 << 20
)

// deferQuarantine queues a failed quarantine for the next ticks.
func (c *Chunker) deferQuarantine(partition int, job quarantineJob) {
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	jobs := c.quarantineRetry[partition]
	size := int64(len(job.entry.Payload))
	bytes := c.quarantineRetryBytes[partition]
	if len(jobs) >= maxQuarantineRetriesPerPartition || bytes+size > maxQuarantineRetryBytes {
		c.log.Warn("chunker: quarantine retry queue is full; the entry stays pending for the next owner",
			"partition", partition, "entry_id", job.entry.ID,
			"entries", len(jobs), "max_entries", maxQuarantineRetriesPerPartition,
			"retry_bytes", bytes, "max_bytes", int64(maxQuarantineRetryBytes),
			"payload_bytes", size)
		return
	}
	c.quarantineRetry[partition] = append(jobs, job)
	c.quarantineRetryBytes[partition] = bytes + size
}

// retryQuarantines retries the failed dead-letter writes of partition and
// acknowledges every entry that was quarantined now. It stops at the first
// failure (the sink is probably down) and keeps the rest for the next tick.
func (c *Chunker) retryQuarantines(ctx context.Context, partition int) {
	c.deferredMu.Lock()
	jobs := c.quarantineRetry[partition]
	c.quarantineRetry[partition] = nil
	c.quarantineRetryBytes[partition] = 0
	c.deferredMu.Unlock()
	if len(jobs) == 0 {
		return
	}
	ac, owned := c.ackerFor(partition)
	if !owned {
		return
	}
	for i, job := range jobs {
		if ctx.Err() != nil {
			c.requeueQuarantines(partition, jobs[i:])
			return
		}
		if err := c.quarantine(ctx, partition, job.bucket, job.entry, job.kind); err != nil {
			c.log.Warn("chunker: quarantine retry failed", "entry_id", job.entry.ID,
				"partition", partition, "error", err)
			c.requeueQuarantines(partition, jobs[i:])
			return
		}
		if err := ac(ctx, job.entry.ID); err != nil {
			// Quarantined but not acknowledged: the generic deferred-ack retry
			// takes over (an ack is idempotent).
			c.deferAck(partition, job.entry.ID)
			c.log.Warn("chunker: acknowledging a quarantined entry failed; retrying on the next tick",
				"entry_id", job.entry.ID, "partition", partition, "error", err)
		}
	}
}

// requeueQuarantines puts jobs back in front of any newly queued ones. Their
// payload bytes are already resident, so they are requeued even when the queue
// was refilled meanwhile; the accounting may then exceed the budget, which only
// makes deferQuarantine refuse new jobs (better than dropping a held payload).
func (c *Chunker) requeueQuarantines(partition int, jobs []quarantineJob) {
	if len(jobs) == 0 {
		return
	}
	c.deferredMu.Lock()
	defer c.deferredMu.Unlock()
	bytes := c.quarantineRetryBytes[partition]
	for i := range jobs {
		bytes += int64(len(jobs[i].entry.Payload))
	}
	c.quarantineRetryBytes[partition] = bytes
	c.quarantineRetry[partition] = append(append([]quarantineJob(nil), jobs...), c.quarantineRetry[partition]...)
}

// dropQuarantineRetries forgets the retry queue of partition (it is no longer
// owned; the next owner re-reads the entries).
func (c *Chunker) dropQuarantineRetries(partition int) {
	c.deferredMu.Lock()
	delete(c.quarantineRetry, partition)
	delete(c.quarantineRetryBytes, partition)
	c.deferredMu.Unlock()
}

// dropAllQuarantineRetries forgets every retry queue (shutdown).
func (c *Chunker) dropAllQuarantineRetries() {
	c.deferredMu.Lock()
	c.quarantineRetry = make(map[int][]quarantineJob)
	c.quarantineRetryBytes = make(map[int]int64)
	c.deferredMu.Unlock()
}

// pushPending queues a builder whose commit failed for the next tick.
func (c *Chunker) pushPending(b *segmentBuilder) {
	c.mu.Lock()
	c.pending = append(c.pending, b)
	c.mu.Unlock()
}

// discard releases the entry references of a builder WITHOUT acknowledging them
// and removes its spool file (HI-07/N-04). The entries stay in the buffer's
// pending list, so the next owner of the partition re-reads them.
func (c *Chunker) discard(b *segmentBuilder, reason string) {
	partition := b.key.partition
	b.mu.Lock()
	ids := append([]string(nil), b.entries...)
	raw := int64(0)
	if !b.dropped {
		raw = int64(b.rawBytes())
	}
	path := ""
	if b.prepared != nil {
		path = b.prepared.path
	}
	b.mu.Unlock()

	if len(ids) > 0 {
		c.refRelease(partition, ids)
	}
	if raw > 0 {
		c.rawAdd(b.key.kind, -raw)
	}
	if path != "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			c.log.Warn("chunker: remove spool file of a discarded builder", "path", path, "error", err)
		}
	}
	b.reset()
	c.log.Warn("chunker: discarded a segment builder without acknowledging its entries",
		"kind", b.key.kind.String(), "service", b.key.service, "partition", partition, "reason", reason)
}

// discardPending removes and discards the pending builders of partition (all
// partitions when all is true).
func (c *Chunker) discardPending(partition int, all bool, reason string) {
	c.mu.Lock()
	var keep, gone []*segmentBuilder
	for _, b := range c.pending {
		if all || b.key.partition == partition {
			gone = append(gone, b)
		} else {
			keep = append(keep, b)
		}
	}
	c.pending = keep
	c.mu.Unlock()
	for _, b := range gone {
		c.discard(b, reason)
	}
}

// sweepSpoolFiles removes what a crashed predecessor left behind: the private
// spool directories of dead owners (their advisory lock is free). The private
// directory of this process is skipped (its lock is held and its path is
// compared explicitly), so a live chunker on the same host is never swept by
// age (N-04).
func (c *Chunker) sweepSpoolFiles() (dirs, files int) {
	entries, err := os.ReadDir(c.cfg.TempDir)
	if err != nil {
		c.log.Warn("chunker: scan spool parent directory", "dir", c.cfg.TempDir, "error", err)
		return 0, 0
	}
	own := c.spoolDirPath()
	for _, de := range entries {
		name := de.Name()
		path := filepath.Join(c.cfg.TempDir, name)
		if de.IsDir() {
			if !strings.HasPrefix(name, spoolDirPrefix) || path == own {
				continue
			}
			// Only a directory whose advisory lock is free belongs to a dead
			// owner; a busy lock means another chunker is still using it.
			unlock, claimed, err := claimStaleSpoolDir(path)
			if err != nil {
				c.log.Warn("chunker: inspect spool directory", "path", path, "error", err)
				continue
			}
			if !claimed {
				continue
			}
			n := countFiles(path)
			if err := os.RemoveAll(path); err != nil {
				c.log.Warn("chunker: remove stale spool directory", "path", path, "error", err)
				unlock()
				continue
			}
			unlock()
			dirs++
			files += n
			continue
		}
	}
	return dirs, files
}

// countFiles returns the number of regular files below dir (for the sweep log),
// excluding the lock file itself.
func countFiles(dir string) int {
	n := 0
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() && filepath.Base(path) != spoolLockFile {
			n++
		}
		return nil
	})
	return n
}

// PendingSpoolBytes returns the total size of the spooled segment files of the
// builders that wait for their retry (R1-003).
func (c *Chunker) PendingSpoolBytes() int64 {
	c.mu.Lock()
	pending := append([]*segmentBuilder(nil), c.pending...)
	c.mu.Unlock()
	var total int64
	for _, b := range pending {
		b.mu.Lock()
		if b.prepared != nil {
			total += b.prepared.size
		}
		b.mu.Unlock()
	}
	return total
}

// readBatch returns the number of entries one Read may return: normally
// ReadBatch, but reduced to the remaining pending budget so a single Read cannot
// overrun the backpressure cap (R1-003). Entries that were already read must be
// processed before the worker may pause, because a live consumer is not offered
// them a second time — only a new owner of the partition recovers them.
func (c *Chunker) readBatch() int {
	c.mu.Lock()
	pending, sealing := len(c.pending), int(c.sealing.Load())
	c.mu.Unlock()
	batch := c.cfg.ReadBatch
	if budget := c.cfg.MaxPendingBuilders - pending - sealing; budget < batch {
		batch = budget
	}
	if batch < 1 {
		batch = 1
	}
	return batch
}

// backpressured reports whether the partition workers must stop reading new
// buffer entries (R1-003): too many failing builders, too much spool disk, or a
// memory footprint above the configured cap that the seal valve cannot reduce
// because the commits themselves are failing.
func (c *Chunker) backpressured() bool {
	c.mu.Lock()
	pending, sealing := len(c.pending), int(c.sealing.Load())
	c.mu.Unlock()
	if pending+sealing >= c.cfg.MaxPendingBuilders {
		return true
	}
	if c.PendingSpoolBytes() >= c.cfg.MaxPendingSpoolBytes {
		return true
	}
	return c.OpenFootprintBytes() > c.cfg.MaxOpenRawBytes
}

// tick performs the periodic seal checks (age, memory pressure, builder count)
// and retries one failed commit. It runs after every Read, so it is also the
// "timer" of the SegmentMaxAge check (at most ReadBlock late).
func (c *Chunker) tick(ctx context.Context, partition int) {
	now := c.nowUS()
	maxAgeUS := c.cfg.SegmentMaxAge.Microseconds()

	for _, b := range c.snapshotPartition(partition) {
		if ctx.Err() != nil {
			return
		}
		b.mu.Lock()
		rows, raw, oldest := b.rows, int64(b.rawBytes()), b.oldestRecvUS
		entries := len(b.entries)
		b.mu.Unlock()
		if rows == 0 {
			// A builder that holds only records already present (glseg
			// de-duplicates by id) has nothing to store; seal it so its entries
			// are acknowledged instead of lingering.
			if entries > 0 && c.detach(b) {
				c.seal(ctx, b)
			}
			continue
		}
		aged := maxAgeUS > 0 && oldest > 0 && now-oldest >= maxAgeUS
		if aged || raw >= int64(c.cfg.SegmentTargetRawBytes) {
			if c.detach(b) {
				c.seal(ctx, b)
			}
		}
	}

	c.enforceBuilderPressure(ctx, partition)
	c.enforceMemoryPressure(ctx)
	c.retryPending(ctx, partition)
	c.retryDeferredAcks(ctx, partition)
	c.retryQuarantines(ctx, partition)
	c.reportGauges()
}

// openBuilderCount returns the number of open builders of one partition.
func (c *Chunker) openBuilderCount(partition int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for k := range c.builders {
		if k.partition == partition {
			n++
		}
	}
	return n
}

// enforceBuilderPressure seals the oldest builders of partition while it holds
// more than MaxOpenBuilders open builders (R1-029). The number of builders is
// unbounded otherwise — service-name churn makes one builder per (service,
// bucket) — and every builder costs BuilderOverheadBytes even when its rows are
// tiny, so the raw-byte valve above would never notice the overhead.
func (c *Chunker) enforceBuilderPressure(ctx context.Context, partition int) {
	for attempt := 0; attempt <= c.cfg.MaxOpenBuilders; attempt++ {
		if ctx.Err() != nil {
			return
		}
		if c.openBuilderCount(partition) <= c.cfg.MaxOpenBuilders {
			return
		}
		b := c.oldestBuilder(partition)
		if b == nil {
			return
		}
		if !c.detach(b) {
			continue
		}
		c.seal(ctx, b)
	}
}

// oldestBuilder returns the open builder of partition with the oldest creation
// time (the tie is broken by the builder key, so the choice is deterministic).
func (c *Chunker) oldestBuilder(partition int) *segmentBuilder {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out *segmentBuilder
	for k, b := range c.builders {
		if k.partition != partition {
			continue
		}
		if out == nil || b.createdUS < out.createdUS ||
			(b.createdUS == out.createdUS && lessBuilderKey(k, out.key)) {
			out = b
		}
	}
	return out
}

// lessBuilderKey orders builder keys.
func lessBuilderKey(a, b builderKey) bool {
	if a.kind != b.kind {
		return a.kind < b.kind
	}
	if a.service != b.service {
		return a.service < b.service
	}
	return a.bucketStartUS < b.bucketStartUS
}

// OpenFootprintBytes returns the estimated memory footprint of the builders: the
// NDJSON bytes of open builders plus BuilderOverheadBytes per open, sealing or
// pending builder (R1-029: the seen map, the row-ref slice and the glseg builder
// of one builder cost memory that RawBytes does not see).
func (c *Chunker) OpenFootprintBytes() int64 {
	c.mu.Lock()
	n := len(c.builders) + len(c.pending) + int(c.sealing.Load())
	c.mu.Unlock()
	return c.OpenRawBytes() + int64(n)*c.cfg.BuilderOverheadBytes
}

// snapshot returns the currently open builders of every partition.
func (c *Chunker) snapshot() []*segmentBuilder {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*segmentBuilder, 0, len(c.builders))
	for _, b := range c.builders {
		out = append(out, b)
	}
	return out
}

// snapshotPartition returns the currently open builders of one partition.
func (c *Chunker) snapshotPartition(partition int) []*segmentBuilder {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*segmentBuilder, 0, len(c.builders))
	for k, b := range c.builders {
		if k.partition == partition {
			out = append(out, b)
		}
	}
	return out
}

// enforceMemoryPressure seals the largest open builder while the estimated
// memory footprint of the builders exceeds MaxOpenRawBytes (docs/architecture.md
// §9 has no such limit; it is a safety valve against unbounded memory use). The
// footprint includes BuilderOverheadBytes per builder (R1-029).
func (c *Chunker) enforceMemoryPressure(ctx context.Context) {
	for c.OpenFootprintBytes() > c.cfg.MaxOpenRawBytes {
		if ctx.Err() != nil {
			return
		}
		var largest *segmentBuilder
		var largestRaw int64
		for _, b := range c.snapshot() {
			b.mu.Lock()
			rows, raw := b.rows, int64(b.rawBytes())
			b.mu.Unlock()
			if rows == 0 {
				continue
			}
			if raw > largestRaw {
				largest, largestRaw = b, raw
			}
		}
		if largest == nil {
			return
		}
		if !c.detach(largest) {
			continue
		}
		c.seal(ctx, largest)
		if ctx.Err() != nil {
			return
		}
	}
}

// retryPending retries committing the pending builders of one partition (oldest
// first). Every partition worker retries its own builders, so one partition's
// zombie cannot block another partition's retries. It stops after the first
// failure of this partition so a persistent outage does not turn the worker loop
// into a retry storm (the next tick picks up the next builder). A pending builder
// whose partition is no longer owned is discarded instead of retried.
func (c *Chunker) retryPending(ctx context.Context, partition int) {
	for {
		if ctx.Err() != nil {
			return
		}
		c.mu.Lock()
		idx := -1
		for i, b := range c.pending {
			if b.key.partition == partition {
				idx = i
				break
			}
		}
		if idx < 0 {
			c.mu.Unlock()
			return
		}
		b := c.pending[idx]
		c.pending = append(c.pending[:idx], c.pending[idx+1:]...)
		c.mu.Unlock()

		if !c.ownsPartition(partition) {
			c.discard(b, "partition no longer owned")
			continue
		}
		c.sealing.Add(1)
		if err := c.finish(ctx, b); err != nil {
			c.log.Error("pending segment still not committed",
				"kind", b.key.kind.String(), "service", b.key.service,
				"partition", partition, "error", err)
			return
		}
	}
}

// reportGauges publishes the open-bytes and ack-lag gauges.
func (c *Chunker) reportGauges() {
	logBytes, spanBytes := c.openRawLog.Load(), c.openRawSpan.Load()
	c.metrics.OpenBytes(domain.SegmentLog, logBytes)
	c.metrics.OpenBytes(domain.SegmentSpan, spanBytes)

	logEntries, spanEntries := 0, 0
	c.mu.Lock()
	builders := make([]*segmentBuilder, 0, len(c.builders)+len(c.pending))
	for _, b := range c.builders {
		builders = append(builders, b)
	}
	builders = append(builders, c.pending...)
	c.mu.Unlock()
	for _, b := range builders {
		b.mu.Lock()
		n := len(b.entries)
		b.mu.Unlock()
		if b.key.kind == domain.SegmentSpan {
			spanEntries += n
		} else {
			logEntries += n
		}
	}
	c.metrics.AckLag(buffer.KindLog, logEntries)
	c.metrics.AckLag(buffer.KindSpan, spanEntries)
}

// entryRefKey identifies one buffer entry across partitions.
type entryRefKey struct {
	partition int
	id        string
}

// refAdd records that a builder of partition now holds the records of entry id.
func (c *Chunker) refAdd(partition int, id string) {
	c.refMu.Lock()
	c.entryRefs[entryRefKey{partition: partition, id: id}]++
	c.refMu.Unlock()
}

// refRelease drops one reference per id and returns the ids of partition whose
// last builder committed, i.e. the ids that may now be acknowledged (R1-006).
func (c *Chunker) refRelease(partition int, ids []string) []string {
	ackable := make([]string, 0, len(ids))
	c.refMu.Lock()
	for _, id := range ids {
		k := entryRefKey{partition: partition, id: id}
		n, ok := c.entryRefs[k]
		switch {
		case !ok:
			// No reference was ever taken (e.g. a builder restored by a test):
			// acknowledge it as before.
			ackable = append(ackable, id)
		case n <= 1:
			delete(c.entryRefs, k)
			ackable = append(ackable, id)
		default:
			c.entryRefs[k] = n - 1
		}
	}
	c.refMu.Unlock()
	return ackable
}

// refRestore takes a reference for every id of ids again. It is used when the
// acknowledgement itself failed: the retried commit re-computes the same set, so
// the entry cannot be lost by a partially applied ack.
func (c *Chunker) refRestore(partition int, ids []string) {
	if len(ids) == 0 {
		return
	}
	c.refMu.Lock()
	for _, id := range ids {
		c.entryRefs[entryRefKey{partition: partition, id: id}]++
	}
	c.refMu.Unlock()
}

// ackCommitted acknowledges the entries of a committed builder of partition, but
// only those whose last builder committed (R1-006). A failed ack restores the
// references so the retried commit recomputes the same set; the entries then stay
// pending in the buffer, which is safe because Ack is idempotent.
func (c *Chunker) ackCommitted(ctx context.Context, partition int, ac acker, ids []string) error {
	if ac == nil || len(ids) == 0 {
		return nil
	}
	ackable := c.refRelease(partition, ids)
	if len(ackable) == 0 {
		// The entry also fed builders that have not committed yet.
		return nil
	}
	if err := ac(ctx, ackable...); err != nil {
		// Restore every id, not only the ackable ones: the merely decremented
		// ids are still held by another uncommitted builder, and a retry that
		// decremented them again would acknowledge them too early (CR-02).
		c.refRestore(partition, ids)
		return err
	}
	return nil
}

// EntryRefs returns the number of entries the Chunker holds a reference for (read
// but not yet acknowledged), for the statistics and the tests.
func (c *Chunker) EntryRefs() int {
	c.refMu.Lock()
	defer c.refMu.Unlock()
	return len(c.entryRefs)
}

// rawAdd updates the per-kind open-bytes accounting.
func (c *Chunker) rawAdd(kind domain.SegmentKind, delta int64) {
	if delta == 0 {
		return
	}
	if kind == domain.SegmentSpan {
		c.openRawSpan.Add(delta)
		return
	}
	c.openRawLog.Add(delta)
}

// FlushAll seals and commits every open builder right now (shutdown, tests and
// health-check driven flushes). It is safe to call while Run is active.
func (c *Chunker) FlushAll(ctx context.Context) error {
	return c.flushWhere(ctx, nil)
}

// flushPartition seals and commits the builders of one partition (used when the
// partition lease was lost: the entries are still unacknowledged, so another
// owner may replay them; the duplicates are collapsed by record id).
func (c *Chunker) flushPartition(ctx context.Context, partition int) error {
	return c.flushWhere(ctx, func(b *segmentBuilder) bool { return b.key.partition == partition })
}

// flushWhere flushes the open and pending builders accepted by keep (all when
// keep is nil). It is serialized with Run's shutdown hand-off and is a no-op
// once Run completed (nothing can still be open or spooled then).
func (c *Chunker) flushWhere(ctx context.Context, keep func(*segmentBuilder) bool) error {
	c.flushMu.Lock()
	defer c.flushMu.Unlock()
	if c.closed {
		return nil
	}
	return c.flushWhereLocked(ctx, keep)
}

// flushWhereLocked implements flushWhere for callers already holding flushMu.
func (c *Chunker) flushWhereLocked(ctx context.Context, keep func(*segmentBuilder) bool) error {
	if ctx == nil {
		return errors.New("chunker: nil context")
	}
	c.mu.Lock()
	open := make([]*segmentBuilder, 0, len(c.builders))
	for _, b := range c.builders {
		if keep == nil || keep(b) {
			open = append(open, b)
		}
	}
	var pending []*segmentBuilder
	if keep == nil {
		pending = c.pending
		c.pending = nil
	} else {
		rest := c.pending[:0:0]
		for _, b := range c.pending {
			if keep(b) {
				pending = append(pending, b)
			} else {
				rest = append(rest, b)
			}
		}
		c.pending = rest
	}
	c.mu.Unlock()

	sealed := make([]*segmentBuilder, 0, len(open)+len(pending))
	for _, b := range open {
		if c.detach(b) {
			sealed = append(sealed, b)
		}
	}
	// Pending builders were detached (and counted) before their first attempt.
	c.sealing.Add(int64(len(pending)))
	sealed = append(sealed, pending...)

	sem := make(chan struct{}, flushConcurrency)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, b := range sealed {
		wg.Add(1)
		sem <- struct{}{}
		go func(b *segmentBuilder) {
			defer func() { <-sem }()
			defer wg.Done()
			if err := c.finish(ctx, b); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(b)
	}
	wg.Wait()

	// Wait for every seal that was already in flight (also those started by
	// workers or another path) so "FlushAll returned" really means no flush
	// goroutine is still writing a spool file. Even after ctx is cancelled we
	// keep waiting: the commits observe ctx and converge promptly, while
	// returning early would let Run remove the spool directory under them.
	var cancelled error
	for c.sealing.Load() > 0 {
		if err := ctx.Err(); err != nil && cancelled == nil {
			cancelled = err
			continue
		}
		if cancelled != nil {
			time.Sleep(time.Millisecond)
			continue
		}
		select {
		case <-ctx.Done():
			cancelled = ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	if cancelled != nil {
		errs = append(errs, cancelled)
	}
	return errors.Join(errs...)
}

// OpenBuilders returns the number of builders that still hold unacknowledged
// entries (open, being sealed or waiting for a retry).
func (c *Chunker) OpenBuilders() int {
	c.mu.Lock()
	n := len(c.builders) + len(c.pending)
	c.mu.Unlock()
	return n + int(c.sealing.Load())
}

// OpenRawBytes returns the NDJSON bytes currently held by all builders.
func (c *Chunker) OpenRawBytes() int64 {
	return c.openRawLog.Load() + c.openRawSpan.Load()
}

// nowUS returns the clock in UTC microseconds.
func (c *Chunker) nowUS() int64 { return c.cfg.Clock.Now().UnixMicro() }
