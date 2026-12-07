package indexer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Indexer consumes the "indexer" group of every buffer partition and writes the
// hot records to the MySQL/GoldenDB day tables. It is safe for Run to be the
// only active call; the accessors are read-only.
type Indexer struct {
	cfg     Config
	log     *slog.Logger
	metrics Metrics
	levels  *levelCache

	running atomic.Bool

	// dlqRetryBudgetOverride shortens the per-iteration dead-letter retry
	// deadline. Tests set it to observe a stuck sink without waiting seconds;
	// 0 means dlqRetryBudget.
	dlqRetryBudgetOverride time.Duration
}

// New validates cfg and returns an Indexer. It performs no I/O.
func New(cfg Config) (*Indexer, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Indexer{
		cfg:     cfg,
		log:     cfg.Logger,
		metrics: cfg.Metrics,
		levels:  newLevelCache(cfg.HotLevel, cfg.LevelCacheTTL, cfg.Clock),
	}, nil
}

// LeaseName returns the lease name of a partition: "indexer:<partition>"
// (docs/architecture.md §3.1: one consumer per group and partition).
func LeaseName(partition int) string { return fmt.Sprintf("%s:%d", GroupName, partition) }

// Run consumes every partition until ctx is done: one worker goroutine per
// partition, each wrapped in lease.RunWithLease(LeaseName(p)) when Leases is
// configured. On shutdown every worker first inserts its unfinished batch (best
// effort, with a fresh context), then returns; Run then returns ctx.Err().
func (ix *Indexer) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("indexer: nil context")
	}
	if !ix.running.CompareAndSwap(false, true) {
		return errors.New("indexer: Run is already running")
	}
	defer ix.running.Store(false)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	partitions := ix.cfg.Buffer.Partitions()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			err := ix.runPartitionWithLease(runCtx, partition)
			if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			ix.log.Error("indexer partition worker stopped", "partition", partition, "error", err)
			cancel() // a failed worker must not leave the others consuming forever
		}(p)
	}
	wg.Wait()
	cancel()

	if firstErr != nil {
		return firstErr
	}
	return ctx.Err() // context.Canceled for a graceful shutdown
}

// runPartitionWithLease runs the partition worker, guarded by the Redis lease
// when leasing is configured. Taking over a partition (the previous owner died)
// makes the worker's consumer recover the group's unacknowledged entries.
func (ix *Indexer) runPartitionWithLease(ctx context.Context, partition int) error {
	run := func(runCtx context.Context) error { return ix.runPartition(runCtx, partition) }
	if ix.cfg.Leases == nil {
		return run(ctx)
	}
	// A lost lease only concerns this partition: runPartition has already
	// flushed its batch, so go back to acquiring the lease instead of failing
	// the whole process.
	for {
		err := ix.cfg.Leases.RunWithLease(ctx, LeaseName(partition), ix.cfg.NodeID, ix.cfg.LeaseTTL, run)
		if !errors.Is(err, lease.ErrLost) || ctx.Err() != nil {
			return err
		}
		ix.log.Warn("indexer partition lease lost; re-acquiring", "partition", partition, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// runPartition consumes one partition until ctx is done, then finishes the
// in-flight batch before returning (nothing that was read may be dropped
// silently; an entry is acknowledged only after its insert succeeded).
func (ix *Indexer) runPartition(ctx context.Context, partition int) error {
	cons, err := ix.cfg.Buffer.NewConsumer(GroupName, partition, ix.cfg.NodeID)
	if err != nil {
		return fmt.Errorf("indexer: partition %d: new consumer: %w", partition, err)
	}
	w := &worker{ix: ix, partition: partition, cons: cons}
	runErr := w.run(ctx)

	// Best-effort shutdown insert: the run context is already cancelled, so use
	// a fresh one (docs/architecture.md §3: a graceful shutdown loses nothing).
	fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	if len(w.pending) > 0 {
		if err := w.flush(fctx); err != nil {
			ix.log.Error("indexer shutdown insert incomplete; entries stay in the buffer",
				"partition", partition, "entries", len(w.pending), "error", err)
			ix.reportMissing(err)
		}
	}
	// The run loop may have left failed dead-letter writes queued (and the
	// shutdown flush above can queue one for a partially malformed entry).
	// Best effort with its own bound: when the sink recovered during shutdown,
	// quarantine those entries and acknowledge them instead of leaving them
	// pending (and the buffer's trim floor pinned) for the next owner.
	if len(w.dlqRetry) > 0 {
		w.retryDeadLettersOnShutdown(fctx)
	}
	fcancel()

	if cerr := cons.Close(); cerr != nil && runErr == nil {
		runErr = fmt.Errorf("indexer: partition %d: close consumer: %w", partition, cerr)
	}
	return runErr
}

// nowUS returns the clock in UTC microseconds.
func (ix *Indexer) nowUS() int64 { return ix.cfg.Clock.Now().UnixMicro() }

// reportMissing calls the OnMissingTable callback and logs when err is caused by
// a missing hot day table (docs/storage.md §4.2/§4.4: the DBA must create it;
// the indexer keeps the data safe in the buffer and retries).
func (ix *Indexer) reportMissing(err error) {
	var logMissing *domain.TableMissingError
	if errors.As(err, &logMissing) {
		ix.cfg.OnMissingTable(logMissing.Table)
		ix.log.Warn("indexer: hot log day table is missing; backing off and retrying",
			"table", logMissing.Table)
		return
	}
	var spanMissing *tracingdomain.TableMissingError
	if errors.As(err, &spanMissing) {
		ix.cfg.OnMissingTable(spanMissing.Table)
		ix.log.Warn("indexer: hot span day table is missing; backing off and retrying",
			"table", spanMissing.Table)
	}
}

// pendingEntry is one buffer entry whose rows are part of the current batch.
type pendingEntry struct {
	id   string
	rows int
}

// worker is the per-partition consumer state: one batch is accumulated and
// inserted at a time (no unbounded buffering, which is the buffer's job).
type worker struct {
	ix        *Indexer
	partition int
	cons      buffer.Consumer

	pending []pendingEntry
	logs    []domain.LogRecord
	spans   []tracingdomain.Span
	rows    int
	// dueUS is the clock time at which the batch must be flushed (because of
	// BatchWait); 0 when the batch is empty.
	dueUS int64
	// backoff is the current retry delay after a failed insert (0 = none).
	backoff time.Duration
	// noAck holds the entries of the batch that produced rows but must not be
	// acknowledged (their poison payload could not be quarantined, so they stay
	// pending for a later replay, R1-016).
	noAck map[string]dlqJob
	// dlqRetry holds the entries whose dead-letter write failed. They stay
	// unacknowledged until a later loop iteration quarantined them, so a failing
	// sink neither loses a payload nor leaves it pending (and the buffer's trim
	// floor pinned) until the next restart.
	dlqRetry []dlqJob
	// dlqRetryBytes is the payload bytes held by dlqRetry. The queue is bounded
	// by entry count and by bytes (maxDLQRetryBytes), so a burst of maximum-size
	// entries cannot hold gigabytes per partition outside the memory accounting.
	dlqRetryBytes int64
	// missing tracks every day table this worker could not insert into (K-01).
	// It deliberately survives reset(): each (kind, table) has its own deadline
	// and its own skip/probe state, so a missing table never delays the rows of
	// the other tables and a skipped table does not need another full skip-after
	// wait for the next batch.
	missing map[missingTable]*missingState
}

// missingTable identifies a day table a worker cannot insert into.
type missingTable struct {
	kind  buffer.Kind
	table string
}

// missingState is the skip state of one missing day table.
type missingState struct {
	// since is when the table was first found missing.
	since time.Time
	// skipping is set once the table stayed missing for MissingTableSkipAfter:
	// its rows are dropped (and reported as a gap) instead of retried.
	skipping bool
	// nextProbe is when the next insert may be attempted while skipping. The
	// table appears out of band (DBA DDL), so probing it periodically is the
	// only way back to normal indexing without an operator action.
	nextProbe time.Time
	// err is the last missing-table error (used to report a gap).
	err error
}

// run reads entries until ctx is done.
func (w *worker) run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The dead-letter retry runs BEFORE the flush branch: while the insert
		// keeps failing (missing day table, DB down) the flush branch `continue`s
		// on every iteration, so a retry placed after it would never run and the
		// quarantined entries would stay pending until the next restart. It is
		// cheap when the queue is empty (one length check).
		w.retryDeadLetters(ctx)

		if w.shouldFlush() {
			done, err := w.flushPending(ctx)
			if err != nil {
				return err
			}
			if !done {
				continue
			}
		}

		block := w.ix.cfg.ReadBlock
		if w.rows > 0 {
			if due := w.dueIn(); due < block {
				block = due
				if block < minReadBlock {
					block = minReadBlock
				}
			}
		}
		entries, err := w.cons.Read(ctx, w.ix.cfg.ReadBatch, block)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if errors.Is(err, buffer.ErrClosed) {
				return fmt.Errorf("indexer: partition %d: %w", w.partition, err)
			}
			// A buffer hiccup must not kill the service; unacknowledged entries
			// stay pending and are re-read once the consumer recovers.
			w.ix.log.Error("indexer buffer read failed", "partition", w.partition, "error", err)
			if serr := sleepCtx(ctx, readRetryDelay); serr != nil {
				return serr
			}
			continue
		}
		// Entries already read are decoded even when ctx was just cancelled: they
		// are "in flight" and will be inserted by the shutdown flush instead of
		// being left for the next owner of the partition.
		for _, e := range entries {
			w.handleEntry(ctx, e)
		}
	}
}

// flushPending inserts the accumulated batch. On failure it reports the error
// and sleeps the retry backoff (the batch, and therefore the entries, are kept
// for the next attempt). done is false when the caller must retry, and the
// returned error is non-nil when ctx ended while waiting.
func (w *worker) flushPending(ctx context.Context) (done bool, err error) {
	flushErr := w.flush(ctx)
	if flushErr == nil {
		return true, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	w.ix.log.Error("indexer insert failed; keeping the batch and retrying",
		"partition", w.partition, "entries", len(w.pending), "rows", w.rows, "error", flushErr)
	w.ix.reportMissing(flushErr)
	if werr := w.waitBackoff(ctx); werr != nil {
		return false, werr
	}
	return false, nil
}

// skipTable reports whether the rows of key must be dropped instead of retried:
// the table stayed missing for MissingTableSkipAfter and the next periodic probe
// is not due yet.
func (w *worker) skipTable(key missingTable, now time.Time) bool {
	st := w.missing[key]
	if st == nil || !st.skipping {
		return false
	}
	return now.Before(st.nextProbe)
}

// noteMissing records a missing-table failure of key and reports whether its
// rows must be skipped now. A table gets its own MissingTableSkipAfter deadline;
// once it is skipping, every probe attempt schedules the next one MaxBackoff
// later, so an out-of-band CREATE TABLE is noticed without another full wait.
func (w *worker) noteMissing(key missingTable, err error, now time.Time) (skip bool) {
	st := w.missing[key]
	if st == nil {
		if w.missing == nil {
			w.missing = make(map[missingTable]*missingState, 2)
		}
		st = &missingState{since: now}
		w.missing[key] = st
	}
	st.err = err
	if w.ix.cfg.MissingTableSkipAfter < 0 {
		return false // skipping disabled: retry forever
	}
	if !st.skipping {
		if now.Sub(st.since) < w.ix.cfg.MissingTableSkipAfter {
			return false
		}
		st.skipping = true
		w.ix.log.Error("hot day table still missing; skipping its rows (backfill them with golog-server backfill-hot)",
			"kind", key.kind, "table", key.table, "blocked_for", now.Sub(st.since).String(), "error", err)
	}
	st.nextProbe = now.Add(w.ix.cfg.MaxBackoff)
	return true
}

// reportSkipped reports rows dropped in skip mode.
func (w *worker) reportSkipped(kind buffer.Kind, rows int, fromUS, toUS int64, missing error) {
	gap := SkippedGap{Kind: kind, Partition: w.partition, Rows: rows, FromUS: fromUS, ToUS: toUS, MissingErr: missing}
	w.ix.log.Error("indexer skipped rows of a missing hot day table",
		"kind", kind, "partition", w.partition, "rows", rows, "from_us", fromUS, "to_us", toUS, "error", missing)
	if w.ix.cfg.OnSkipped != nil {
		w.ix.cfg.OnSkipped(gap)
	}
}

// flush inserts the batch and acknowledges its entries. Rows are written before
// the acknowledgment, so a crash between the two only causes a replay of
// INSERT IGNORE rows.
func (w *worker) flush(ctx context.Context) error {
	if len(w.pending) == 0 {
		w.reset()
		return nil
	}
	if len(w.logs) > 0 {
		if err := w.insertLogs(ctx); err != nil {
			return err
		}
	}
	if len(w.spans) > 0 {
		if err := w.insertSpans(ctx); err != nil {
			return err
		}
	}
	ids := make([]string, 0, len(w.pending))
	for _, e := range w.pending {
		if job, keep := w.noAck[e.id]; keep {
			// The rows are durable now; only the dead-letter write is missing.
			w.deferDeadLetter(job)
			continue
		}
		ids = append(ids, e.id)
	}
	ackCtx, cancelAck := context.WithTimeout(context.WithoutCancel(ctx), ackTimeout)
	defer cancelAck()
	if len(ids) == 0 {
		// Every entry of the batch must stay pending (their poison payload could
		// not be quarantined, see keepPending); there is nothing to acknowledge.
		w.reset()
		w.backoff = 0
		return nil
	}
	if err := w.cons.Ack(ackCtx, ids...); err != nil {
		// The rows are durable; the entries stay pending and are recovered by
		// the next owner of the partition, which re-inserts them idempotently.
		w.ix.log.Warn("indexer could not acknowledge inserted entries; they will be recovered",
			"partition", w.partition, "entries", len(ids), "error", err)
	}
	w.reset()
	w.backoff = 0
	return nil
}

// insertLogs writes w.logs and drops the rows that became durable. When a hot day
// table is missing, the rows of the tables that do exist are written first and
// only the rows of the missing table are kept for the next attempt (R1-027): a
// batch that spans two days (e.g. around midnight while the "tomorrow" table was
// not created yet) no longer fails as a whole, so the other rows of the partition
// stay durable instead of being retried forever.
func (w *worker) insertLogs(ctx context.Context) error {
	logs := w.logs
	err := w.ix.cfg.Logs.InsertBatch(ctx, logs)
	if err == nil {
		w.ix.metrics.RowsInserted(buffer.KindLog, len(logs))
		w.logs = nil
		return nil
	}
	var missing *domain.TableMissingError
	if !errors.As(err, &missing) {
		w.ix.metrics.InsertFailed(buffer.KindLog)
		return fmt.Errorf("indexer: partition %d: insert %d log record(s): %w",
			w.partition, len(logs), err)
	}
	groups := groupByTable(logs, logRecvUS, w.ix.cfg.LogTable)
	kept := make([]domain.LogRecord, 0, len(logs)/4+1)
	var firstMissing error
	for i, g := range groups {
		key := missingTable{kind: buffer.KindLog, table: g.table}
		now := w.ix.cfg.Clock.Now()
		if w.skipTable(key, now) {
			// The table is still in its skip window: drop (and report) only its
			// own rows, immediately, instead of waiting for another deadline.
			from, to := recvSpan(g.rows, logRecvUS)
			w.reportSkipped(buffer.KindLog, len(g.rows), from, to, w.missing[key].err)
			continue
		}
		gerr := w.ix.cfg.Logs.InsertBatch(ctx, g.rows)
		if gerr == nil {
			w.ix.metrics.RowsInserted(buffer.KindLog, len(g.rows))
			delete(w.missing, key) // the table exists (or was created meanwhile)
			continue
		}
		var gm *domain.TableMissingError
		if errors.As(gerr, &gm) {
			if w.noteMissing(key, gm, w.ix.cfg.Clock.Now()) {
				from, to := recvSpan(g.rows, logRecvUS)
				w.reportSkipped(buffer.KindLog, len(g.rows), from, to, gm)
				continue
			}
			kept = append(kept, g.rows...)
			if firstMissing == nil {
				firstMissing = gm
			}
			continue
		}
		// Unknown failure: keep this and every following group for the retry.
		w.ix.metrics.InsertFailed(buffer.KindLog)
		for _, rest := range groups[i:] {
			kept = append(kept, rest.rows...)
		}
		w.logs = kept
		return fmt.Errorf("indexer: partition %d: insert %d log record(s): %w",
			w.partition, len(logs), gerr)
	}
	if firstMissing == nil {
		// Every table group was written or its rows were reported as a gap.
		w.logs = nil
		return nil
	}
	w.ix.metrics.InsertFailed(buffer.KindLog)
	w.logs = kept
	return fmt.Errorf("indexer: partition %d: insert %d log record(s), %d kept for a missing day table: %w",
		w.partition, len(logs), len(kept), firstMissing)
}

// insertSpans is insertLogs for the span day tables.
func (w *worker) insertSpans(ctx context.Context) error {
	spans := w.spans
	err := w.ix.cfg.Spans.InsertBatch(ctx, spans)
	if err == nil {
		w.ix.metrics.RowsInserted(buffer.KindSpan, len(spans))
		w.spans = nil
		return nil
	}
	var missing *tracingdomain.TableMissingError
	if !errors.As(err, &missing) {
		w.ix.metrics.InsertFailed(buffer.KindSpan)
		return fmt.Errorf("indexer: partition %d: insert %d span(s): %w",
			w.partition, len(spans), err)
	}
	groups := groupByTable(spans, spanRecvUS, w.ix.cfg.SpanTable)
	kept := make([]tracingdomain.Span, 0, len(spans)/4+1)
	var firstMissing error
	for i, g := range groups {
		key := missingTable{kind: buffer.KindSpan, table: g.table}
		now := w.ix.cfg.Clock.Now()
		if w.skipTable(key, now) {
			from, to := recvSpan(g.rows, spanRecvUS)
			w.reportSkipped(buffer.KindSpan, len(g.rows), from, to, w.missing[key].err)
			continue
		}
		gerr := w.ix.cfg.Spans.InsertBatch(ctx, g.rows)
		if gerr == nil {
			w.ix.metrics.RowsInserted(buffer.KindSpan, len(g.rows))
			delete(w.missing, key)
			continue
		}
		var gm *tracingdomain.TableMissingError
		if errors.As(gerr, &gm) {
			if w.noteMissing(key, gm, w.ix.cfg.Clock.Now()) {
				from, to := recvSpan(g.rows, spanRecvUS)
				w.reportSkipped(buffer.KindSpan, len(g.rows), from, to, gm)
				continue
			}
			kept = append(kept, g.rows...)
			if firstMissing == nil {
				firstMissing = gm
			}
			continue
		}
		w.ix.metrics.InsertFailed(buffer.KindSpan)
		for _, rest := range groups[i:] {
			kept = append(kept, rest.rows...)
		}
		w.spans = kept
		return fmt.Errorf("indexer: partition %d: insert %d span(s): %w",
			w.partition, len(spans), gerr)
	}
	if firstMissing == nil {
		w.spans = nil
		return nil
	}
	w.ix.metrics.InsertFailed(buffer.KindSpan)
	w.spans = kept
	return fmt.Errorf("indexer: partition %d: insert %d span(s), %d kept for a missing day table: %w",
		w.partition, len(spans), len(kept), firstMissing)
}

// groupByTable groups rows by their target hot day table (the repository's
// write route, bucket_tz aware), in table (= day) order, so a batch spanning
// several day tables can be inserted table by table (R1-027). Grouping by the
// UTC receive hour is wrong for bucket_tz offsets that are not whole hours
// (e.g. +05:30): one such hour mixes the rows of two day tables.
func groupByTable[T any](rows []T, recvUS func(*T) int64, tableOf func(recvUS int64) string) []tableGroup[T] {
	if len(rows) == 0 {
		return nil
	}
	groups := make(map[string][]T, 4)
	tables := make([]string, 0, 4)
	for i := range rows {
		table := tableOf(recvUS(&rows[i]))
		if _, ok := groups[table]; !ok {
			tables = append(tables, table)
		}
		groups[table] = append(groups[table], rows[i])
	}
	sort.Strings(tables)
	out := make([]tableGroup[T], 0, len(tables))
	for _, table := range tables {
		out = append(out, tableGroup[T]{table: table, rows: groups[table]})
	}
	return out
}

// tableGroup is the rows of one batch that belong to one hot day table.
type tableGroup[T any] struct {
	table string
	rows  []T
}

// recvSpan returns the smallest and largest receive time of rows.
func recvSpan[T any](rows []T, recvUS func(*T) int64) (from, to int64) {
	for i := range rows {
		us := recvUS(&rows[i])
		if i == 0 || us < from {
			from = us
		}
		if i == 0 || us > to {
			to = us
		}
	}
	return from, to
}

// logRecvUS is the receive time that routes a log record (mirrors hotlog).
func logRecvUS(rec *domain.LogRecord) int64 {
	if rec.RecvUS > 0 {
		return rec.RecvUS
	}
	if rec.ID > 0 {
		return rec.ID.Time().UnixMicro()
	}
	return rec.TsUS
}

// spanRecvUS is the receive time that routes a span (mirrors hotspan).
func spanRecvUS(s *tracingdomain.Span) int64 {
	if s.RecvUS > 0 {
		return s.RecvUS
	}
	return s.StartUS
}

// shouldFlush reports whether the batch must be inserted now.
func (w *worker) shouldFlush() bool {
	if len(w.pending) == 0 {
		return false
	}
	if w.rows >= w.ix.cfg.BatchRows {
		return true
	}
	return w.ix.nowUS() >= w.dueUS
}

// dueIn returns how long the batch may still wait.
func (w *worker) dueIn() time.Duration {
	if w.dueUS == 0 {
		return 0
	}
	d := time.Duration(w.dueUS-w.ix.nowUS()) * time.Microsecond
	if d < 0 {
		return 0
	}
	return d
}

// waitBackoff sleeps the next retry delay (exponential, capped) and advances it.
func (w *worker) waitBackoff(ctx context.Context) error {
	if w.backoff == 0 {
		w.backoff = w.ix.cfg.InitialBackoff
	} else {
		w.backoff *= 2
		if w.backoff > w.ix.cfg.MaxBackoff {
			w.backoff = w.ix.cfg.MaxBackoff
		}
	}
	return sleepCtx(ctx, w.backoff)
}

// add registers an entry with rows rows and appends them to the batch.
func (w *worker) add(id string, rows int, appendRows func()) {
	if w.rows == 0 {
		w.dueUS = w.ix.nowUS() + w.ix.cfg.BatchWait.Microseconds()
	}
	appendRows()
	w.rows += rows
	w.pending = append(w.pending, pendingEntry{id: id, rows: rows})
}

// reset clears the batch.
func (w *worker) reset() {
	w.pending = nil
	w.logs = nil
	w.spans = nil
	w.rows = 0
	w.dueUS = 0
	w.noAck = nil
	// w.missing is intentionally kept: the skip deadline of every missing day
	// table must survive a successful flush of the other tables (K-01).
}

// handleEntry decodes one buffer entry and adds the hot rows to the batch.
func (w *worker) handleEntry(ctx context.Context, e buffer.Entry) {
	switch e.Kind {
	case buffer.KindLog:
		w.handleLogs(ctx, e)
	case buffer.KindSpan:
		w.handleSpans(ctx, e)
	default:
		w.ix.log.Warn("indexer: entry of unknown kind", "entry_id", e.ID, "kind", uint8(e.Kind))
		w.ix.metrics.PoisonEntry(e.Kind)
		w.poison(ctx, e, DeadLetterUnknownKind)
	}
}

// handleLogs keeps the records at or above the hot level of their service.
func (w *worker) handleLogs(ctx context.Context, e buffer.Entry) {
	recs, malformed := decodeLogs(e.Payload)
	w.ix.metrics.EntriesRead(buffer.KindLog, 1, len(recs), malformed)
	if len(recs) == 0 {
		if malformed > 0 || len(e.Payload) > 0 {
			w.ix.log.Warn("indexer: log entry carried no decodable records",
				"entry_id", e.ID, "malformed_lines", malformed, "payload_bytes", len(e.Payload))
		}
		if malformed > 0 || len(e.Payload) > 0 {
			// Nothing can be indexed: quarantine the raw payload instead of
			// acknowledging it away (R1-016).
			w.ix.metrics.PoisonEntry(buffer.KindLog)
			w.poison(ctx, e, DeadLetterMalformed)
			return
		}
		w.ackNow(ctx, e.ID) // an empty payload carries nothing to lose
		return
	}
	quarantined := true
	if malformed > 0 {
		// Some lines are undecodable: index the good records and keep the raw
		// payload in the dead-letter store so the bad lines are recoverable. The
		// entry itself is not a poison entry (it produced rows); the per-line
		// counter of EntriesRead already tracks the malformed lines.
		quarantined = w.quarantine(ctx, e, DeadLetterMalformed)
	}
	kept := make([]domain.LogRecord, 0, len(recs))
	for i := range recs {
		svc := recs[i].Service
		if svc == "" {
			svc = e.Service
		}
		if recs[i].Level < w.ix.levels.minLevel(ctx, svc) {
			continue
		}
		if recs[i].Service == "" {
			recs[i].Service = e.Service
		}
		kept = append(kept, recs[i])
	}
	if len(kept) == 0 {
		// Everything is below the hot level: nothing to make durable, so the entry
		// is not added to w.pending and keepPending would never be turned into an
		// ack (flush only walks w.pending). The failed quarantine is queued for
		// the loop's dead-letter retry instead, which acknowledges the entry once
		// the sink recovered.
		if quarantined {
			w.ackNow(ctx, e.ID)
		} else {
			w.deferDeadLetter(dlqJob{entry: e, reason: DeadLetterMalformed})
		}
		return
	}
	w.add(e.ID, len(kept), func() { w.logs = append(w.logs, kept...) })
	if !quarantined {
		w.keepPending(e, DeadLetterMalformed)
	}
}

// handleSpans indexes every span: the collector only buffers sampled/error spans
// (docs/storage.md §1).
func (w *worker) handleSpans(ctx context.Context, e buffer.Entry) {
	spans, malformed := decodeSpans(e.Payload)
	w.ix.metrics.EntriesRead(buffer.KindSpan, 1, len(spans), malformed)
	if len(spans) == 0 {
		if malformed > 0 || len(e.Payload) > 0 {
			w.ix.log.Warn("indexer: span entry carried no decodable records",
				"entry_id", e.ID, "malformed_lines", malformed, "payload_bytes", len(e.Payload))
		}
		if malformed > 0 || len(e.Payload) > 0 {
			w.ix.metrics.PoisonEntry(buffer.KindSpan)
			w.poison(ctx, e, DeadLetterMalformed)
			return
		}
		w.ackNow(ctx, e.ID)
		return
	}
	quarantined := true
	if malformed > 0 {
		quarantined = w.quarantine(ctx, e, DeadLetterMalformed)
	}
	for i := range spans {
		if spans[i].Service == "" {
			spans[i].Service = e.Service
		}
	}
	w.add(e.ID, len(spans), func() { w.spans = append(w.spans, spans...) })
	if !quarantined {
		w.keepPending(e, DeadLetterMalformed)
	}
}

// ackNow acknowledges an entry that produced no hot rows. A failure is logged,
// not fatal: the entry stays pending and is re-delivered to the next consumer.
func (w *worker) ackNow(ctx context.Context, id string) {
	if err := w.cons.Ack(ctx, id); err != nil {
		w.ix.log.Warn("indexer could not acknowledge entry without hot rows", "entry_id", id, "error", err)
	}
}

// poison handles an entry that produced no row at all: its raw payload is
// quarantined in the dead-letter store and the entry is acknowledged only when
// that write succeeded (R1-016). Without a sink (or when the write fails) the
// entry stays unacknowledged, so it is recovered by the next owner of the
// partition instead of being dropped.
func (w *worker) poison(ctx context.Context, e buffer.Entry, reason string) {
	if w.quarantine(ctx, e, reason) {
		w.ackNow(ctx, e.ID)
		return
	}
	w.deferDeadLetter(dlqJob{entry: e, reason: reason})
}

// dlqJob is an entry waiting for a successful dead-letter write.
type dlqJob struct {
	entry  buffer.Entry
	reason string
}

// maxDLQRetries bounds the entry count of the retry queue and maxDLQRetryBytes
// its payload bytes (each entry is at most buffer.MaxEntryBytes, so the count
// cap alone would allow tens of MiB per partition). Entries beyond either bound
// stay pending in the buffer for the next owner of the partition.
const (
	maxDLQRetries    = 32
	maxDLQRetryBytes = 8 << 20
)

// Dead-letter retry work bounds. A retry pass runs synchronously in the read
// loop, so it must never wait on the sink for long: a slow sink would delay
// every read/flush and a hung (ctx-unaware) sink would block the partition.
const (
	// dlqRetryBatch is the maximum number of queued dead-letter writes one
	// retry pass processes; the rest are retried on the next iteration.
	dlqRetryBatch = 4
	// dlqRetryBudget bounds the whole retry pass (shared by its jobs). A sink
	// that cannot finish within it is cut off, and the failing job stays at the
	// head of the queue for the next iteration.
	dlqRetryBudget = 5 * time.Second
	// dlqShutdownBudget bounds the best-effort retry of the shutdown path, so it
	// cannot extend shutdown unboundedly even when the sink hangs.
	dlqShutdownBudget = 5 * time.Second
)

// deferDeadLetter queues a failed dead-letter write for retry.
func (w *worker) deferDeadLetter(job dlqJob) {
	size := int64(len(job.entry.Payload))
	if len(w.dlqRetry) >= maxDLQRetries || w.dlqRetryBytes+size > maxDLQRetryBytes {
		w.ix.log.Warn("indexer: dead-letter retry queue is full; the entry stays pending for the next owner",
			"partition", w.partition, "entry_id", job.entry.ID,
			"entries", len(w.dlqRetry), "max_entries", maxDLQRetries,
			"retry_bytes", w.dlqRetryBytes, "max_bytes", int64(maxDLQRetryBytes),
			"payload_bytes", size)
		return
	}
	w.dlqRetry = append(w.dlqRetry, job)
	w.dlqRetryBytes += size
}

// retryDeadLetters retries at most dlqRetryBatch queued dead-letter writes and
// acknowledges every entry that was quarantined. The pass shares one deadline
// (dlqRetryBudget), so a slow or hung sink cannot stall the read loop for longer
// than that; it stops at the first failure (the sink is probably down) and the
// remaining entries, including the failing one at the head, are retried on the
// next iteration.
func (w *worker) retryDeadLetters(ctx context.Context) {
	budget := dlqRetryBudget
	if w.ix.dlqRetryBudgetOverride > 0 {
		budget = w.ix.dlqRetryBudgetOverride
	}
	w.retryDeadLettersWithin(ctx, dlqRetryBatch, budget)
}

// retryDeadLettersOnShutdown is the best-effort shutdown variant: it tries to
// drain the whole queue within its own deadline, so an entry whose dead-letter
// write failed during the run is still quarantined and acknowledged once the sink
// recovered, while a hung sink cannot extend shutdown unboundedly.
func (w *worker) retryDeadLettersOnShutdown(ctx context.Context) {
	w.retryDeadLettersWithin(ctx, len(w.dlqRetry), dlqShutdownBudget)
}

// retryDeadLettersWithin processes at most maxJobs queued jobs under one
// deadline. On failure or timeout it returns with the failing job still at the
// head of the queue and its bytes still accounted, so the next pass retries it.
func (w *worker) retryDeadLettersWithin(ctx context.Context, maxJobs int, budget time.Duration) {
	if len(w.dlqRetry) == 0 || maxJobs <= 0 {
		return
	}
	rctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	for done := 0; done < maxJobs && len(w.dlqRetry) > 0; done++ {
		if rctx.Err() != nil {
			return
		}
		job := w.dlqRetry[0]
		if !w.quarantine(rctx, job.entry, job.reason) {
			return
		}
		w.ackNow(rctx, job.entry.ID)
		w.dlqRetryBytes -= int64(len(job.entry.Payload))
		w.dlqRetry[0] = dlqJob{}
		w.dlqRetry = w.dlqRetry[1:]
	}
	if len(w.dlqRetry) == 0 {
		w.dlqRetry = nil
		w.dlqRetryBytes = 0
	}
}

// quarantine writes the raw entry to the dead-letter store. It reports whether
// the payload is safe (true when there is no sink: nothing better can be done, so
// the partition must not be blocked forever).
func (w *worker) quarantine(ctx context.Context, e buffer.Entry, reason string) bool {
	sink := w.ix.cfg.DeadLetter
	if sink == nil {
		w.ix.log.Warn("indexer: no dead-letter sink configured; the payload is dropped",
			"entry_id", e.ID, "kind", uint8(e.Kind), "reason", reason, "payload_bytes", len(e.Payload))
		return true
	}
	if err := sink.WriteDeadLetter(ctx, e, reason); err != nil {
		w.ix.log.Error("indexer: could not dead-letter the entry; leaving it pending",
			"entry_id", e.ID, "reason", reason, "error", err)
		return false
	}
	w.ix.log.Warn("indexer: entry dead-lettered",
		"entry_id", e.ID, "kind", uint8(e.Kind), "reason", reason, "payload_bytes", len(e.Payload))
	return true
}

// keepPending marks the current entry as "must not be acknowledged" although its
// records are part of the batch: the poison payload could not be quarantined, so
// the entry has to be replayed later (insertions are idempotent). It may ONLY be
// used for an entry that was also added to w.pending: an entry that produced no
// rows is never visited by flush, so its ack would never happen — queue the
// failed quarantine with deferDeadLetter instead.
func (w *worker) keepPending(e buffer.Entry, reason string) {
	if w.noAck == nil {
		w.noAck = make(map[string]dlqJob, 1)
	}
	w.noAck[e.ID] = dlqJob{entry: e, reason: reason}
}

// levelCache caches the resolved hot level per service (docs/storage.md §1: the
// hot_min_level is a per-service configuration; one buffer entry is one service
// batch, so a 30s cache avoids a lookup per record).
type levelCache struct {
	mu       sync.Mutex
	provider HotLevelProvider
	ttl      time.Duration
	now      func() time.Time
	entries  map[string]levelCacheEntry
}

type levelCacheEntry struct {
	level   kernel.Level
	expires time.Time
}

func newLevelCache(provider HotLevelProvider, ttl time.Duration, clock kernel.Clock) *levelCache {
	return &levelCache{
		provider: provider,
		ttl:      ttl,
		now:      clock.Now,
		entries:  make(map[string]levelCacheEntry),
	}
}

// minLevel returns the cached or resolved hot level of service.
func (c *levelCache) minLevel(ctx context.Context, service string) kernel.Level {
	now := c.now()
	c.mu.Lock()
	if e, ok := c.entries[service]; ok && now.Before(e.expires) {
		c.mu.Unlock()
		return e.level
	}
	c.mu.Unlock()

	level := c.provider.HotMinLevel(ctx, service)

	c.mu.Lock()
	if len(c.entries) >= maxLevelCacheEntries {
		c.entries = make(map[string]levelCacheEntry, maxLevelCacheEntries)
	}
	c.entries[service] = levelCacheEntry{level: level, expires: now.Add(c.ttl)}
	c.mu.Unlock()
	return level
}

// sleepCtx sleeps d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
