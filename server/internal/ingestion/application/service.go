package application

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// Result is the 202 response body of an ingest request
// (docs/protocol.md §4.1). Rejected is never nil, so it marshals as [].
type Result struct {
	// Accepted is the number of records written to the durable buffer.
	Accepted int `json:"accepted"`
	// Dropped is the number of records dropped by sampling rules (not an error).
	Dropped int `json:"dropped"`
	// Rejected lists the invalid records with their index and reason.
	Rejected []domain.Rejection `json:"rejected"`
	// Duplicate is set when the batch id was already seen (docs/protocol.md §5).
	Duplicate bool `json:"duplicate,omitempty"`
}

// duplicateResult is the response of a batch whose every part was already
// stored (docs/protocol.md §5).
func duplicateResult() Result {
	return Result{Rejected: []domain.Rejection{}, Duplicate: true}
}

// BatchOptions carries the transport facts of an already decoded batch; the
// native endpoints fill it while decoding, the OTLP adapter supplies the raw
// request size instead.
type BatchOptions struct {
	// BatchID is the dedupe key of the batch ("" disables dedupe).
	BatchID string
	// Bytes is the decompressed request size used for quota, rate limit and
	// usage accounting.
	Bytes int64
	// ReceivedAt overrides the receive time; the zero value means "now" (from
	// the injected clock).
	ReceivedAt time.Time
}

// Service is the Collector pipeline (docs/architecture.md §3.2).
type Service struct {
	cfg       Config
	deps      Deps
	norm      domain.Normalizer
	sampler   domain.Sampler
	limiter   *rateLimiter
	pressure  *backpressure
	admission *admission
	loc       *time.Location
	// group is the micro-batching coalescer; nil when ingest.group_commit_window
	// is 0 (the default), in which case every entry is appended directly.
	group *groupCommit
	// newToken mints the per-attempt dedupe token (tests inject a deterministic
	// one).
	newToken func() string
}

// NewService validates the configuration and dependencies and returns the
// ingest service. Auth, Deps.Buffer and Deps.IDs are required.
func NewService(cfg Config, deps Deps) (*Service, error) {
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	if err := deps.resolve(norm); err != nil {
		return nil, err
	}
	loc, err := time.LoadLocation(norm.BucketLocation)
	if err != nil {
		return nil, fmt.Errorf("ingestion: bucket location %q: %w", norm.BucketLocation, err)
	}
	s := &Service{
		cfg:       norm,
		deps:      deps,
		norm:      domain.NewNormalizer(norm.Limits),
		sampler:   domain.Sampler{},
		limiter:   newRateLimiter(deps.Clock, norm.MaxRetryAfter),
		admission: newAdmission(norm.MaxInflightBytes, deps.Metrics.SetInflightBytes),
		loc:       loc,
	}
	if norm.BackpressureEnabled {
		s.pressure = newBackpressure(deps.Buffer, norm.MaxPartitionLen,
			norm.BackpressureMemoryRatio, norm.StatsTTL, deps.Clock)
	}
	if norm.GroupCommitWindow > 0 {
		s.group = newGroupCommit(norm.GroupCommitWindow, norm.GroupCommitMaxBytes,
			deps.Buffer, deps.Clock, deps.Metrics, deps.Logger)
	}
	return s, nil
}

// Config returns the effective configuration.
func (s *Service) Config() Config { return s.cfg }

// Metrics returns the configured self-monitoring sink, so transports can record
// request-level metrics (status codes, latency).
func (s *Service) Metrics() Metrics { return s.deps.Metrics }

// Authenticate resolves the API key of a request (pipeline step 1) and maps
// Access errors to protocol errors: unknown/expired key → 401, disabled
// application → 403, backend failure → 503.
func (s *Service) Authenticate(ctx context.Context, apiKey string) (domain.AppIdentity, *domain.ProtocolError) {
	if apiKey == "" {
		return domain.AppIdentity{}, domain.Unauthorized("missing API key")
	}
	app, err := s.deps.Auth.Authenticate(ctx, apiKey)
	switch {
	case err == nil:
		return app, nil
	case errors.Is(err, domain.ErrUnauthorized):
		return domain.AppIdentity{}, domain.Unauthorized("invalid, expired or revoked API key")
	case errors.Is(err, domain.ErrAppDisabled):
		return domain.AppIdentity{}, domain.Forbidden("application is disabled")
	case errors.Is(err, domain.ErrAuthBusy):
		s.deps.Metrics.AddIngestRejected("auth_busy", 1)
		return domain.AppIdentity{}, domain.RateLimited(domain.CodeBackpressure,
			"authentication is shedding load, retry later", time.Second)
	default:
		s.deps.Logger.ErrorContext(ctx, "ingest: authentication backend failed", slog.String("err", err.Error()))
		return domain.AppIdentity{}, domain.BackendUnavailable("authentication backend unavailable")
	}
}

// IngestLogs runs the pipeline for a native log batch
// (docs/protocol.md §2). batchIDHeader is the X-Golog-Batch-Id request header;
// it is preferred over the body's batch_id for dedupe, which lets the collector
// detect a duplicate before parsing (docs/protocol.md §1).
func (s *Service) IngestLogs(ctx context.Context, apiKey string, body []byte, batchIDHeader string) (Result, *domain.ProtocolError) {
	app, perr := s.Authenticate(ctx, apiKey)
	if perr != nil {
		return Result{}, perr
	}
	return s.IngestLogsAuthorized(ctx, app, body, batchIDHeader)
}

// IngestLogsAuthorized is IngestLogs for an already authenticated application.
// Transports that authenticate before reading the body (to answer 401 without
// consuming a large upload) use it.
func (s *Service) IngestLogsAuthorized(ctx context.Context, app domain.AppIdentity, body []byte, batchIDHeader string) (Result, *domain.ProtocolError) {
	recv := s.deps.Clock.Now()
	if int64(len(body)) > s.cfg.Limits.MaxDecompressedBytes {
		return Result{}, domain.TooLarge(domain.CodePayloadTooLarge,
			"decompressed body is %d bytes, limit is %d", len(body), s.cfg.Limits.MaxDecompressedBytes)
	}
	// The header id is validated before the body is parsed: it becomes a Redis
	// key and a log field, so it is bounded and restricted to a safe alphabet
	// (docs/protocol.md §5, R1-011).
	batchID, perr := nativeBatchID(batchIDHeader)
	if perr != nil {
		return Result{}, perr
	}
	batch, perr := domain.ParseLogBatch(body, s.cfg.Limits)
	if perr != nil {
		return Result{}, perr
	}
	if batchID == "" {
		batchID = batch.BatchID
	}
	return s.process(ctx, processInput{
		kind:     buffer.KindLog,
		kindName: kindLog,
		app:      app,
		res:      batch.Resource,
		records:  batch.Records,
		opts:     BatchOptions{BatchID: batchID, Bytes: int64(len(body)), ReceivedAt: recv},
	})
}

// IngestSpans runs the pipeline for a native span batch (docs/protocol.md §3).
func (s *Service) IngestSpans(ctx context.Context, apiKey string, body []byte, batchIDHeader string) (Result, *domain.ProtocolError) {
	app, perr := s.Authenticate(ctx, apiKey)
	if perr != nil {
		return Result{}, perr
	}
	return s.IngestSpansAuthorized(ctx, app, body, batchIDHeader)
}

// IngestSpansAuthorized is IngestSpans for an already authenticated application.
func (s *Service) IngestSpansAuthorized(ctx context.Context, app domain.AppIdentity, body []byte, batchIDHeader string) (Result, *domain.ProtocolError) {
	recv := s.deps.Clock.Now()
	if int64(len(body)) > s.cfg.Limits.MaxDecompressedBytes {
		return Result{}, domain.TooLarge(domain.CodePayloadTooLarge,
			"decompressed body is %d bytes, limit is %d", len(body), s.cfg.Limits.MaxDecompressedBytes)
	}
	batchID, perr := nativeBatchID(batchIDHeader)
	if perr != nil {
		return Result{}, perr
	}
	batch, perr := domain.ParseSpanBatch(body, s.cfg.Limits)
	if perr != nil {
		return Result{}, perr
	}
	if batchID == "" {
		batchID = batch.BatchID
	}
	return s.process(ctx, processInput{
		kind:     buffer.KindSpan,
		kindName: kindSpan,
		app:      app,
		res:      batch.Resource,
		records:  batch.Records,
		opts:     BatchOptions{BatchID: batchID, Bytes: int64(len(body)), ReceivedAt: recv},
	})
}

// nativeBatchID trims and validates the X-Golog-Batch-Id request header.
func nativeBatchID(header string) (string, *domain.ProtocolError) {
	id := strings.TrimSpace(header)
	if perr := domain.ValidateBatchID(id); perr != nil {
		return "", perr
	}
	return id, nil
}

// IngestLogBatch runs the pipeline for an already decoded and authenticated
// batch. It is the entry point of the OTLP ACL, which translates OTLP models
// into the native request model instead of JSON (docs/protocol.md §8).
func (s *Service) IngestLogBatch(ctx context.Context, app domain.AppIdentity, batch *domain.LogBatch, opts BatchOptions) (Result, *domain.ProtocolError) {
	if perr := domain.ValidateBatchID(opts.BatchID); perr != nil {
		return Result{}, perr
	}
	return s.process(ctx, processInput{
		kind: buffer.KindLog, kindName: kindLog, app: app,
		res: batch.Resource, records: batch.Records, opts: opts,
	})
}

// IngestSpanBatch is the span counterpart of IngestLogBatch.
func (s *Service) IngestSpanBatch(ctx context.Context, app domain.AppIdentity, batch *domain.SpanBatch, opts BatchOptions) (Result, *domain.ProtocolError) {
	if perr := domain.ValidateBatchID(opts.BatchID); perr != nil {
		return Result{}, perr
	}
	return s.process(ctx, processInput{
		kind: buffer.KindSpan, kindName: kindSpan, app: app,
		res: batch.Resource, records: batch.Records, opts: opts,
	})
}

const (
	// kindLog and kindSpan are the metric label values of a record kind.
	kindLog  = "log"
	kindSpan = "span"
)

// beginPart claims one buffer-entry part of a batch for this attempt. A nil
// deduper (dedupe disabled) or an empty batch id always reports BatchNew.
func (s *Service) beginPart(ctx context.Context, app domain.AppIdentity, batchID string, part int, token string) (BatchState, *domain.ProtocolError) {
	if s.deps.Deduper == nil || batchID == "" {
		return BatchNew, nil
	}
	state, err := s.deps.Deduper.Begin(ctx, app.AppID, batchID, part, token)
	if err != nil {
		s.deps.Logger.ErrorContext(ctx, "ingest: batch dedupe failed",
			slog.String("app", app.AppName), slog.String("batch_id", truncateBatchID(batchID)),
			slog.String("err", err.Error()))
		return 0, domain.BackendUnavailable("dedupe backend unavailable")
	}
	return state, nil
}

// completePart marks the part as durably stored. A failure is only logged: the
// records are already in the buffer, so the worst outcome is a retry that is
// answered with 503 "in flight" until the marker expires.
func (s *Service) completePart(ctx context.Context, app domain.AppIdentity, batchID string, part int, token string) {
	if s.deps.Deduper == nil || batchID == "" {
		return
	}
	// The marker must be completed even when the client already disconnected,
	// otherwise the retry of the (stored) batch is refused as in-flight.
	ctx, cancel := rollbackContext(ctx)
	defer cancel()
	if err := s.deps.Deduper.Complete(ctx, app.AppID, batchID, part, token); err != nil {
		s.deps.Logger.WarnContext(ctx, "ingest: marking the batch part done failed",
			slog.String("app", app.AppName), slog.String("batch_id", truncateBatchID(batchID)),
			slog.String("err", err.Error()))
	}
}

// forgetPart releases the dedupe marker of a part that was not appended, so the
// SDK's retry is accepted instead of being answered as a duplicate. The rollback
// is token-checked, so it can never delete the marker of a newer attempt
// (R1-007).
func (s *Service) forgetPart(ctx context.Context, app domain.AppIdentity, batchID string, part int, token string) {
	if s.deps.Deduper == nil || batchID == "" {
		return
	}
	ctx, cancel := rollbackContext(ctx)
	defer cancel()
	if err := s.deps.Deduper.Forget(ctx, app.AppID, batchID, part, token); err != nil {
		s.deps.Logger.ErrorContext(ctx, "ingest: releasing the batch dedupe key failed",
			slog.String("app", app.AppName), slog.String("batch_id", truncateBatchID(batchID)),
			slog.String("err", err.Error()))
	}
}

// rollbackTimeout bounds the bookkeeping calls that must still run after the
// request context was cancelled (client disconnect or timeout): releasing a
// dedupe marker, marking a part done and refunding rate/quota bytes. Using the
// cancelled request context would leave the marker pending for the whole TTL
// (the retry is then answered 503) and the quota charged for stored records.
const rollbackTimeout = 2 * time.Second

// rollbackContext detaches ctx from cancellation and bounds the bookkeeping.
func rollbackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
}

// truncateBatchID bounds a batch id in log lines (it is validated to at most
// MaxBatchIDLen bytes, this is the second line of defence).
func truncateBatchID(id string) string {
	if len(id) <= domain.MaxBatchIDLen {
		return id
	}
	return id[:domain.MaxBatchIDLen] + "..."
}

// processInput is one validated batch entering the pipeline after dedupe.
type processInput struct {
	kind     buffer.Kind
	kindName string
	app      domain.AppIdentity
	res      domain.Resource
	records  []json.RawMessage
	opts     BatchOptions
}

// indexedLog keeps the position of a record in the request, which seeds the
// deterministic sampling decision.
type indexedLog struct {
	rec   logdomain.LogRecord
	index int
}

// process runs normalize → sample → rate limit → quota → backpressure → IDs →
// append → live tail → usage/observer for one batch.
func (s *Service) process(ctx context.Context, in processInput) (Result, *domain.ProtocolError) {
	recv := in.opts.ReceivedAt
	if recv.IsZero() {
		recv = s.deps.Clock.Now()
	}
	recvUS := recv.UnixMicro()
	if n := len(in.records); n > s.cfg.Limits.MaxRecordsPerBatch {
		// The native decoders check this too, but OTLP batches are built
		// directly and must obey the same protocol limit.
		return Result{}, domain.TooLarge(domain.CodeBatchTooLarge,
			"batch has %d records, limit is %d", n, s.cfg.Limits.MaxRecordsPerBatch)
	}
	res := Result{Rejected: []domain.Rejection{}}

	reject := func(i int, reason string) {
		res.Rejected = append(res.Rejected, domain.Rejection{Index: i, Reason: reason})
		s.deps.Metrics.AddIngestRejected(reason, 1)
	}

	// Pre-size the kept slices to the batch size and fill them by index: the
	// hot path avoids repeated growth copies of the large record structs.
	keptLogs := make([]indexedLog, len(in.records))
	keptSpans := make([]tracingdomain.Span, len(in.records))
	logCount, spanCount := 0, 0
	for i, raw := range in.records {
		if in.kind == buffer.KindLog {
			rec, reason := s.norm.NormalizeLog(raw, in.res, recvUS)
			if reason != "" {
				reject(i, reason)
				continue
			}
			keptLogs[logCount] = indexedLog{rec: rec, index: i}
			logCount++
			continue
		}
		sp, reason := s.norm.NormalizeSpan(raw, in.res, recvUS)
		if reason != "" {
			reject(i, reason)
			continue
		}
		keptSpans[spanCount] = sp
		spanCount++
	}
	keptLogs = keptLogs[:logCount]
	keptSpans = keptSpans[:spanCount]

	// SamplingPolicy (logs only; spans are sampled by the SDK, docs/decisions.md D-09).
	dropped := 0
	if in.kind == buffer.KindLog && s.deps.Rules != nil && len(keptLogs) > 0 {
		rules, err := s.deps.Rules.Rules(ctx, in.app.AppID)
		if err != nil {
			s.deps.Logger.WarnContext(ctx, "ingest: sampling rules unavailable, keeping everything",
				slog.String("app", in.app.AppName), slog.String("err", err.Error()))
			rules = nil
		}
		keptCount := 0
		for i := range keptLogs {
			il := keptLogs[i]
			seed := samplingSeed(in.opts.BatchID, recvUS, il.index)
			if s.sampler.Decide(rules, in.res.Service, il.rec.Level, seed) == domain.SamplingDrop {
				dropped++
				s.deps.Metrics.AddIngestDropped("sampling_rule", 1)
				continue
			}
			keptLogs[keptCount] = il
			keptCount++
		}
		keptLogs = keptLogs[:keptCount]
	}

	// Rate limit on decompressed bytes (per node, in-process).
	rateCharged := false
	if s.cfg.RateLimitEnabled && in.app.RateLimitBps != nil {
		if ok, wait := s.limiter.allow(in.app.AppID, *in.app.RateLimitBps, in.opts.Bytes); !ok {
			return Result{}, domain.RateLimited(domain.CodeRateLimited,
				"rate limit of %d bytes/s exceeded", wait, *in.app.RateLimitBps)
		}
		rateCharged = in.opts.Bytes > 0
	}

	// Daily quota, exact across nodes (docs/decisions.md D-11). It is charged
	// before the append (so an over-quota batch is rejected without touching the
	// buffer) and refunded below when the append fails or only covers part of
	// the batch (R1-018).
	quotaCharged := false
	if s.cfg.QuotaEnabled && s.deps.Quota != nil && in.app.QuotaDailyBytes != nil {
		limit := *in.app.QuotaDailyBytes
		if limit > 0 {
			day := dayString(recv, s.loc)
			_, allowed, err := s.deps.Quota.Add(ctx, in.app.AppID, day, in.opts.Bytes, in.app.QuotaDailyBytes)
			if err != nil {
				// The buffer write needs Redis too, so a real outage fails there
				// with 503; a quota script error alone must not block ingestion.
				s.deps.Logger.ErrorContext(ctx, "ingest: quota counter failed",
					slog.String("app", in.app.AppName), slog.String("err", err.Error()))
			} else if !allowed {
				// The rate limit was charged before the quota check; give the
				// tokens back because this request stores nothing (R1-018).
				if rateCharged && in.app.RateLimitBps != nil {
					s.limiter.refund(in.app.AppID, in.opts.Bytes)
				}
				wait := untilNextDay(recv, s.loc)
				if wait > s.cfg.MaxRetryAfter {
					wait = s.cfg.MaxRetryAfter
				}
				return Result{}, domain.RateLimited(domain.CodeQuotaExceeded,
					"daily quota of %d bytes exceeded", wait, limit)
			} else {
				quotaCharged = in.opts.Bytes > 0
			}
		}
	}
	// refund gives back the rate/quota bytes of the records this request did not
	// store (failed append, or a retry of an already stored part).
	totalRecords := len(keptLogs) + len(keptSpans)
	refund := func(unstored int) {
		if unstored <= 0 || totalRecords <= 0 || in.opts.Bytes <= 0 {
			return
		}
		bytes := in.opts.Bytes * int64(unstored) / int64(totalRecords)
		if bytes <= 0 {
			return
		}
		if rateCharged && in.app.RateLimitBps != nil {
			s.limiter.refund(in.app.AppID, bytes)
		}
		if quotaCharged {
			// The quota must be given back even if the request context is already
			// cancelled (the client timed out or disconnected).
			rctx, cancel := rollbackContext(ctx)
			_, err := s.deps.Quota.Refund(rctx, in.app.AppID, dayString(recv, s.loc), bytes)
			cancel()
			if err != nil {
				s.deps.Logger.WarnContext(ctx, "ingest: quota refund failed",
					slog.String("app", in.app.AppName), slog.String("err", err.Error()))
			}
		}
	}

	// Backpressure from the durable buffer.
	if s.pressure != nil && s.pressure.overloaded(ctx) {
		refund(totalRecords)
		return Result{}, domain.RateLimited(domain.CodeBackpressure,
			"ingest buffer saturated, retry later", time.Second)
	}

	// Catalog observation happens before the append: an application that
	// reached ingest.max_services_per_app and introduces a new service name is
	// rejected with 422 instead of growing the catalog without bound (R1-004).
	if perr := s.observeService(ctx, in, recvUS); perr != nil {
		refund(totalRecords)
		return Result{}, perr
	}

	// Record ids are assigned before the append and travel with the data
	// (docs/decisions.md D-05). A collector that lost its snowflake node id
	// refuses the batch with 503 instead of minting colliding ids (R1-005).
	for i := range keptLogs {
		// A batch with a batch_id gets an id derived deterministically from
		// (batch_id, record index), so a retry after a Redis failover/expiry
		// generates the exact same primary keys (docs/storage.md §3.4). The
		// revocable generator is still consulted as the node-lease barrier: a
		// collector that lost its lease must refuse the batch (R1-005).
		if in.opts.BatchID != "" {
			if _, perr := s.nextID(recv); perr != nil {
				refund(totalRecords)
				return Result{}, perr
			}
			keptLogs[i].rec.ID = deterministicRecordID(in.opts.BatchID, keptLogs[i].index)
			continue
		}
		id, perr := s.nextID(recv)
		if perr != nil {
			refund(totalRecords)
			return Result{}, perr
		}
		keptLogs[i].rec.ID = id
	}

	outcome, perr := s.appendEntries(ctx, in, recvUS, keptLogs, keptSpans)
	if perr != nil {
		refund(totalRecords - outcome.appended)
		// Records appended before the failure/cancellation are already durable:
		// account for them so usage and ingest metrics match what was stored.
		if outcome.appended > 0 {
			s.recordUsage(in, recv, outcome.appended, 0, totalRecords, outcome)
			s.deps.Metrics.AddIngestBytes(in.app.AppName, storedBytes(in.opts.Bytes, outcome.appended, totalRecords))
			s.deps.Metrics.AddIngestRecords(in.kindName, int64(outcome.appended))
		}
		return Result{}, perr
	}
	appended, alreadyStored := outcome.appended, outcome.alreadyStored
	if alreadyStored == totalRecords && totalRecords > 0 {
		// Every part was stored by an earlier attempt: this is a duplicate
		// (docs/protocol.md §5). The bytes were counted before, so refund this
		// request's charge entirely.
		refund(totalRecords)
		return duplicateResult(), nil
	}
	// A retry of a partially appended batch stores only the missing parts.
	refund(totalRecords - appended)

	// Live Tail for watched services (best effort, failures are swallowed).
	// Only the records this attempt appended are published: re-publishing the
	// parts an earlier attempt already stored would show them twice in the tail.
	if in.kind == buffer.KindLog && s.cfg.TailEnabled && s.deps.Tail != nil && len(outcome.tailLogs) > 0 {
		if s.deps.Tail.IsWatched(ctx, in.res.Service) {
			s.publishTail(ctx, in.res.Service, outcome.tailLogs)
		}
	}

	s.recordUsage(in, recv, appended, dropped, totalRecords, outcome)
	stored := storedBytes(in.opts.Bytes, appended, totalRecords)
	s.deps.Metrics.AddIngestBytes(in.app.AppName, stored)
	s.deps.Metrics.AddIngestRecords(in.kindName, int64(appended))

	res.Accepted = appended
	res.Dropped = dropped
	return res, nil
}

// deterministicRecordID derives the stable record id of one record from its
// batch id and index in the request. The value is a positive 63-bit integer so
// it stays compatible with the BIGINT/Snowflake storage format; adding the
// index keeps the ids strictly increasing within the batch. Two different
// batches collide only if their 62-bit hashes fall within the batch length of
// each other (negligible), and a retry of the same batch reproduces the exact
// same ids.
func deterministicRecordID(batchID string, index int) kernel.RecordID {
	sum := sha256.Sum256([]byte(batchID))
	h := binary.BigEndian.Uint64(sum[:8]) & ((1 << 62) - 1)
	if h == 0 {
		h = 1
	}
	if index < 0 {
		index = 0
	}
	return kernel.RecordID(int64(h) + int64(index))
}

// storedBytes returns the share of the request bytes attributable to accepted
// records. A fully stored batch keeps the full protocol size (the historical
// accounting); a partial retry/append only counts the records this attempt
// stored so repeated retries do not inflate the byte counters.
func storedBytes(total int64, accepted, totalRecords int) int64 {
	if total <= 0 || accepted <= 0 {
		if totalRecords == 0 && total > 0 {
			return total
		}
		return 0
	}
	if totalRecords <= 0 || accepted >= totalRecords {
		return total
	}
	return total * int64(accepted) / int64(totalRecords)
}

// Live Tail publishing bounds. Live Tail is best effort and sits in the request
// path, so one batch may neither publish an unbounded number of records nor wait
// for a slow Redis longer than the timeout.
const (
	maxTailRecordsPerBatch = 2000
	tailPublishTimeout     = 2 * time.Second
)

// publishTail sends the records this attempt appended to the Live Tail
// subscribers of service: one pipelined round trip per chunk when the tail
// supports it. Failures are logged at debug level and never fail ingestion.
func (s *Service) publishTail(ctx context.Context, service string, logs []indexedLog) {
	if len(logs) > maxTailRecordsPerBatch {
		// Live Tail is a sampling window, not a delivery guarantee: publish the
		// newest records of an oversized batch.
		logs = logs[len(logs)-maxTailRecordsPerBatch:]
	}
	payloads := make([][]byte, 0, len(logs))
	for i := range logs {
		payload, err := marshalTail(&logs[i].rec)
		if err != nil {
			continue
		}
		payloads = append(payloads, payload)
	}
	if len(payloads) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, tailPublishTimeout)
	defer cancel()
	if bt, ok := s.deps.Tail.(BatchTail); ok {
		if err := bt.PublishMany(ctx, service, payloads); err != nil {
			s.deps.Logger.DebugContext(ctx, "ingest: live tail publish failed",
				slog.String("service", service), slog.String("err", err.Error()))
		}
		return
	}
	// Every payload is attempted even after a failure: one lost record must not
	// hide the records that follow it in the same batch. Only the first error is
	// logged (a Redis outage would otherwise log once per record) and the loop
	// stops early only when the request context is done, because publishing the
	// rest could not succeed anyway.
	var firstErr error
	for _, payload := range payloads {
		if err := s.deps.Tail.Publish(ctx, service, payload); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if ctx.Err() != nil {
				break
			}
		}
	}
	if firstErr != nil {
		s.deps.Logger.DebugContext(ctx, "ingest: live tail publish failed",
			slog.String("service", service), slog.String("err", firstErr.Error()))
	}
}

// nextID allocates one record id. It uses the revocable variant when the
// injected generator supports it, so a collector that lost its snowflake node-id
// lease answers 503 instead of minting ids the next owner of the node will also
// mint (R1-005).
func (s *Service) nextID(recv time.Time) (kernel.RecordID, *domain.ProtocolError) {
	if gen, ok := s.deps.IDs.(kernel.RevocableIDGenerator); ok {
		id, err := gen.NextID(recv)
		if err != nil {
			if errors.Is(err, kernel.ErrNodeLeaseLost) {
				s.deps.Metrics.AddIngestRejected("node_lease_lost", 1)
				return 0, domain.BackendUnavailable("snowflake node id lease lost: this collector no longer accepts writes")
			}
			return 0, domain.BackendUnavailable("could not allocate a record id")
		}
		return id, nil
	}
	return s.deps.IDs.Next(recv), nil
}

// appendOutcome is what one appendEntries call did.
type appendOutcome struct {
	// appended is the number of records written to the buffer by this attempt.
	appended int
	// alreadyStored is the number of records whose part an earlier attempt had
	// already stored.
	alreadyStored int
	// tailLogs are the log records this attempt appended, in request order. Live
	// Tail publishes exactly these: the parts an earlier attempt stored were
	// already published then. Usage Warn/Error counters use the same set, so a
	// partially appended or replayed batch does not double count them.
	tailLogs []indexedLog
	// appendedSpans are the span records this attempt appended, in request
	// order, for the same usage accounting.
	appendedSpans []tracingdomain.Span
}

// appendEntries serializes the records to NDJSON and appends them to the
// durable buffer, splitting the batch into entries of at most EntryTargetBytes
// (docs/architecture.md §3.1: one entry per batch, ≤ ~4MiB). Record order is
// preserved across entries.
//
// Every entry (part) is deduplicated on (app, batch_id, part) when a batch id is
// present: a part that is already stored is skipped, a part owned by another
// in-flight attempt yields 503 (retry) instead of a false "duplicate", and a
// part whose append failed rolls its marker back with a token-checked delete
// (R1-007, R1-008). A retry of a partially appended batch therefore stores
// exactly the missing parts and never duplicates records.
func (s *Service) appendEntries(ctx context.Context, in processInput, recvUS int64, logs []indexedLog, spans []tracingdomain.Span) (appendOutcome, *domain.ProtocolError) {
	var out appendOutcome
	// Reserve the maximum result sizes once so the outcome accumulation never
	// has to grow-copy slices of the large record structs.
	out.tailLogs = make([]indexedLog, 0, len(logs))
	out.appendedSpans = make([]tracingdomain.Span, 0, len(spans))
	target := s.cfg.EntryTargetBytes
	partitions := s.deps.Buffer.Partitions()
	if partitions <= 0 {
		partitions = s.cfg.Partitions
	}
	partition := buffer.PartitionFor(in.res.Service, in.res.Instance, partitions, s.cfg.spread(in.res.Service))
	token := s.newAttemptToken()

	// Hot subset (docs/perf-design.md §5 R2): logs at or above the service's
	// hot_min_level and every span - exactly what the HotIndexer indexes. The
	// level comes from the same resolver the indexer uses, so both agree; the
	// indexer still applies its own filter, which keeps a mixed stream correct.
	hotSplit := s.cfg.HotSplit
	var hotMin kernel.Level
	if hotSplit && s.deps.HotLevel != nil {
		hotMin = s.deps.HotLevel.HotMinLevel(ctx, in.res.Service)
	}

	// The payloads grow on demand: a typical request is a few hundred KiB, so
	// pre-allocating (and, after every flush, re-allocating) the full target
	// size cost ~6 MiB of zeroed memory per request. append's geometric growth
	// is bounded by target because add flushes before exceeding it.
	var payload, hotPayload []byte
	count := 0        // records in payload
	hotCount := 0     // of those, how many are in hotPayload
	logsInPart := 0   // of those, how many are log records
	logsFlushed := 0  // log records already consumed by earlier parts
	spansFlushed := 0 // span records already consumed by earlier parts
	part := 0
	reset := func() {
		// The flushed slices were handed to the buffer; start fresh ones lazily.
		payload, hotPayload = nil, nil
		count, hotCount, logsInPart = 0, 0, 0
	}
	flush := func() *domain.ProtocolError {
		if count == 0 {
			return nil
		}
		thisPart, thisCount, thisLogs := part, count, logsInPart
		thisSpans := thisCount - thisLogs
		thisHot, thisHotPayload := hotCount, hotPayload
		state, perr := s.beginPart(ctx, in.app, in.opts.BatchID, thisPart, token)
		if perr != nil {
			return perr
		}
		switch state {
		case BatchDone:
			// Stored by an earlier attempt: skip the append and count the records
			// as already stored.
			out.alreadyStored += thisCount
			logsFlushed += thisLogs
			spansFlushed += thisSpans
			part++
			reset()
			return nil
		case BatchPending:
			s.deps.Metrics.AddIngestRejected("batch_in_flight", 1)
			return domain.BackendUnavailable("batch is already being processed, retry later")
		}
		e := buffer.Entry{
			Kind:       in.kind,
			Service:    in.res.Service,
			RecvUS:     recvUS,
			Count:      thisCount,
			Payload:    payload,
			HotPayload: thisHotPayload,
			HotCount:   thisHot,
		}
		_, pending, err := s.appendEntry(ctx, partition, e, func(r groupCommitResult) {
			if r.err != nil {
				s.forgetPart(context.Background(), in.app, in.opts.BatchID, thisPart, token)
				return
			}
			s.completePart(context.Background(), in.app, in.opts.BatchID, thisPart, token)
		})
		if err != nil {
			if !pending {
				s.forgetPart(ctx, in.app, in.opts.BatchID, thisPart, token)
			}
			s.deps.Logger.ErrorContext(ctx, "ingest: buffer append failed",
				slog.String("app", in.app.AppName), slog.String("service", in.res.Service),
				slog.Int("partition", partition), slog.String("err", err.Error()))
			if errors.Is(err, buffer.ErrEntryTooLarge) {
				// A record (or the batch) is larger than one buffer entry. Splitting
				// the request cannot help with a single oversized record, and a 503
				// would make the SDK retry the same poison batch forever (C2).
				s.deps.Metrics.AddIngestRejected("batch_too_large", 1)
				return domain.TooLarge(domain.CodeBatchTooLarge,
					"records do not fit into a %d byte buffer entry; send smaller records", buffer.MaxEntryBytes)
			}
			return domain.BackendUnavailable("could not write to the ingest buffer")
		}
		s.completePart(ctx, in.app, in.opts.BatchID, thisPart, token)
		out.appended += thisCount
		if thisLogs > 0 {
			oldLen := len(out.tailLogs)
			out.tailLogs = out.tailLogs[:oldLen+thisLogs]
			for k := 0; k < thisLogs; k++ {
				out.tailLogs[oldLen+k] = logs[logsFlushed+k]
			}
		}
		if thisSpans > 0 {
			oldLen := len(out.appendedSpans)
			out.appendedSpans = out.appendedSpans[:oldLen+thisSpans]
			for k := 0; k < thisSpans; k++ {
				out.appendedSpans[oldLen+k] = spans[spansFlushed+k]
			}
		}
		logsFlushed += thisLogs
		spansFlushed += thisSpans
		part++
		reset()
		return nil
	}

	add := func(line []byte, isLog, hot bool) *domain.ProtocolError {
		if len(payload) > 0 && len(payload)+len(line)+1 > target {
			if perr := flush(); perr != nil {
				return perr
			}
		}
		if payload == nil {
			// Size the first allocation from the record count (bounded by the
			// entry target) so a typical batch is built without regrowth.
			hint := (len(logs) + len(spans)) * 384
			if hint > target {
				hint = target
			}
			payload = make([]byte, 0, max(hint, len(line)+1))
		}
		payload = append(payload, line...)
		payload = append(payload, '\n')
		count++
		if isLog {
			logsInPart++
		}
		if hot {
			hotPayload = append(hotPayload, line...)
			hotPayload = append(hotPayload, '\n')
			hotCount++
		}
		if len(payload) >= target {
			return flush()
		}
		return nil
	}

	var scratch []byte // reused encoding buffer; add copies the line into payload
	for i := range logs {
		line, err := logs[i].rec.AppendJSON(scratch[:0])
		scratch = line[:0]
		if err != nil {
			// Unreachable with normalized records; skip rather than fail the batch.
			s.deps.Logger.ErrorContext(ctx, "ingest: encoding log record failed", slog.String("err", err.Error()))
			continue
		}
		if perr := add(line, true, hotSplit && logs[i].rec.Level >= hotMin); perr != nil {
			return out, perr
		}
	}
	for i := range spans {
		line, err := spans[i].AppendJSON(scratch[:0])
		scratch = line[:0]
		if err != nil {
			s.deps.Logger.ErrorContext(ctx, "ingest: encoding span failed", slog.String("err", err.Error()))
			continue
		}
		if perr := add(line, false, hotSplit); perr != nil {
			return out, perr
		}
	}
	if perr := flush(); perr != nil {
		return out, perr
	}
	return out, nil
}

// appendEntry writes one entry to the buffer. With group commit enabled
// (ingest.group_commit_window > 0) it is merged with concurrent entries of the
// same partition/kind/service; either way the call returns only after the entry
// is durably in the buffer, so the 202 invariant is unchanged.
func (s *Service) appendEntry(ctx context.Context, partition int, e buffer.Entry, onAbandoned func(groupCommitResult)) (string, bool, error) {
	if s.group == nil {
		id, err := s.deps.Buffer.Append(ctx, partition, e)
		if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			// The buffer write was cancelled mid-flight: it may have reached Redis,
			// so the caller must not roll back the dedupe marker.
			return "", true, err
		}
		return id, false, err
	}
	return s.group.appendWithStatus(ctx, partition, e, onAbandoned)
}

// samplingSeed derives the deterministic sampling seed of one record: the batch
// id (so a retried batch samples identically) and the record index, falling back
// to the receive time for batches without a batch id (OTLP).
func samplingSeed(batchID string, recvUS int64, index int) string {
	if batchID != "" {
		return fmt.Sprintf("%s#%d", batchID, index)
	}
	return fmt.Sprintf("%d#%d", recvUS, index)
}

// recordUsage emits the usage counters of the records this attempt appended
// (docs/decisions.md D-11). Warn/Error counts come from the appended subset, so
// a partial failure or a retry of an already stored part does not overcount.
func (s *Service) recordUsage(in processInput, recv time.Time, accepted, dropped, totalRecords int, outcome appendOutcome) {
	if s.deps.Usage == nil {
		return
	}
	total := len(in.records)
	var droppedBytes int64
	if total > 0 && dropped > 0 {
		// Bytes cannot be attributed per record; use the proportional share of
		// the batch size as an approximation for the usage table.
		droppedBytes = in.opts.Bytes * int64(dropped) / int64(total)
	}
	delta := domain.UsageDelta{
		AppID:          in.app.AppID,
		Service:        in.res.Service,
		HourUS:         hourStartUS(recv, s.loc),
		Records:        int64(accepted),
		Bytes:          storedBytes(in.opts.Bytes, accepted, totalRecords),
		DroppedRecords: int64(dropped),
		DroppedBytes:   droppedBytes,
	}
	for i := range outcome.tailLogs {
		switch outcome.tailLogs[i].rec.Level {
		case kernel.LevelWarn:
			delta.WarnCount++
		case kernel.LevelError, kernel.LevelFatal:
			delta.ErrorCount++
		}
	}
	for i := range outcome.appendedSpans {
		if outcome.appendedSpans[i].Status == tracingdomain.StatusError {
			delta.ErrorCount++
		}
	}
	s.deps.Usage.Record(delta)
}

// observeService tells Catalog that the service/instance was seen. A failure is
// logged and ignored (the sighting is best effort), except for the service-name
// budget of ingest.max_services_per_app which rejects the batch with 422
// (R1-004).
func (s *Service) observeService(ctx context.Context, in processInput, recvUS int64) *domain.ProtocolError {
	if s.deps.Observer == nil {
		return nil
	}
	err := s.deps.Observer.Observe(ctx, in.app.AppID, in.res, recvUS)
	if err == nil {
		return nil
	}
	if errors.Is(err, domain.ErrServiceLimitReached) {
		s.deps.Metrics.AddIngestRejected("service_limit", 1)
		return domain.Unprocessable(domain.CodeServiceLimitExceeded,
			"application %q has reached the limit of %d service names; register the service or reuse an existing name",
			in.app.AppName, s.cfg.MaxServicesPerApp)
	}
	s.deps.Logger.WarnContext(ctx, "ingest: service observation failed",
		slog.String("app", in.app.AppName), slog.String("service", in.res.Service),
		slog.String("err", err.Error()))
	return nil
}
