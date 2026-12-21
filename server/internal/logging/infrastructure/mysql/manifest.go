// Package mysql implements the Logging bounded context's relational
// repositories on the metadata store (MySQL 8.0 in development/CI, GoldenDB in
// production; docs/storage.md §2, §3).
//
// This file holds the chunk manifest repository (chunk_manifest, docs/storage.md
// §3.1-§3.2, docs/ddl/mysql/001_meta.sql). The table must live on a single
// table/shard so that "insert the merged segment + mark the sources COMPACTED"
// is one transaction (docs/domain-model.md §7).
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// manifestTable is the segment manifest table (docs/ddl/mysql/001_meta.sql).
	manifestTable = "chunk_manifest"
	// markExpiredBatch bounds the number of segment ids per UPDATE statement
	// (well below MaxPlaceholders and max_allowed_packet).
	markExpiredBatch = 500
	// compactionSourceBatch bounds the number of source ids per UPDATE
	// statement inside CommitCompaction.
	compactionSourceBatch = 500
	// bucketUpperGuardUS is how far a receive hour may lie after the query
	// window's end: an event time may be up to ts_past_skew = 24h before its
	// receive hour (docs/storage.md §3.2).
	bucketUpperGuardUS = int64(24*3600) * 1_000_000
	// bucketLowerGuardUS is how far a receive hour may lie before the query
	// window's start: an event time may be up to ts_future_skew = 5min after its
	// receive hour, plus the receiving hour itself (docs/storage.md §3.2).
	bucketLowerGuardUS = int64(65*60) * 1_000_000
	// maxFindLimit is the hard ceiling of ManifestQuery.Limit: a larger caller
	// limit is clamped, so one query can never materialise an unbounded result
	// set (R1-019).
	maxFindLimit = 100000
)

// manifestColumns is the chunk_manifest column order used by every statement in
// this file (docs/ddl/mysql/001_meta.sql).
var manifestColumns = []string{
	"segment_id", "kind", "service", "bucket_start_us", "min_ts_us", "max_ts_us",
	"min_recv_us", "max_recv_us", "row_count", "raw_bytes", "stored_bytes", "footer_len", "level", "s3_key",
	"format_version", "state", "superseded_by", "source_partition",
	"source_entry_from", "source_entry_to", "created_us", "updated_us",
}

// ManifestRepository is the sqldb-backed domain.ChunkManifestRepository.
type ManifestRepository struct {
	db    *sqldb.DB
	clock kernel.Clock
	// quotedTable is the dialect-quoted table name.
	quotedTable string
	// selectAll is the SELECT list of every read query.
	selectAll string
}

var _ domain.ChunkManifestRepository = (*ManifestRepository)(nil)
var _ domain.CompactableGroupLister = (*ManifestRepository)(nil)
var _ domain.SegmentStateLookup = (*ManifestRepository)(nil)
var _ domain.CommittedSinceLister = (*ManifestRepository)(nil)

// NewManifestRepository returns a repository over db. A nil clock means
// kernel.SystemClock (it fills updated_us).
func NewManifestRepository(db *sqldb.DB, clock kernel.Clock) *ManifestRepository {
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	r := &ManifestRepository{db: db, clock: clock, quotedTable: sqldb.MySQL{}.QuoteIdent(manifestTable)}
	if db != nil && db.Dialect != nil {
		r.quotedTable = db.Dialect.QuoteIdent(manifestTable)
	}
	quoted := make([]string, len(manifestColumns))
	for i, c := range manifestColumns {
		quoted[i] = quoteCol(db, c)
	}
	r.selectAll = strings.Join(quoted, ", ")
	return r
}

// quoteCol quotes an identifier with the pool's dialect when available.
func quoteCol(db *sqldb.DB, col string) string {
	if db != nil && db.Dialect != nil {
		return db.Dialect.QuoteIdent(col)
	}
	return sqldb.MySQL{}.QuoteIdent(col)
}

func (r *ManifestRepository) nowUS() int64 { return r.clock.Now().UnixMicro() }

func (r *ManifestRepository) check() error {
	if r == nil || r.db == nil {
		return errors.New("mysql: manifest repository is not initialised (use NewManifestRepository)")
	}
	return nil
}

// Insert implements domain.ChunkManifestRepository. The row is stored as
// COMMITTED; a duplicate segment_id is not an error and does not overwrite the
// existing row (docs/glseg.md §7: committing the same segment twice is
// idempotent).
func (r *ManifestRepository) Insert(ctx context.Context, m domain.ChunkManifest) error {
	if err := r.check(); err != nil {
		return err
	}
	m.State = domain.ChunkCommitted
	m.SupersededBy = ""
	m.UpdatedUS = r.nowUS()
	query, args := r.insertSQL(m)
	if _, err := r.db.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("mysql: insert manifest %q: %w", m.SegmentID, err)
	}
	return nil
}

// insertSQL renders one idempotent INSERT statement for m: "INSERT IGNORE" on
// MySQL/GoldenDB, "ON CONFLICT DO NOTHING" on PostgreSQL, so committing the same
// segment twice never overwrites the stored row.
func (r *ManifestRepository) insertSQL(m domain.ChunkManifest) (string, []any) {
	return r.db.Dialect.InsertIgnoreSQL(manifestTable, manifestColumns, 1), manifestArgs(m)
}

// manifestArgs flattens m into the manifestColumns order, mapping the optional
// values onto SQL NULL.
func manifestArgs(m domain.ChunkManifest) []any {
	var superseded, entryFrom, entryTo any
	var partition any
	if m.SupersededBy != "" {
		superseded = m.SupersededBy
	}
	if m.SourcePartition != nil {
		partition = int64(*m.SourcePartition)
	}
	if m.SourceEntryFrom != "" {
		entryFrom = m.SourceEntryFrom
	}
	if m.SourceEntryTo != "" {
		entryTo = m.SourceEntryTo
	}
	return []any{
		m.SegmentID, int64(m.Kind), m.Service, m.BucketStartUS, m.MinTsUS, m.MaxTsUS,
		m.MinRecvUS, m.MaxRecvUS, m.RowCount, m.RawBytes, m.StoredBytes, m.FooterLen, m.Level, m.S3Key,
		m.FormatVersion, int64(m.State), superseded, partition,
		entryFrom, entryTo, m.CreatedUS, m.UpdatedUS,
	}
}

// scanner is implemented by *sql.Row and *sql.Rows.
type scanner interface{ Scan(dest ...any) error }

// scanManifest reads one manifest row.
func scanManifest(s scanner) (domain.ChunkManifest, error) {
	var (
		m          domain.ChunkManifest
		kind       int64
		state      int64
		superseded sql.NullString
		partition  sql.NullInt64
		entryFrom  sql.NullString
		entryTo    sql.NullString
	)
	err := s.Scan(
		&m.SegmentID, &kind, &m.Service, &m.BucketStartUS, &m.MinTsUS, &m.MaxTsUS,
		&m.MinRecvUS, &m.MaxRecvUS, &m.RowCount, &m.RawBytes, &m.StoredBytes, &m.FooterLen, &m.Level, &m.S3Key,
		&m.FormatVersion, &state, &superseded, &partition,
		&entryFrom, &entryTo, &m.CreatedUS, &m.UpdatedUS,
	)
	if err != nil {
		return domain.ChunkManifest{}, err
	}
	m.Kind = domain.SegmentKind(kind)
	m.State = domain.ChunkState(state)
	m.SupersededBy = superseded.String
	if partition.Valid {
		p := int(partition.Int64)
		m.SourcePartition = &p
	}
	m.SourceEntryFrom = entryFrom.String
	m.SourceEntryTo = entryTo.String
	return m, nil
}

// Get implements domain.ChunkManifestRepository.
func (r *ManifestRepository) Get(ctx context.Context, segmentID string) (*domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable + " WHERE segment_id = ?"
	m, err := scanManifest(r.db.QueryRowContext(ctx, query, segmentID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("mysql: get manifest %q: %w", segmentID, err)
	}
	return &m, nil
}

// ExistingSegmentIDs implements domain.SegmentExistenceChecker with a single
// primary-key IN (...) lookup per call (callers batch ≤ 500 ids).
func (r *ManifestRepository) ExistingSegmentIDs(ctx context.Context, segmentIDs []string) (map[string]struct{}, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	out := make(map[string]struct{}, len(segmentIDs))
	if len(segmentIDs) == 0 {
		return out, nil
	}
	var b strings.Builder
	b.WriteString("SELECT segment_id FROM " + r.quotedTable + " WHERE segment_id IN (")
	args := make([]any, len(segmentIDs))
	for i, id := range segmentIDs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args[i] = id
	}
	b.WriteByte(')')
	rows, err := r.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: existing segment ids: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("mysql: existing segment ids: %w", err)
		}
		out[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql: existing segment ids: %w", err)
	}
	return out, nil
}

// SegmentStates implements domain.SegmentStateLookup with one primary-key
// IN (...) lookup per call (callers batch ≤ 500 ids). Rows that do not exist
// are absent from the result.
func (r *ManifestRepository) SegmentStates(ctx context.Context, segmentIDs []string) (map[string]domain.ChunkState, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	out := make(map[string]domain.ChunkState, len(segmentIDs))
	if len(segmentIDs) == 0 {
		return out, nil
	}
	var b strings.Builder
	b.WriteString("SELECT segment_id, state FROM " + r.quotedTable + " WHERE segment_id IN (")
	args := make([]any, len(segmentIDs))
	for i, id := range segmentIDs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args[i] = id
	}
	b.WriteByte(')')
	rows, err := r.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: segment states: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		var state int64
		if err := rows.Scan(&id, &state); err != nil {
			return nil, fmt.Errorf("mysql: segment states: %w", err)
		}
		out[id] = domain.ChunkState(state)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql: segment states: %w", err)
	}
	return out, nil
}

// Find implements domain.ChunkManifestRepository using the two-stage filter of
// docs/storage.md §3.2: an index range scan over the receive bucket, then the
// exact event-time overlap test. The result is bounded by q.Limit
// (0 = domain.DefaultQueryLimit) so a listing can never load every matching row
// into Go memory (R1-019).
func (r *ManifestRepository) Find(ctx context.Context, q domain.ManifestQuery) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	if q.Range.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	query, args := r.findSQL(q)
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: find manifest: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out, err := collectManifests(rows)
	if err != nil {
		return nil, fmt.Errorf("mysql: find manifest: %w", err)
	}
	return out, nil
}

// findSQL renders the SELECT of Find, including the LIMIT that bounds the result
// set. It is a pure function so the rendering (and the limit clamping) can be
// tested without a database.
func (r *ManifestRepository) findSQL(q domain.ManifestQuery) (string, []any) {
	var b strings.Builder
	b.WriteString("SELECT " + r.selectAll + " FROM " + r.quotedTable + " WHERE kind = ? AND state = ?")
	args := []any{int64(q.Kind), int64(domain.ChunkCommitted)}
	if len(q.Services) > 0 {
		b.WriteString(" AND service IN (" + sqldb.Placeholders(len(q.Services)) + ")")
		for _, s := range q.Services {
			args = append(args, s)
		}
	}
	// Bucket pre-filter: bucket_start_us ∈ [from - 1h - 5min, to + 24h]
	// (docs/storage.md §3.2), then the exact overlap below.
	b.WriteString(" AND bucket_start_us >= ? AND bucket_start_us <= ?")
	args = append(args, q.Range.FromUS()-bucketLowerGuardUS, q.Range.ToUS()+bucketUpperGuardUS)
	// Exact overlap: [min_ts, max_ts] intersects [from, to).
	b.WriteString(" AND min_ts_us < ? AND max_ts_us >= ?")
	args = append(args, q.Range.ToUS(), q.Range.FromUS())
	b.WriteString(" ORDER BY min_ts_us ASC, segment_id ASC")
	return withLimit(b.String(), args, clampFindLimit(q.Limit))
}

// clampFindLimit resolves the effective Find row limit: 0 means
// domain.DefaultQueryLimit and values above maxFindLimit are clamped.
func clampFindLimit(limit int) int {
	if limit <= 0 {
		return domain.DefaultQueryLimit
	}
	return min(limit, maxFindLimit)
}

// collectManifests scans every row of rows.
func collectManifests(rows *sql.Rows) ([]domain.ChunkManifest, error) {
	var out []domain.ChunkManifest
	for rows.Next() {
		m, err := scanManifest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// compactableGroup is one (service, receive bucket) group header of
// ListCompactableGroups.
type compactableGroup struct {
	service  string
	bucketUS int64
}

// ListCompactableGroups implements domain.CompactableGroupLister. It selects
// the eligible (kind, service, receive bucket) groups with the oldest bucket
// first and loads their COMMITTED members, so the Compactor makes progress over
// the whole backlog instead of re-reading the head of a (service, bucket,
// created) row order (R1-002 — that head is permanently occupied by unmergeable
// singletons of the alphabetically first services).
func (r *ManifestRepository) ListCompactableGroups(ctx context.Context, q domain.CompactableGroupQuery) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	headers, headerArgs := r.groupHeaderSQL(q)
	rows, err := r.db.QueryContext(ctx, headers, headerArgs...)
	if err != nil {
		return nil, fmt.Errorf("mysql: list compactable groups: %w", err)
	}
	var groups []compactableGroup
	for rows.Next() {
		var h compactableGroup
		if err := rows.Scan(&h.service, &h.bucketUS); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("mysql: list compactable groups: %w", err)
		}
		groups = append(groups, h)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return nil, fmt.Errorf("mysql: list compactable groups: %w", err)
	}
	if len(groups) == 0 {
		return nil, nil
	}
	members, memberArgs := r.groupMemberSQL(q, groups)

	return r.queryList(ctx, members, memberArgs, "list compactable group members")
}

// groupHeaderSQL renders the group header query of ListCompactableGroups: the
// eligible groups, oldest receive bucket first. Groups with fewer than
// MinGroupSize members are filtered out by HAVING, which is what keeps
// unmergeable singletons out of the result (and out of the way of the groups
// behind them).
func (r *ManifestRepository) groupHeaderSQL(q domain.CompactableGroupQuery) (string, []any) {
	query := "SELECT service, bucket_start_us FROM " + r.quotedTable +
		" WHERE state = ? AND kind = ?"
	args := []any{int64(domain.ChunkCommitted), int64(q.Kind)}
	if q.OpenHours {
		// C2 early pass: the receive hours that are still open (bucket >=
		// OpenAfterUS) and only their level-0 (Chunker) segments. Plan: range scan
		// on idx_scan_all(kind, state, bucket_start_us) with bucket_start_us >= ?,
		// then the level/raw_bytes filters and a temporary table for the
		// GROUP BY service, bucket_start_us (the groups of a few open hours are a
		// handful of rows). idx_scan(kind, service, state, bucket_start_us) would
		// avoid the temporary table but cannot prune on the bucket range before
		// grouping; the open-hour window is one or two buckets wide, so the range
		// scan is the cheaper plan.
		query += " AND level = 0 AND bucket_start_us >= ?"
		args = append(args, q.OpenAfterUS)
	} else {
		query += " AND bucket_start_us < ?"
		args = append(args, q.BeforeBucketUS)
	}
	if q.MaxSegmentRawBytes > 0 {
		query += " AND raw_bytes < ?"
		args = append(args, q.MaxSegmentRawBytes)
	}
	query += " GROUP BY service, bucket_start_us"
	if q.MinGroupSize > 1 {
		query += " HAVING COUNT(*) >= ?"
		args = append(args, int64(q.MinGroupSize))
	}
	if q.OpenHours {
		// Only groups whose OLDEST member is older than early_age: the early merge
		// must not rewrite segments that were just sealed.
		query += " AND MIN(created_us) < ?"
		args = append(args, q.NowUS-q.MinOldestAgeUS)
	}
	// Oldest bucket first: every run advances over the backlog, and the merged
	// result (one segment) leaves the eligible set.
	query += " ORDER BY bucket_start_us ASC, service ASC"
	return withLimit(query, args, q.LimitGroups)
}

// groupMemberSQL renders the member query of ListCompactableGroups: every
// COMMITTED segment of the selected (service, bucket) groups, older seal first.
// The group predicate is a portable OR-list instead of a row-value IN, because
// GoldenDB does not guarantee row constructors.
func (r *ManifestRepository) groupMemberSQL(q domain.CompactableGroupQuery, groups []compactableGroup) (string, []any) {
	kind, maxRaw := q.Kind, q.MaxSegmentRawBytes
	var b strings.Builder
	b.WriteString("SELECT " + r.selectAll + " FROM " + r.quotedTable + " WHERE state = ? AND kind = ?")
	args := []any{int64(domain.ChunkCommitted), int64(kind)}
	if q.OpenHours {
		// The early pass only re-merges level-0 members, so its own level-1 output
		// is never a source of the next early merge.
		b.WriteString(" AND level = 0")
	}
	if maxRaw > 0 {
		b.WriteString(" AND raw_bytes < ?")
		args = append(args, maxRaw)
	}
	b.WriteString(" AND (")
	for i, g := range groups {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(service = ? AND bucket_start_us = ?)")
		args = append(args, g.service, g.bucketUS)
	}
	b.WriteString(") ORDER BY bucket_start_us ASC, service ASC, created_us ASC, segment_id ASC")
	return b.String(), args
}

// ListCompactable implements domain.ChunkManifestRepository.
func (r *ManifestRepository) ListCompactable(ctx context.Context, kind domain.SegmentKind, beforeBucketUS int64, limit int) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state = ? AND kind = ? AND bucket_start_us < ?" +
		" ORDER BY service ASC, bucket_start_us ASC, created_us ASC"
	args := []any{int64(domain.ChunkCommitted), int64(kind), beforeBucketUS}
	query, args = withLimit(query, args, limit)
	return r.queryList(ctx, query, args, "list compactable")
}

// CommitCompaction implements domain.ChunkManifestRepository. The merged
// segment is inserted and every still-COMMITTED source is marked COMPACTED with
// superseded_by = merged.SegmentID in one transaction (docs/glseg.md §7,
// docs/domain-model.md §7), so a crash can never leave both the old and the new
// segments visible.
//
// The transaction additionally verifies that every source was still COMMITTED.
// When the retention Janitor expired a source between the merge's read and this
// commit, the whole transaction is rolled back — the merged row is never
// published, so expired data cannot reappear in the query path (R1-026) — and
// domain.ErrSourcesChanged is returned. A replay of the same merge (all sources
// already point at merged.SegmentID) remains a no-op success.
func (r *ManifestRepository) CommitCompaction(ctx context.Context, merged domain.ChunkManifest, sourceIDs []string) error {
	if err := r.check(); err != nil {
		return err
	}
	merged.State = domain.ChunkCommitted
	merged.SupersededBy = ""
	merged.UpdatedUS = r.nowUS()
	insert, insertArgs := r.insertSQL(merged)
	update := "UPDATE " + r.quotedTable +
		" SET state = ?, superseded_by = ?, updated_us = ? WHERE segment_id IN (" +
		sqldb.Placeholders(compactionSourceBatch) + ") AND state = ?"
	err := r.db.WithTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, insert, insertArgs...); err != nil {
			return fmt.Errorf("insert merged segment %q: %w", merged.SegmentID, err)
		}
		marked := 0
		for start := 0; start < len(sourceIDs); start += compactionSourceBatch {
			end := min(start+compactionSourceBatch, len(sourceIDs))
			batch := sourceIDs[start:end]
			query := strings.Replace(update, sqldb.Placeholders(compactionSourceBatch),
				sqldb.Placeholders(len(batch)), 1)
			args := make([]any, 0, len(batch)+4)
			args = append(args, int64(domain.ChunkCompacted), merged.SegmentID, merged.UpdatedUS)
			for _, id := range batch {
				args = append(args, id)
			}
			args = append(args, int64(domain.ChunkCommitted))
			res, err := tx.ExecContext(ctx, query, args...)
			if err != nil {
				return fmt.Errorf("mark %d source segment(s) compacted: %w", len(batch), err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("mark %d source segment(s) compacted: %w", len(batch), err)
			}
			marked += int(affected)
		}
		if marked == len(sourceIDs) {
			return nil
		}
		// Some source was no longer COMMITTED. Accept a replay of this very
		// merge and reject everything else (which rolls the insert back).
		superseded, err := r.sourcesSupersededBy(ctx, tx, merged.SegmentID, sourceIDs)
		if err != nil {
			return err
		}
		if superseded != len(sourceIDs) {
			return fmt.Errorf("%d of %d source segment(s) are no longer COMMITTED: %w",
				len(sourceIDs)-marked, len(sourceIDs), domain.ErrSourcesChanged)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("mysql: commit compaction %q: %w", merged.SegmentID, err)
	}
	return nil
}

// sourcesSupersededBy counts the sources that are COMPACTED and already point at
// mergedID (the signature of a replayed compaction).
func (r *ManifestRepository) sourcesSupersededBy(ctx context.Context, tx *sql.Tx, mergedID string, sourceIDs []string) (int, error) {
	query := "SELECT COUNT(*) FROM " + r.quotedTable +
		" WHERE state = ? AND superseded_by = ? AND segment_id IN (" +
		sqldb.Placeholders(compactionSourceBatch) + ")"
	count := 0
	for start := 0; start < len(sourceIDs); start += compactionSourceBatch {
		end := min(start+compactionSourceBatch, len(sourceIDs))
		batch := sourceIDs[start:end]
		stmt := strings.Replace(query, sqldb.Placeholders(compactionSourceBatch),
			sqldb.Placeholders(len(batch)), 1)
		args := make([]any, 0, len(batch)+2)
		args = append(args, int64(domain.ChunkCompacted), mergedID)
		for _, id := range batch {
			args = append(args, id)
		}
		var n int
		if err := tx.QueryRowContext(ctx, stmt, args...).Scan(&n); err != nil {
			return 0, fmt.Errorf("verify compacted source segments: %w", err)
		}
		count += n
	}
	return count, nil
}

// ListExpired implements domain.ChunkManifestRepository.
func (r *ManifestRepository) ListExpired(ctx context.Context, kind domain.SegmentKind, beforeBucketUS int64, limit int) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state IN (?, ?) AND kind = ? AND bucket_start_us < ?" +
		" ORDER BY service ASC, bucket_start_us ASC, created_us ASC, segment_id ASC"
	args := []any{int64(domain.ChunkCommitted), int64(domain.ChunkCompacted), int64(kind), beforeBucketUS}
	query, args = withLimit(query, args, limit)
	return r.queryList(ctx, query, args, "list expired")
}

// ListExpiredAfter implements the retention janitor's stable keyset pagination
// over the (service, bucket_start_us, created_us, segment_id) order. An empty
// afterSegmentID starts at the beginning of the range.
func (r *ManifestRepository) ListExpiredAfter(ctx context.Context, kind domain.SegmentKind, beforeBucketUS int64,
	afterService string, afterBucketUS, afterCreatedUS int64, afterSegmentID string, limit int) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state IN (?, ?) AND kind = ? AND bucket_start_us < ?"
	args := []any{int64(domain.ChunkCommitted), int64(domain.ChunkCompacted), int64(kind), beforeBucketUS}
	if afterSegmentID != "" {
		query += " AND (service > ? OR (service = ? AND (bucket_start_us > ? OR" +
			" (bucket_start_us = ? AND (created_us > ? OR (created_us = ? AND segment_id > ?))))))"
		args = append(args, afterService, afterService, afterBucketUS, afterBucketUS,
			afterCreatedUS, afterCreatedUS, afterSegmentID)
	}
	query += " ORDER BY service ASC, bucket_start_us ASC, created_us ASC, segment_id ASC"
	query, args = withLimit(query, args, limit)
	return r.queryList(ctx, query, args, "list expired after")
}

// ListExpiredPage is ListExpired with an offset cursor. The retention Janitor
// uses it to advance past a page of expired segments that must keep their
// objects because they are still inside the compaction grace period (N-05).
// offset < 0 is treated as 0.
func (r *ManifestRepository) ListExpiredPage(ctx context.Context, kind domain.SegmentKind, beforeBucketUS int64, offset, limit int) ([]domain.ChunkManifest, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("mysql: manifest repository is not initialised (use NewManifestRepository)")
	}
	if offset < 0 {
		offset = 0
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state IN (?, ?) AND kind = ? AND bucket_start_us < ?" +
		" ORDER BY service ASC, bucket_start_us ASC, created_us ASC, segment_id ASC"
	args := []any{int64(domain.ChunkCommitted), int64(domain.ChunkCompacted), int64(kind), beforeBucketUS}
	clause, pageArgs := r.db.Dialect.LimitOffsetSQL(int64(limit), int64(offset))
	query += clause
	args = append(args, pageArgs...)
	return r.queryList(ctx, query, args, "list expired page")
}

// ClaimExpired implements domain.ChunkManifestRepository. The conditional UPDATE
// is the Janitor's claim: a row is only flipped to EXPIRED when it is still the
// row the listing observed and still inside the expiry rules, so a compaction
// commit (state COMPACTED with a fresh updated_us) or another Janitor wins the
// race and this run leaves the object alone.
func (r *ManifestRepository) ClaimExpired(ctx context.Context, listed domain.ChunkManifest, graceCutoffUS, claimedUS int64) (domain.ExpireClaim, bool, error) {
	if err := r.check(); err != nil {
		return domain.ExpireClaim{}, false, err
	}
	if listed.State != domain.ChunkCommitted && listed.State != domain.ChunkCompacted {
		return domain.ExpireClaim{}, false, nil
	}
	query := "UPDATE " + r.quotedTable +
		" SET state = ?, updated_us = ? WHERE segment_id = ? AND state = ? AND created_us <= ?"
	args := []any{int64(domain.ChunkExpired), claimedUS, listed.SegmentID, int64(listed.State), graceCutoffUS}
	if listed.State == domain.ChunkCompacted {
		// A COMPACTED source is only expirable once its grace period is over,
		// and the CAS on updated_us catches a concurrent re-mark.
		query += " AND updated_us = ? AND updated_us <= ?"
		args = append(args, listed.UpdatedUS, graceCutoffUS)
	}
	res, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return domain.ExpireClaim{}, false, fmt.Errorf("mysql: claim expired segment %q: %w", listed.SegmentID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return domain.ExpireClaim{}, false, fmt.Errorf("mysql: claim expired segment %q: %w", listed.SegmentID, err)
	}
	if affected != 1 {
		return domain.ExpireClaim{}, false, nil
	}
	return domain.ExpireClaim{
		SegmentID:         listed.SegmentID,
		PreviousState:     listed.State,
		PreviousUpdatedUS: listed.UpdatedUS,
		ClaimedUS:         claimedUS,
	}, true, nil
}

// RevertExpired implements domain.ChunkManifestRepository. The conditional UPDATE
// only restores the row while it is still the claim, so a later writer is never
// overwritten and a reverted row is retried by the next Janitor run.
func (r *ManifestRepository) RevertExpired(ctx context.Context, claim domain.ExpireClaim) error {
	if err := r.check(); err != nil {
		return err
	}
	query := "UPDATE " + r.quotedTable +
		" SET state = ?, updated_us = ? WHERE segment_id = ? AND state = ? AND updated_us = ?"
	if _, err := r.db.ExecContext(ctx, query,
		int64(claim.PreviousState), claim.PreviousUpdatedUS, claim.SegmentID,
		int64(domain.ChunkExpired), claim.ClaimedUS); err != nil {
		return fmt.Errorf("mysql: revert expired segment %q: %w", claim.SegmentID, err)
	}
	return nil
}

// MarkExpired implements domain.ChunkManifestRepository. Segments are expired in
// bounded batches; unknown ids are ignored.
func (r *ManifestRepository) MarkExpired(ctx context.Context, segmentIDs []string) error {
	if err := r.check(); err != nil {
		return err
	}
	now := r.nowUS()
	update := "UPDATE " + r.quotedTable + " SET state = ?, updated_us = ? WHERE segment_id IN (" +
		sqldb.Placeholders(markExpiredBatch) + ")"
	for start := 0; start < len(segmentIDs); start += markExpiredBatch {
		end := min(start+markExpiredBatch, len(segmentIDs))
		batch := segmentIDs[start:end]
		query := strings.Replace(update, sqldb.Placeholders(markExpiredBatch),
			sqldb.Placeholders(len(batch)), 1)
		args := make([]any, 0, len(batch)+2)
		args = append(args, int64(domain.ChunkExpired), now)
		for _, id := range batch {
			args = append(args, id)
		}
		if _, err := r.db.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("mysql: mark %d segment(s) expired: %w", len(batch), err)
		}
	}
	return nil
}

// ListCompactedBefore implements domain.ChunkManifestRepository.
func (r *ManifestRepository) ListCompactedBefore(ctx context.Context, updatedBeforeUS int64, limit int) ([]domain.ChunkManifest, error) {
	return r.ListCompactedBeforeAfter(ctx, updatedBeforeUS, 0, "", limit)
}

// ListCompactedBeforeAfter implements the retention janitor's stable keyset
// pagination over the (updated_us, segment_id) order. An empty afterSegmentID
// starts at the beginning of the range.
func (r *ManifestRepository) ListCompactedBeforeAfter(ctx context.Context, updatedBeforeUS, afterUpdatedUS int64, afterSegmentID string, limit int) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state = ? AND updated_us < ?"
	args := []any{int64(domain.ChunkCompacted), updatedBeforeUS}
	if afterSegmentID != "" {
		query += " AND (updated_us > ? OR (updated_us = ? AND segment_id > ?))"
		args = append(args, afterUpdatedUS, afterUpdatedUS, afterSegmentID)
	}
	query += " ORDER BY updated_us ASC, segment_id ASC"
	query, args = withLimit(query, args, limit)
	return r.queryList(ctx, query, args, "list compacted after")
}

// ListCommittedSince implements domain.CommittedSinceLister: the COMMITTED
// segments of one kind published (inserted, i.e. updated_us = created_us) after
// the watermark, oldest first (docs/perf-design.md §2 F2: the footer prewarmer).
//
// The statement is a range scan over idx_state_updated(state, updated_us) — the
// index exists for ListCompactedBefore — so the "created since" listing needs no
// new index and never scans the whole table; kind is a residual filter on the
// handful of rows inside the range.
func (r *ManifestRepository) ListCommittedSince(ctx context.Context, kind domain.SegmentKind, afterUpdatedUS int64, limit int) ([]domain.ChunkManifest, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT " + r.selectAll + " FROM " + r.quotedTable +
		" WHERE state = ? AND updated_us > ? AND kind = ?" +
		" ORDER BY updated_us ASC, segment_id ASC"
	args := []any{int64(domain.ChunkCommitted), afterUpdatedUS, int64(kind)}
	query, args = withLimit(query, args, clampFindLimit(limit))
	return r.queryList(ctx, query, args, "list committed since")
}

// SumSegmentUsage implements domain.SegmentUsageLister: one aggregate row per
// (kind, service, state) of the COMMITTED and COMPACTED segments. The GROUP BY
// follows idx_scan(kind, service, state, ...), so it never needs a filesort of
// the table; the manifest holds a few thousand rows per day.
func (r *ManifestRepository) SumSegmentUsage(ctx context.Context) ([]domain.SegmentUsage, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	query := "SELECT kind, service, state, COUNT(*), COALESCE(SUM(row_count), 0)," +
		" COALESCE(SUM(raw_bytes), 0), COALESCE(SUM(stored_bytes), 0) FROM " + r.quotedTable +
		" WHERE state IN (?, ?) GROUP BY kind, service, state"
	rows, err := r.db.QueryContext(ctx, query, int64(domain.ChunkCommitted), int64(domain.ChunkCompacted))
	if err != nil {
		return nil, fmt.Errorf("manifest: sum segment usage: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []domain.SegmentUsage
	for rows.Next() {
		var (
			u     domain.SegmentUsage
			kind  int64
			state int64
		)
		if err := rows.Scan(&kind, &u.Service, &state, &u.Segments, &u.Rows, &u.RawBytes, &u.StoredBytes); err != nil {
			return nil, fmt.Errorf("manifest: scan segment usage: %w", err)
		}
		u.Kind, u.State = domain.SegmentKind(kind), domain.ChunkState(state)
		out = append(out, u)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("manifest: sum segment usage: %w", err)
	}
	return out, nil
}

var _ domain.SegmentUsageLister = (*ManifestRepository)(nil)

// withLimit appends "LIMIT ?" when limit > 0 (limit <= 0 means "no limit").
func withLimit(query string, args []any, limit int) (string, []any) {
	if limit <= 0 {
		return query, args
	}
	return query + " LIMIT ?", append(args, int64(limit))
}

// queryList runs a manifest query and collects its rows.
func (r *ManifestRepository) queryList(ctx context.Context, query string, args []any, what string) ([]domain.ChunkManifest, error) {
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: %s: %w", what, err)
	}
	defer func() { _ = rows.Close() }()
	out, err := collectManifests(rows)
	if err != nil {
		return nil, fmt.Errorf("mysql: %s: %w", what, err)
	}
	return out, nil
}
