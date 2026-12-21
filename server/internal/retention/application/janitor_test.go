package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdom "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const dayUS = int64(24) * 3600 * 1_000_000

// failingStore is an in-memory object store whose Delete fails for one key.
type failingStore struct {
	*objstore.Memory
	mu      sync.Mutex
	failKey string
	err     error
	deletes int
}

func (s *failingStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	s.deletes++
	fail := s.failKey != "" && key == s.failKey
	err := s.err
	s.mu.Unlock()
	if fail {
		return err
	}
	return s.Memory.Delete(ctx, key)
}

func (s *failingStore) deleteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deletes
}

// errListManifest fails ListExpired.
type errListManifest struct {
	*memory.Manifest
	err error
}

func (e *errListManifest) ListExpired(context.Context, logdom.SegmentKind, int64, int) ([]logdom.ChunkManifest, error) {
	return nil, e.err
}

func (e *errListManifest) ListExpiredAfter(context.Context, logdom.SegmentKind, int64, string, int64, int64, string, int) ([]logdom.ChunkManifest, error) {
	return nil, e.err
}

// errCompactedManifest fails ListCompactedBefore.
type errCompactedManifest struct {
	*memory.Manifest
	err error
}

func (e *errCompactedManifest) ListCompactedBefore(context.Context, int64, int) ([]logdom.ChunkManifest, error) {
	return nil, e.err
}

func (e *errCompactedManifest) ListCompactedBeforeAfter(context.Context, int64, int64, string, int) ([]logdom.ChunkManifest, error) {
	return nil, e.err
}

func putObject(t *testing.T, store objstore.Store, key string) {
	t.Helper()
	const payload = "payload"
	require.NoError(t, store.Put(context.Background(), key, strings.NewReader(payload), int64(len(payload)), nil))
}

func newTestJanitor(t *testing.T, now time.Time, store objstore.Store) (*Janitor, *memory.Manifest, *fakePolicyResolver, *int64) {
	t.Helper()
	var manifestNow int64
	m := memory.NewManifest(func() int64 { return manifestNow })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	clock := kernel.NewFakeClock(now)
	j, err := NewJanitor(JanitorConfig{Clock: clock, GracePeriod: time.Hour}, m, store, res)
	require.NoError(t, err)
	return j, m, res, &manifestNow
}

func TestNewJanitorValidation(t *testing.T) {
	m := memory.NewManifest(nil)
	store := objstore.NewMemory()
	res := newFakePolicyResolver()
	if _, err := NewJanitor(JanitorConfig{}, nil, store, res); err == nil {
		t.Fatal("nil manifest repository must be rejected")
	}
	if _, err := NewJanitor(JanitorConfig{}, m, nil, res); err == nil {
		t.Fatal("nil object store must be rejected")
	}
	if _, err := NewJanitor(JanitorConfig{}, m, store, nil); err == nil {
		t.Fatal("nil policy resolver must be rejected")
	}
}

func TestJanitorExpiresColdSegments(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	j, m, _, _ := newTestJanitor(t, now, store)
	ctx := context.Background()

	cutoff := nowUS - 180*dayUS
	seed := []struct {
		id      string
		kind    logdom.SegmentKind
		bucket  int64
		key     string
		withObj bool
	}{
		{"old-log", logdom.SegmentLog, nowUS - 181*dayUS, "logs/a/old.glseg", true},
		{"old-span", logdom.SegmentSpan, nowUS - 200*dayUS, "spans/b/old.glseg", true},
		{"boundary", logdom.SegmentLog, cutoff, "logs/a/boundary.glseg", true},
		{"fresh", logdom.SegmentLog, nowUS - 10*dayUS, "logs/a/fresh.glseg", true},
		{"object-gone", logdom.SegmentLog, nowUS - 400*dayUS, "logs/a/gone.glseg", false},
	}
	for _, s := range seed {
		if s.withObj {
			putObject(t, store, s.key)
		}
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: s.id, Kind: s.kind, Service: "svc", BucketStartUS: s.bucket,
			MinTsUS: s.bucket, MaxTsUS: s.bucket + 1000, S3Key: s.key, RowCount: 1,
		}))
	}

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 3, stats.Expired, "older-than-180d segments of both kinds expire, missing objects are tolerated")
	require.Equal(t, 3, stats.Deleted)
	require.Zero(t, stats.Errors)

	for _, id := range []string{"old-log", "old-span", "object-gone"} {
		got, err := m.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, logdom.ChunkExpired, got.State, id)
	}
	for _, id := range []string{"boundary", "fresh"} {
		got, err := m.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, logdom.ChunkCommitted, got.State, id)
	}
	for _, key := range []string{"logs/a/old.glseg", "spans/b/old.glseg"} {
		_, err := store.Head(ctx, key)
		require.ErrorIs(t, err, objstore.ErrNotFound, key)
	}
	_, err = store.Head(ctx, "logs/a/fresh.glseg")
	require.NoError(t, err)

	// Idempotent: nothing left to do.
	stats, err = j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Zero(t, stats.Expired)
	require.Zero(t, stats.Deleted)
	require.Zero(t, stats.Errors)
}

func TestJanitorCompactedGracePeriod(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	j, m, _, manifestNow := newTestJanitor(t, now, store)
	ctx := context.Background()

	insert := func(id, key string) {
		putObject(t, store, key)
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: id, Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: nowUS - 3*3600*1_000_000,
			MinTsUS: nowUS - 3*3600*1_000_000, MaxTsUS: nowUS - 2*3600*1_000_000, S3Key: key, RowCount: 1,
		}))
	}
	compact := func(mergedID, sourceID, sourceKey string, updatedUS int64) {
		insert(sourceID, sourceKey)
		*manifestNow = updatedUS
		mergeKey := "logs/svc/" + mergedID + ".glseg"
		putObject(t, store, mergeKey)
		require.NoError(t, m.CommitCompaction(ctx, logdom.ChunkManifest{
			SegmentID: mergedID, Kind: logdom.SegmentLog, Service: "svc",
			BucketStartUS: nowUS - 3*3600*1_000_000, MinTsUS: nowUS - 3*3600*1_000_000,
			MaxTsUS: nowUS - 2*3600*1_000_000, S3Key: mergeKey, RowCount: 2,
		}, []string{sourceID}))
	}
	// Grace period over (compacted 2h ago) and still running (5min ago).
	compact("merged-old", "src-old", "logs/svc/src-old.glseg", nowUS-2*3600*1_000_000)
	compact("merged-new", "src-new", "logs/svc/src-new.glseg", nowUS-5*60*1_000_000)
	*manifestNow = nowUS

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Expired)
	require.Equal(t, 1, stats.Deleted)
	require.Zero(t, stats.Errors)

	old, err := m.Get(ctx, "src-old")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkExpired, old.State)
	fresh, err := m.Get(ctx, "src-new")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkCompacted, fresh.State)
	_, err = store.Head(ctx, "logs/svc/src-old.glseg")
	require.ErrorIs(t, err, objstore.ErrNotFound)
	_, err = store.Head(ctx, "logs/svc/src-new.glseg")
	require.NoError(t, err)
	_, err = store.Head(ctx, "logs/svc/merged-old.glseg")
	require.NoError(t, err, "the merged object is authoritative and is kept")
}

func TestJanitorContinuesAfterPerObjectErrors(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	base := objstore.NewMemory()
	store := &failingStore{Memory: base, failKey: "logs/a/bad.glseg", err: errors.New("s3 down")}
	j, m, _, _ := newTestJanitor(t, now, store)
	ctx := context.Background()

	for i, key := range []string{"logs/a/one.glseg", "logs/a/bad.glseg", "logs/a/two.glseg"} {
		putObject(t, base, key)
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: key, Kind: logdom.SegmentLog, Service: "a", BucketStartUS: nowUS - (200+int64(i))*dayUS,
			MinTsUS: 1, MaxTsUS: 2, S3Key: key, RowCount: 1,
		}))
	}
	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Expired, "the objects without errors are handled")
	require.Equal(t, 2, stats.Deleted)
	require.Equal(t, 1, stats.Errors)

	bad, err := m.Get(ctx, "logs/a/bad.glseg")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkCommitted, bad.State, "the failed object stays for the next run")

	// The next run retries it and succeeds.
	store.mu.Lock()
	store.failKey = ""
	store.mu.Unlock()
	stats, err = j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Expired)
	require.Equal(t, 1, stats.Deleted)
	bad, err = m.Get(ctx, "logs/a/bad.glseg")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkExpired, bad.State)
}

func TestJanitorPropagatesRepositoryErrors(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	store := objstore.NewMemory()
	res := newFakePolicyResolver()
	base := memory.NewManifest(nil)
	cfg := JanitorConfig{Clock: kernel.NewFakeClock(now)}

	j, err := NewJanitor(cfg, &errListManifest{Manifest: base, err: errors.New("db down")}, store, res)
	require.NoError(t, err)
	_, err = j.RunOnce(context.Background(), now)
	require.Error(t, err)

	j, err = NewJanitor(cfg, &errCompactedManifest{Manifest: base, err: errors.New("db down")}, store, res)
	require.NoError(t, err)
	_, err = j.RunOnce(context.Background(), now)
	require.Error(t, err)

	res.setErr(errors.New("db down"))
	j, err = NewJanitor(cfg, base, store, res)
	require.NoError(t, err)
	_, err = j.RunOnce(context.Background(), now)
	require.Error(t, err)

	// A cancelled context stops the sweep.
	res.setErr(nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = j.RunOnce(ctx, now)
	require.ErrorIs(t, err, context.Canceled)
}

func TestJanitorRun(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	m := memory.NewManifest(func() int64 { return 0 })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	key := "logs/a/old.glseg"
	putObject(t, store, key)
	require.NoError(t, m.Insert(context.Background(), logdom.ChunkManifest{
		SegmentID: "s1", Kind: logdom.SegmentLog, Service: "a",
		BucketStartUS: nowUS - 300*dayUS, MinTsUS: 1, MaxTsUS: 2, S3Key: key, RowCount: 1,
	}))

	j, err := NewJanitor(JanitorConfig{
		Clock:       kernel.NewFakeClock(now),
		Interval:    10 * time.Millisecond,
		Jitter:      func(time.Duration) time.Duration { return 0 },
		GracePeriod: time.Hour,
	}, m, store, res)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- j.Run(ctx) }()
	require.Eventually(t, func() bool {
		got, gerr := m.Get(context.Background(), "s1")
		return gerr == nil && got.State == logdom.ChunkExpired
	}, 3*time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-errCh)

	// A cancelled context during the jitter delay returns immediately.
	j2, err := NewJanitor(JanitorConfig{
		Clock:    kernel.NewFakeClock(now),
		Interval: time.Hour,
		Jitter:   func(time.Duration) time.Duration { return 10 * time.Second },
	}, m, store, res)
	require.NoError(t, err)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	require.NoError(t, j2.Run(ctx2))
}

// TestJanitorKeepsSegmentsWithinTheGraceWindow pins the R1-026 half that belongs
// to the janitor: the cold pass also lists COMPACTED rows, so a segment compacted
// a minute ago must not lose its object immediately just because its receive
// bucket is very old — readers of the pre-compaction snapshot need the grace
// window (docs/glseg.md §7).
func TestJanitorKeepsSegmentsWithinTheGraceWindow(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	j, m, _, manifestNow := newTestJanitor(t, now, store)
	ctx := context.Background()
	oldBucket := nowUS - 200*dayUS

	// A segment that expired long ago: it must go.
	*manifestNow = nowUS - 2*3600*1_000_000
	putObject(t, store, "logs/a/old-committed.glseg")
	require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
		SegmentID: "old-committed", Kind: logdom.SegmentLog, Service: "a", BucketStartUS: oldBucket,
		MinTsUS: oldBucket, MaxTsUS: oldBucket + 1000, S3Key: "logs/a/old-committed.glseg", RowCount: 1,
	}))

	// A merge that finished five minutes ago: both the merged segment and its
	// source are inside the grace window.
	putObject(t, store, "logs/a/src-fresh.glseg")
	putObject(t, store, "logs/a/merged.glseg")
	*manifestNow = nowUS - 5*60*1_000_000
	require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
		SegmentID: "src-fresh", Kind: logdom.SegmentLog, Service: "a", BucketStartUS: oldBucket,
		MinTsUS: oldBucket, MaxTsUS: oldBucket + 1000, S3Key: "logs/a/src-fresh.glseg", RowCount: 1,
		CreatedUS: nowUS - 10*dayUS,
	}))
	require.NoError(t, m.CommitCompaction(ctx, logdom.ChunkManifest{
		SegmentID: "merged", Kind: logdom.SegmentLog, Service: "a", BucketStartUS: oldBucket,
		MinTsUS: oldBucket, MaxTsUS: oldBucket + 1000, S3Key: "logs/a/merged.glseg", RowCount: 1,
		CreatedUS: nowUS - 5*60*1_000_000,
	}, []string{"src-fresh"}))
	*manifestNow = nowUS

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Expired, "only the long-expired segment goes")
	require.Equal(t, 1, stats.Deleted)

	for _, id := range []string{"src-fresh", "merged"} {
		got, gerr := m.Get(ctx, id)
		require.NoError(t, gerr)
		require.NotEqual(t, logdom.ChunkExpired, got.State, "%s is inside the grace window", id)
	}
	for _, key := range []string{"logs/a/src-fresh.glseg", "logs/a/merged.glseg"} {
		_, err := store.Head(ctx, key)
		require.NoError(t, err, key)
	}
	_, err = store.Head(ctx, "logs/a/old-committed.glseg")
	require.ErrorIs(t, err, objstore.ErrNotFound)

	// Two hours later the grace window is over: both rows expire.
	later := now.Add(2 * time.Hour)
	stats, err = j.RunOnce(ctx, later)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Expired)
	require.Equal(t, 2, stats.Deleted)
	for _, id := range []string{"src-fresh", "merged"} {
		got, gerr := m.Get(ctx, id)
		require.NoError(t, gerr)
		require.Equal(t, logdom.ChunkExpired, got.State, id)
	}
}

// pagedManifest adds the optional offset listing of the MySQL repository to the
// in-memory manifest (N-05: the janitor must advance past a grace-skipped page).
type pagedManifest struct {
	*memory.Manifest
}

func (p *pagedManifest) ListExpiredPage(ctx context.Context, kind logdom.SegmentKind, before int64, offset, limit int) ([]logdom.ChunkManifest, error) {
	all, err := p.Manifest.ListExpired(ctx, kind, before, 0)
	if err != nil {
		return nil, err
	}
	if offset >= len(all) {
		return nil, nil
	}
	all = all[offset:]
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

// raceManifest simulates a compaction commit that lands between the janitor's
// ListExpired and its object deletion.
type raceManifest struct {
	*memory.Manifest
	mu     sync.Mutex
	onList func()
}

func (r *raceManifest) ListExpired(ctx context.Context, kind logdom.SegmentKind, before int64, limit int) ([]logdom.ChunkManifest, error) {
	rows, err := r.Manifest.ListExpired(ctx, kind, before, limit)
	r.fireOnList()
	return rows, err
}

func (r *raceManifest) ListExpiredAfter(ctx context.Context, kind logdom.SegmentKind, before int64, afterService string, afterBucketUS, afterCreatedUS int64, afterSegmentID string, limit int) ([]logdom.ChunkManifest, error) {
	rows, err := r.Manifest.ListExpiredAfter(ctx, kind, before, afterService, afterBucketUS, afterCreatedUS, afterSegmentID, limit)
	r.fireOnList()
	return rows, err
}

func (r *raceManifest) fireOnList() {
	r.mu.Lock()
	hook := r.onList
	r.onList = nil
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// N-05: a page that is entirely inside the grace period must not abort the cold
// sweep; the janitor advances past it and expires the older page behind it.
func TestJanitorAdvancesPastGraceSkippedPage(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	m := &pagedManifest{Manifest: memory.NewManifest(nil)}
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour, BatchSize: 2}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()

	bucket := nowUS - 200*dayUS
	insert := func(id, service, key string, createdUS int64) {
		putObject(t, store, key)
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: id, Kind: logdom.SegmentLog, Service: service, BucketStartUS: bucket,
			MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: key, RowCount: 1, CreatedUS: createdUS,
		}))
	}
	// Service "a" sorts first and is inside the grace period (freshly created);
	// service "b" behind it is old and must still be expired in this run.
	insert("fresh-a1", "a", "logs/a/fresh-a1.glseg", nowUS-int64(time.Minute.Microseconds()))
	insert("fresh-a2", "a", "logs/a/fresh-a2.glseg", nowUS-int64(time.Minute.Microseconds()))
	insert("old-b1", "b", "logs/b/old-b1.glseg", nowUS-2*int64(time.Hour.Microseconds()))
	insert("old-b2", "b", "logs/b/old-b2.glseg", nowUS-2*int64(time.Hour.Microseconds()))

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Expired, "the old page behind the grace-skipped page must be processed")
	require.Equal(t, 2, stats.Deleted)
	for _, id := range []string{"old-b1", "old-b2"} {
		got, err := m.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, logdom.ChunkExpired, got.State, id)
	}
	for _, id := range []string{"fresh-a1", "fresh-a2"} {
		got, err := m.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, logdom.ChunkCommitted, got.State, id)
	}
}

// N-05: a compaction commit between the listing and the deletion marks the source
// COMPACTED with a fresh updated_us. The janitor must re-read the row and keep
// the object for the grace period instead of deleting it (TOCTOU).
func TestJanitorReReadsStateBeforeDeleting(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	m := &raceManifest{Manifest: memory.NewManifest(func() int64 { return nowUS })}
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()

	const srcKey = "logs/svc/src.glseg"
	putObject(t, store, srcKey)
	bucket := nowUS - 200*dayUS
	require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
		SegmentID: "src", Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: bucket,
		MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: srcKey, RowCount: 1, CreatedUS: nowUS - 2*int64(time.Hour.Microseconds()),
	}))
	mergedKey := "logs/svc/merged.glseg"
	putObject(t, store, mergedKey)
	m.onList = func() {
		require.NoError(t, m.CommitCompaction(ctx, logdom.ChunkManifest{
			SegmentID: "merged", Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: bucket,
			MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: mergedKey, RowCount: 2,
		}, []string{"src"}))
	}

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Zero(t, stats.Expired)
	require.Zero(t, stats.Deleted)
	got, err := m.Get(ctx, "src")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkCompacted, got.State)
	_, err = store.Head(ctx, srcKey)
	require.NoError(t, err, "a freshly compacted source must keep its object for the grace period")
}

// deleteHookStore runs a hook inside Delete, so a test can simulate a compaction
// commit that lands exactly between the Janitor's claim and its object delete.
type deleteHookStore struct {
	*objstore.Memory
	onDelete func(key string)
}

func (s *deleteHookStore) Delete(ctx context.Context, key string) error {
	if s.onDelete != nil {
		s.onDelete(key)
	}
	return s.Memory.Delete(ctx, key)
}

// TestJanitorClaimPrecedesDelete closes the N-05 race the other way round: once
// the Janitor claimed a source, a compaction commit can no longer mark it
// COMPACTED (the conditional UPDATE sees EXPIRED and fails), so the merged row is
// never published and the source object can be deleted safely.
func TestJanitorClaimPrecedesDelete(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	base := objstore.NewMemory()
	store := &deleteHookStore{Memory: base}
	m := memory.NewManifest(func() int64 { return nowUS })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()

	const srcKey = "logs/svc/src.glseg"
	putObject(t, base, srcKey)
	bucket := nowUS - 200*dayUS
	require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
		SegmentID: "src", Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: bucket,
		MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: srcKey, RowCount: 1,
		CreatedUS: nowUS - 2*int64(time.Hour.Microseconds()),
	}))

	var commitErr error
	store.onDelete = func(key string) {
		if key != srcKey {
			return
		}
		commitErr = m.CommitCompaction(ctx, logdom.ChunkManifest{
			SegmentID: "merged", Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: bucket,
			MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: "logs/svc/merged.glseg", RowCount: 2,
		}, []string{"src"})
	}

	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Expired)
	require.Equal(t, 1, stats.Deleted)
	require.ErrorIs(t, commitErr, logdom.ErrSourcesChanged,
		"a compaction commit after the claim must lose the race")
	_, err = m.Get(ctx, "merged")
	require.ErrorIs(t, err, logdom.ErrNotFound, "the merged row must not be published")
	got, err := m.Get(ctx, "src")
	require.NoError(t, err)
	require.Equal(t, logdom.ChunkExpired, got.State)
	_, err = base.Head(ctx, srcKey)
	require.ErrorIs(t, err, objstore.ErrNotFound)
}

// TestJanitorKeysetPaginationDoesNotSkipAfterExpire pins the OFFSET fix: when a
// whole page expires (shrinking the result set), the next page must still be
// processed.
func TestJanitorKeysetPaginationDoesNotSkipAfterExpire(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	m := memory.NewManifest(func() int64 { return nowUS })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour, BatchSize: 2}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()
	bucket := nowUS - 200*dayUS
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("seg-%d", i)
		key := "logs/a/" + id + ".glseg"
		putObject(t, store, key)
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: id, Kind: logdom.SegmentLog, Service: "a", BucketStartUS: bucket,
			MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: key, RowCount: 1,
			CreatedUS: nowUS - 2*int64(time.Hour.Microseconds()) + int64(i),
		}))
	}
	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 5, stats.Expired, "every page must be visited after previous pages shrank the result set")
	require.Equal(t, 5, stats.Deleted)
	require.Zero(t, stats.Errors)
}

// claimFailManifest fails ClaimExpired for a fixed set of segment ids.
type claimFailManifest struct {
	*memory.Manifest
	fail map[string]bool
}

func (m *claimFailManifest) ClaimExpired(ctx context.Context, listed logdom.ChunkManifest, graceCutoffUS, claimedUS int64) (logdom.ExpireClaim, bool, error) {
	if m.fail[listed.SegmentID] {
		return logdom.ExpireClaim{}, false, errors.New("claim failed")
	}
	return m.Manifest.ClaimExpired(ctx, listed, graceCutoffUS, claimedUS)
}

// TestJanitorWholePageOfClaimFailuresDoesNotStarveLaterRows: done==0 from a page
// where every claim keeps failing must not stop the sweep.
func TestJanitorWholePageOfClaimFailuresDoesNotStarveLaterRows(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	base := memory.NewManifest(func() int64 { return nowUS })
	m := &claimFailManifest{Manifest: base, fail: map[string]bool{"seg-0": true, "seg-1": true}}
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour, BatchSize: 2}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()
	bucket := nowUS - 200*dayUS
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("seg-%d", i)
		key := "logs/b/" + id + ".glseg"
		putObject(t, store, key)
		require.NoError(t, base.Insert(ctx, logdom.ChunkManifest{
			SegmentID: id, Kind: logdom.SegmentLog, Service: "b", BucketStartUS: bucket,
			MinTsUS: bucket, MaxTsUS: bucket + 1000, S3Key: key, RowCount: 1,
			CreatedUS: nowUS - 2*int64(time.Hour.Microseconds()) + int64(i),
		}))
	}
	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Errors)
	require.Equal(t, 3, stats.Expired, "later rows must still expire after the failing page")
	for i := 0; i < 5; i++ {
		got, gerr := base.Get(ctx, fmt.Sprintf("seg-%d", i))
		require.NoError(t, gerr)
		if i < 2 {
			require.Equal(t, logdom.ChunkCommitted, got.State)
		} else {
			require.Equal(t, logdom.ChunkExpired, got.State)
		}
	}
}

// failKeysStore fails Delete for a fixed set of keys.
type failKeysStore struct {
	*objstore.Memory
	mu   sync.Mutex
	fail map[string]bool
}

func (s *failKeysStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	bad := s.fail[key]
	s.mu.Unlock()
	if bad {
		return errors.New("delete failed")
	}
	return s.Memory.Delete(ctx, key)
}

// TestJanitorWholePageOfDeleteFailuresDoesNotStarveLaterRows covers the delete
// half of the same failure-isolation rule on the compacted pass with keyset
// pagination (all compacted rows share the same updated_us, exercising the
// segment_id tie-break).
func TestJanitorWholePageOfDeleteFailuresDoesNotStarveLaterRows(t *testing.T) {
	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	var manifestNow int64 = nowUS
	baseStore := objstore.NewMemory()
	store := &failKeysStore{Memory: baseStore, fail: map[string]bool{"logs/c/seg-0.glseg": true, "logs/c/seg-1.glseg": true}}
	m := memory.NewManifest(func() int64 { return manifestNow })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	j, err := NewJanitor(JanitorConfig{Clock: kernel.NewFakeClock(now), GracePeriod: time.Hour, BatchSize: 2}, m, store, res)
	require.NoError(t, err)
	ctx := context.Background()
	freshBucket := nowUS - dayUS
	oldUpdated := nowUS - 2*int64(time.Hour.Microseconds())
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("seg-%d", i)
		srcKey := "logs/c/" + id + ".glseg"
		putObject(t, baseStore, srcKey)
		require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
			SegmentID: id, Kind: logdom.SegmentLog, Service: "c", BucketStartUS: freshBucket,
			MinTsUS: freshBucket, MaxTsUS: freshBucket + 1000, S3Key: srcKey, RowCount: 1,
			CreatedUS: oldUpdated,
		}))
		manifestNow = oldUpdated
		mergedKey := "logs/c/merged-" + id + ".glseg"
		putObject(t, baseStore, mergedKey)
		require.NoError(t, m.CommitCompaction(ctx, logdom.ChunkManifest{
			SegmentID: "merged-" + id, Kind: logdom.SegmentLog, Service: "c", BucketStartUS: freshBucket + dayUS,
			MinTsUS: freshBucket + dayUS, MaxTsUS: freshBucket + dayUS + 1000, S3Key: mergedKey, RowCount: 1,
			CreatedUS: oldUpdated,
		}, []string{id}))
	}
	manifestNow = nowUS
	stats, err := j.RunOnce(ctx, now)
	require.NoError(t, err)
	require.Equal(t, 2, stats.Errors)
	require.Equal(t, 3, stats.Expired, "the compacted pass must advance past the failing page")
	for i := 2; i < 5; i++ {
		got, gerr := m.Get(ctx, fmt.Sprintf("seg-%d", i))
		require.NoError(t, gerr)
		require.Equal(t, logdom.ChunkExpired, got.State, i)
	}
}
