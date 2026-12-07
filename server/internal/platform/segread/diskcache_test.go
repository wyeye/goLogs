package segread

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
)

// countingDiskObserver records the disk L2 counters.
type countingDiskObserver struct {
	mu                       sync.Mutex
	hits, misses, diskErrors int
}

func (o *countingDiskObserver) OnDiskHit()  { o.mu.Lock(); o.hits++; o.mu.Unlock() }
func (o *countingDiskObserver) OnDiskMiss() { o.mu.Lock(); o.misses++; o.mu.Unlock() }
func (o *countingDiskObserver) OnDiskError() {
	o.mu.Lock()
	o.diskErrors++
	o.mu.Unlock()
}

func (o *countingDiskObserver) snapshot() (hits, misses, errs int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.hits, o.misses, o.diskErrors
}

// openTestDisk opens a disk L2 in a temporary directory.
func openTestDisk(t *testing.T, maxBytes int64, obs DiskObserver) *DiskCache {
	t.Helper()
	d, err := OpenDiskCache(DiskCacheConfig{
		Dir:      t.TempDir(),
		MaxBytes: maxBytes,
		Observer: obs,
	})
	require.NoError(t, err)
	return d
}

// footerBytes returns the exact footer+trailer bytes of a small test segment.
func footerBytes(t *testing.T, body []byte, footerLen int64) []byte {
	t.Helper()
	require.Positive(t, footerLen)
	start := int64(len(body)) - glseg.TrailerSize - footerLen
	require.GreaterOrEqual(t, start, int64(0))
	return body[start:]
}

// TestDiskCacheRoundTrip: Put/Get round-trips the exact footer bytes and the
// accounting follows.
func TestDiskCacheRoundTrip(t *testing.T) {
	dir := t.TempDir()
	obs := &countingDiskObserver{}
	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 1 << 20, Observer: obs})
	require.NoError(t, err)

	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 40)
	raw := footerBytes(t, body, footerLen)
	require.NoError(t, d.Put("seg-1", raw))
	require.Equal(t, 1, d.Len())
	require.Equal(t, int64(len(raw)), d.Bytes())

	got, ok := d.Get("seg-1", int64(len(body)), footerLen)
	require.True(t, ok)
	require.Equal(t, raw, got, "the disk L2 stores the exact footer+trailer bytes")
	hits, misses, errs := obs.snapshot()
	require.Equal(t, 1, hits)
	require.Zero(t, misses)
	require.Zero(t, errs)

	// A different footer length hint means the file describes another object
	// revision: it is dropped instead of served.
	_, ok = d.Get("seg-1", int64(len(body)), footerLen+1)
	require.False(t, ok)
	require.Zero(t, d.Len(), "a mismatched file is deleted")
	_, _, errs = obs.snapshot()
	require.Equal(t, 1, errs)

	// Delete and Reset are idempotent.
	d.Delete("seg-1")
	d.Delete("seg-1")
	d.Reset()
	require.Zero(t, d.Len())
}

// TestDiskCacheRejectsUnsafeAndOversized: the file name comes from the manifest, so
// a hostile id must never escape the directory, and a file bigger than the object
// or truncated is dropped.
func TestDiskCacheRejectsUnsafeAndOversized(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 1 << 20})
	require.NoError(t, err)
	err = d.Put("../../etc/passwd", make([]byte, 64))
	require.Error(t, err)
	_, ok := d.Get("../x", 0, 0)
	require.False(t, ok)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing may be written outside the cache directory")

	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	raw := footerBytes(t, body, footerLen)

	// A file larger than its object: a stale row of a rewritten object.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "big"), append(raw, raw...), 0o600))
	require.NoError(t, d.Trim()) // pick the foreign file up in the accounting
	d.mu.Lock()
	d.files["big"] = diskFile{size: int64(len(raw) * 2)}
	d.mu.Unlock()
	_, ok = d.Get("big", int64(len(raw)), 0)
	require.False(t, ok, "a file larger than its object is rejected")
	_, err = os.Stat(filepath.Join(dir, "big"))
	require.True(t, errors.Is(err, os.ErrNotExist), "and deleted")

	// A truncated file (shorter than a trailer) is rejected too.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "short"), []byte("x"), 0o600))
	d.mu.Lock()
	d.files["short"] = diskFile{size: 1}
	d.mu.Unlock()
	_, ok = d.Get("short", 0, 0)
	require.False(t, ok)
}

// TestDiskCacheCrashLeftovers: a half-written temporary file of an interrupted Put
// is never served and is removed when the cache is opened.
func TestDiskCacheCrashLeftovers(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".seg-x-123.tmp"), make([]byte, 100), 0o600))
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "seg-y"), footerBytes(t, body, footerLen), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "foreign file.txt"), []byte("hello"), 0o600))

	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 1 << 20})
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(dir, ".seg-x-123.tmp"))
	require.True(t, errors.Is(err, os.ErrNotExist), "the temporary file is removed")
	_, err = os.Stat(filepath.Join(dir, "foreign file.txt"))
	require.NoError(t, err, "foreign files are left alone")
	_, ok := d.Get("seg-y", 0, 0)
	require.True(t, ok, "a footer written by a previous run is reused")
	require.Equal(t, 1, d.Len(), "only our files are accounted")
}

// TestDiskCacheEvictionBounds: the directory is bounded by evicting the least
// recently modified files.
func TestDiskCacheEvictionBounds(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 300})
	require.NoError(t, err)
	now := time.Now()
	for i, id := range []string{"seg-a", "seg-b", "seg-c", "seg-d"} {
		require.NoError(t, d.Put(id, make([]byte, 100)))
		p := filepath.Join(dir, id)
		require.NoError(t, os.Chtimes(p, now.Add(time.Duration(i)*time.Minute), now.Add(time.Duration(i)*time.Minute)))
	}
	d.mu.Lock()
	d.files["seg-a"] = diskFile{size: 100, at: now}
	d.files["seg-b"] = diskFile{size: 100, at: now.Add(time.Minute)}
	d.files["seg-c"] = diskFile{size: 100, at: now.Add(2 * time.Minute)}
	d.files["seg-d"] = diskFile{size: 100, at: now.Add(3 * time.Minute)}
	d.bytes = 400
	d.mu.Unlock()
	require.NoError(t, d.Trim())
	require.LessOrEqual(t, d.Bytes(), int64(300))
	_, err = os.Stat(filepath.Join(dir, "seg-d"))
	require.NoError(t, err, "the most recently modified file survives")
	require.Less(t, d.Len(), 4, "the oldest files are evicted")
}

// TestDiskCacheDisabled: a nil *DiskCache is a no-op, and OpenDiskCache rejects an
// empty directory.
func TestDiskCacheDisabled(t *testing.T) {
	var d *DiskCache
	_, ok := d.Get("x", 0, 0)
	require.False(t, ok)
	require.NoError(t, d.Put("x", make([]byte, 32)))
	d.Delete("x")
	d.Reset()
	require.NoError(t, d.Trim())
	require.NoError(t, d.Run(t.Context()))
	require.Zero(t, d.Bytes())
	require.Zero(t, d.MaxBytes())
	_, err := OpenDiskCache(DiskCacheConfig{Dir: "  "})
	require.Error(t, err)
}

// TestFooterCacheDiskL2Hit: a footer persisted by an earlier process is served
// from disk without a single object GET, and the memory cache is still populated.
func TestFooterCacheDiskL2Hit(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 60)
	key := "logs/svc-footer/disk.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024))
	reduceTail(t, 1024)

	dir := t.TempDir()
	obs := &countingDiskObserver{}
	disk, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 1 << 20, Observer: obs})
	require.NoError(t, err)

	// First process: reads from the object store and persists the bytes.
	first := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, Disk: disk})
	f1, cached, err := first.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached)
	require.NotNil(t, f1)
	gets := st.getCount()
	require.Positive(t, gets)
	require.Equal(t, 1, disk.Len())

	// Restart: a new in-memory cache over the same directory.
	second := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, Disk: disk})
	f2, cached, err := second.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached)
	require.Equal(t, f1.Meta.SegmentID, f2.Meta.SegmentID)
	require.Equal(t, gets, st.getCount(), "a disk L2 hit issues no object GET")
	require.Equal(t, f1.FooterLen(), f2.FooterLen())
	_, hits, _ := obs.snapshot()
	require.GreaterOrEqual(t, hits, 1)

	// A corrupt file is deleted and the load falls back to the object store.
	p := filepath.Join(dir, "seg1")
	raw, err := os.ReadFile(p)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 0xff // corrupt the trailer magic / CRC region
	require.NoError(t, os.WriteFile(p, raw, 0o600))
	third := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, Disk: disk})
	_, _, err = third.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err, "a corrupt disk file must never fail a query")
	require.Greater(t, st.getCount(), gets, "the load fell back to the object store")
}

// TestFooterCacheDiskFailureNeverFailsLoad: a broken disk layer (directory removed
// under it) is transparent for queries.
func TestFooterCacheDiskFailureNeverFailsLoad(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(dir))

	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 40)
	key := "logs/svc-footer/broken.glseg"
	size := putSegment(t, st, key, body)

	c := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, Disk: d})
	_, _, err = c.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err, "write failures of the disk L2 never fail a load")
	_, _, err = c.Load(t.Context(), st, key, "seg2", size, footerLen)
	require.NoError(t, err)
}

// TestDiskCacheRunStopsOnCancel: the background trim loop stops with its context.
func TestDiskCacheRunStopsOnCancel(t *testing.T) {
	d := openTestDisk(t, 1<<20, nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("the disk trim loop did not stop on cancellation")
	}
}

// TestDiskCacheWriteIsAtomic: a reader never observes a partially written file
// (the rename is atomic, and the temporary name is invisible to Get).
func TestDiskCacheWriteIsAtomic(t *testing.T) {
	d := openTestDisk(t, 1<<20, nil)
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 40)
	raw := footerBytes(t, body, footerLen)
	require.NoError(t, d.Put("seg-atomic", raw))
	got, ok := d.Get("seg-atomic", int64(len(body)), footerLen)
	require.True(t, ok)
	require.Equal(t, raw, got)
	entries, err := os.ReadDir(d.Dir())
	require.NoError(t, err)
	for _, e := range entries {
		require.NotContains(t, e.Name(), ".tmp", "no temporary file is left behind")
	}
}

// TestFooterCacheObjectReaderStillWorksWithDisk keeps the F1 contract honest: the
// disk L2 is only a shortcut in front of the same object reads.
func TestDiskCacheThenObjectStoreSameFooter(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 50)
	key := "logs/svc-footer/same.glseg"
	size := putSegment(t, st, key, body)
	d := openTestDisk(t, 1<<20, nil)

	withDisk := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, Disk: d})
	f1, _, err := withDisk.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	plain := NewFooterCache(8)
	f2, _, err := plain.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.Equal(t, f2.Meta, f1.Meta)
	require.Equal(t, f2.FooterLen(), f1.FooterLen())
	require.Equal(t, f2.AllBlocks(), f1.AllBlocks())
}

// TestDiskCacheEvictionFailureDoesNotDeadlock: a file that cannot be removed during
// the eviction pass is counted (and logged once) without deadlocking on the cache
// mutex, and the pass still removes the rest.
func TestDiskCacheEvictionFailureDoesNotDeadlock(t *testing.T) {
	dir := t.TempDir()
	obs := &countingDiskObserver{}
	d, err := OpenDiskCache(DiskCacheConfig{Dir: dir, MaxBytes: 250, Observer: obs})
	require.NoError(t, err)
	// A directory named like a segment id: os.Remove fails on a non-empty directory.
	stuck := filepath.Join(dir, "seg-stuck")
	require.NoError(t, os.MkdirAll(filepath.Join(stuck, "child"), 0o700))
	now := time.Now()
	for i, id := range []string{"seg-b", "seg-c", "seg-d"} {
		require.NoError(t, d.Put(id, make([]byte, 100)))
		p := filepath.Join(dir, id)
		require.NoError(t, os.Chtimes(p, now.Add(time.Duration(i)*time.Minute), now.Add(time.Duration(i)*time.Minute)))
	}
	// Account the unremovable directory as the oldest entry, so the eviction pass
	// picks it first (a rescan would skip it: it is not a regular file).
	d.mu.Lock()
	d.files["seg-stuck"] = diskFile{size: 100, at: now.Add(-time.Hour)}
	d.bytes += 100
	d.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		d.mu.Lock()
		d.evictLocked()
		d.mu.Unlock()
		done <- nil
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("eviction deadlocked on an unremovable file")
	}
	_, _, errs := obs.snapshot()
	require.Positive(t, errs, "the failed removal is counted")
	require.LessOrEqual(t, d.Bytes(), int64(250))
	_, err = os.Stat(filepath.Join(dir, "seg-d"))
	require.NoError(t, err, "the removable files are still evicted around it")
	// The last Trim reconciles the accounting with the directory (the directory is
	// dropped from it), so a later pass does not retry it forever.
	require.NoError(t, d.Trim())
}
