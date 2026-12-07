package segread

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
)

// DefaultDiskCacheBytes is the default budget of the optional on-disk footer L2
// (query.footer_disk_cache_bytes).
const DefaultDiskCacheBytes = int64(2) << 30

// DefaultDiskTrimInterval is how often the disk L2 reconciles its accounting with
// the directory and evicts the least recently used files.
const DefaultDiskTrimInterval = 5 * time.Minute

// diskWarnInterval rate-limits the "disk cache is broken" warning to one line per
// minute (docs/perf-design.md §2 F2: disk failures never fail a query and must not
// flood the log).
const diskWarnInterval = time.Minute

// diskKeepRatio is the fraction of the budget the eviction pass keeps after it
// ran, so a Put does not trigger a full sort on every following write.
const diskKeepRatio = 0.9

// diskIDPattern restricts the file names of the disk L2 to the segment-id
// alphabet: the id comes from the manifest, so a hostile row must not be able to
// escape the cache directory.
var diskIDPattern = regexp.MustCompile(`^[0-9A-Za-z._-]{1,64}$`)

// DiskObserver receives the disk L2 counters
// (golog_footer_disk_{hits,misses,errors}_total). Implementations must be safe
// for concurrent use.
type DiskObserver interface {
	// OnDiskHit reports one footer served from the disk L2.
	OnDiskHit()
	// OnDiskMiss reports one lookup that found no usable file.
	OnDiskMiss()
	// OnDiskError reports one disk L2 failure (write, read, corrupt file).
	OnDiskError()
}

// DiskCache is the optional on-disk L2 of the footer cache
// (query.footer_disk_cache_dir; docs/perf-design.md §2 F2).
//
// Segments are immutable, so one file per segment id holds the exact footer+trailer
// bytes that were read from the object (footer_len + 16 bytes). A memory miss
// therefore serves the footer after a process restart without touching S3, and
// the trailer CRC plus the footer length are re-validated on every read
// (glseg.ParseFooterBytes). Corrupt, truncated, oversized or mismatched files are
// deleted and fall through to the object store; no disk failure ever fails a query.
//
// Writes are atomic (temporary file + rename) so a crash leaves no half-written
// footer behind; leftover temporary files are removed when the cache is opened.
// The total size is bounded (eviction is LRU by file mtime: some eviction order,
// not the exact access order, is enough for a restart cache).
//
// The zero value is not usable; use OpenDiskCache. A nil *DiskCache is valid and
// disables the layer.
type DiskCache struct {
	dir      string
	maxBytes int64
	now      func() time.Time
	obs      DiskObserver
	log      *slog.Logger

	mu       sync.Mutex
	files    map[string]diskFile
	bytes    int64
	lastWarn time.Time
}

// diskFile is the accounting record of one cached footer.
type diskFile struct {
	size int64
	at   time.Time // file mtime, the eviction order
}

// DiskCacheConfig configures OpenDiskCache.
type DiskCacheConfig struct {
	// Dir is the cache directory (created when missing). Required.
	Dir string
	// MaxBytes bounds the total size of the directory (default
	// DefaultDiskCacheBytes).
	MaxBytes int64
	// Clock supplies timestamps (default time.Now); it exists for tests.
	Clock func() time.Time
	// Observer receives the hit/miss/error counters (optional).
	Observer DiskObserver
	// Logger receives the rate-limited warnings (default slog.Default).
	Logger *slog.Logger
}

// OpenDiskCache opens (and creates) the disk L2, scans it, removes leftover
// temporary files and evicts the least recently used files down to MaxBytes.
func OpenDiskCache(cfg DiskCacheConfig) (*DiskCache, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("segread: disk cache directory is empty")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultDiskCacheBytes
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("segread: create disk cache directory %q: %w", cfg.Dir, err)
	}
	d := &DiskCache{
		dir:      cfg.Dir,
		maxBytes: cfg.MaxBytes,
		now:      cfg.Clock,
		obs:      cfg.Observer,
		log:      cfg.Logger,
		files:    make(map[string]diskFile, 64),
	}
	if err := d.scan(); err != nil {
		return nil, err
	}
	d.evictLocked()
	return d, nil
}

// Dir returns the cache directory.
func (d *DiskCache) Dir() string {
	if d == nil {
		return ""
	}
	return d.dir
}

// MaxBytes returns the configured budget.
func (d *DiskCache) MaxBytes() int64 {
	if d == nil {
		return 0
	}
	return d.maxBytes
}

// Len returns the number of cached footers.
func (d *DiskCache) Len() int {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.files)
}

// Bytes returns the total size of the cached footers.
func (d *DiskCache) Bytes() int64 {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.bytes
}

// path returns the file of one segment id, or "" when the id is not a safe file
// name (a hostile manifest row must not escape the directory).
func (d *DiskCache) path(id string) string {
	if d == nil || !diskIDPattern.MatchString(id) {
		return ""
	}
	return filepath.Join(d.dir, id)
}

// Get returns the persisted footer+trailer bytes of the segment id. The caller
// validates them (trailer CRC, footer length) and deletes the file when they do
// not parse. size/footerLen are the manifest hints: footerLen > 0 additionally
// requires the file to describe the recorded footer length, so a stale row of a
// rewritten object falls through instead of serving the wrong footer.
func (d *DiskCache) Get(id string, size, footerLen int64) ([]byte, bool) {
	if d == nil {
		return nil, false
	}
	p := d.path(id)
	if p == "" {
		d.observeMiss()
		return nil, false
	}
	d.mu.Lock()
	_, known := d.files[id]
	d.mu.Unlock()
	if !known {
		d.observeMiss()
		return nil, false
	}
	f, err := os.Open(p)
	if err != nil {
		d.mu.Lock()
		delete(d.files, id)
		d.mu.Unlock()
		if errors.Is(err, os.ErrNotExist) {
			d.observeMiss()
		} else {
			d.reportError("open %s: %v", id, err)
		}
		return nil, false
	}
	// Bound the read: a hostile or corrupted file must never be read into memory
	// past the largest legal footer (plus the 16-byte trailer).
	limit := glseg.MaxFooterBytes() + 32
	data, rerr := io.ReadAll(io.LimitReader(f, limit))
	cerr := f.Close()
	switch {
	case rerr != nil:
		d.reportError("read %s: %v", id, rerr)
		d.Delete(id)
		return nil, false
	case cerr != nil:
		d.reportError("close %s: %v", id, cerr)
	}
	if int64(len(data)) >= limit {
		d.reportError("file %s exceeds the footer bound", id)
		d.Delete(id)
		return nil, false
	}
	if size > 0 && int64(len(data)) > size {
		d.reportError("file %s is larger than its object (%d > %d)", id, len(data), size)
		d.Delete(id)
		return nil, false
	}
	if footerLen > 0 {
		// Cheap mismatch check before the caller parses: the trailer's footer_len
		// must be the recorded one.
		if got := int64(len(data)) - glseg.TrailerSize; got != footerLen {
			d.reportError("file %s holds %d footer bytes, manifest says %d", id, got, footerLen)
			d.Delete(id)
			return nil, false
		}
	}
	if len(data) < glseg.TrailerSize+4 {
		d.reportError("file %s is truncated (%d bytes)", id, len(data))
		d.Delete(id)
		return nil, false
	}
	if d.obs != nil {
		d.obs.OnDiskHit()
	}
	return data, true
}

// Put persists the exact footer+trailer bytes of the segment id atomically
// (temporary file + rename) and evicts the least recently used files when the
// budget is exceeded. An error only disables this entry for the restart cache; it
// is logged (rate limited) and never returned to a query.
func (d *DiskCache) Put(id string, data []byte) error {
	if d == nil {
		return nil
	}
	p := d.path(id)
	if p == "" {
		return fmt.Errorf("segread: segment id %q is not a safe disk cache name", id)
	}
	if len(data) < glseg.TrailerSize+4 || int64(len(data)) > glseg.MaxFooterBytes()+glseg.TrailerSize {
		return fmt.Errorf("segread: refusing to persist %d footer bytes of %q", len(data), id)
	}
	tmp, err := os.CreateTemp(d.dir, "."+id+"-*.tmp")
	if err != nil {
		d.reportError("create temp file for %s: %v", id, err)
		return err
	}
	tmpName := tmp.Name()
	_, werr := tmp.Write(data)
	serr := tmp.Sync()
	cerr := tmp.Close()
	if werr == nil {
		werr = serr
	}
	if werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Rename(tmpName, p)
	}
	if werr != nil {
		_ = os.Remove(tmpName)
		d.reportError("write %s: %v", id, werr)
		return werr
	}
	mtime := d.now()
	if st, err := os.Stat(p); err == nil {
		mtime = st.ModTime()
	}
	d.mu.Lock()
	if old, ok := d.files[id]; ok {
		d.bytes -= old.size
	}
	d.files[id] = diskFile{size: int64(len(data)), at: mtime}
	d.bytes += int64(len(data))
	d.evictLocked()
	d.mu.Unlock()
	return nil
}

// Delete removes the cached footer of id (idempotent).
func (d *DiskCache) Delete(id string) {
	if d == nil {
		return
	}
	if p := d.path(id); p != "" {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			d.reportError("remove %s: %v", id, err)
		}
	}
	d.mu.Lock()
	if old, ok := d.files[id]; ok {
		d.bytes -= old.size
		delete(d.files, id)
	}
	d.mu.Unlock()
}

// Reset removes every file and zeroes the accounting.
func (d *DiskCache) Reset() {
	if d == nil {
		return
	}
	d.mu.Lock()
	ids := make([]string, 0, len(d.files))
	for id := range d.files {
		ids = append(ids, id)
	}
	d.files = make(map[string]diskFile, 64)
	d.bytes = 0
	d.mu.Unlock()
	for _, id := range ids {
		if p := d.path(id); p != "" {
			_ = os.Remove(p)
		}
	}
}

// scan reconciles the in-memory accounting with the directory and removes
// leftover temporary files of interrupted writes.
func (d *DiskCache) scan() error {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return fmt.Errorf("segread: scan disk cache %q: %w", d.dir, err)
	}
	files := make(map[string]diskFile, len(entries))
	var total int64
	for _, e := range entries {
		name := e.Name()
		p := filepath.Join(d.dir, name)
		if strings.HasSuffix(name, ".tmp") {
			// Crash leftover of an interrupted Put: never served, drop it.
			_ = os.Remove(p)
			continue
		}
		if !diskIDPattern.MatchString(name) {
			continue // not ours; leave foreign files alone
		}
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		files[name] = diskFile{size: info.Size(), at: info.ModTime()}
		total += info.Size()
	}
	d.mu.Lock()
	d.files = files
	d.bytes = total
	d.mu.Unlock()
	return nil
}

// Trim reconciles the accounting with the directory, removes leftover temporary
// files and evicts the least recently used files until the budget holds.
func (d *DiskCache) Trim() error {
	if d == nil {
		return nil
	}
	if err := d.scan(); err != nil {
		d.reportError("%v", err)
		return err
	}
	d.mu.Lock()
	d.evictLocked()
	d.mu.Unlock()
	return nil
}

// Run trims the cache periodically until ctx is cancelled. It returns nil on
// cancellation so the server supervisor does not treat a shutdown as a failure.
func (d *DiskCache) Run(ctx context.Context) error {
	if d == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	t := time.NewTicker(DefaultDiskTrimInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			_ = d.Trim()
		}
	}
}

// evictLocked drops the least recently modified files until the total size is
// below diskKeepRatio of the budget (a single file larger than the whole budget
// is kept: it is still better than nothing and the next Put evicts it). d.mu must
// be held.
func (d *DiskCache) evictLocked() {
	if d.maxBytes <= 0 || d.bytes <= d.maxBytes {
		return
	}
	type victim struct {
		id   string
		size int64
		at   time.Time
	}
	victims := make([]victim, 0, len(d.files))
	for id, f := range d.files {
		victims = append(victims, victim{id: id, size: f.size, at: f.at})
	}
	sort.Slice(victims, func(i, j int) bool {
		if victims[i].at.Equal(victims[j].at) {
			return victims[i].id < victims[j].id
		}
		return victims[i].at.Before(victims[j].at)
	})
	target := int64(float64(d.maxBytes) * diskKeepRatio)
	for _, v := range victims {
		if d.bytes <= target {
			return
		}
		if p := filepath.Join(d.dir, v.id); diskIDPattern.MatchString(v.id) {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				// d.mu is held here: count and (rate-limited) log without taking it
				// again, otherwise the eviction pass would deadlock on itself.
				d.noteErrorLocked("evict %s: %v", v.id, err)
				continue
			}
			delete(d.files, v.id)
			d.bytes -= v.size
		}
	}
}

// observeMiss reports one miss to the observer.
func (d *DiskCache) observeMiss() {
	if d != nil && d.obs != nil {
		d.obs.OnDiskMiss()
	}
}

// reportError counts one disk failure and logs it at most once per minute.
func (d *DiskCache) reportError(format string, args ...any) {
	if d == nil {
		return
	}
	if d.obs != nil {
		d.obs.OnDiskError()
	}
	d.mu.Lock()
	warn := d.shouldWarnLocked()
	d.mu.Unlock()
	if warn {
		d.log.Warn("footer disk cache: "+fmt.Sprintf(format, args...), "dir", d.dir)
	}
}

// noteErrorLocked is reportError for a caller that already holds d.mu (the
// eviction pass): it only updates the rate limit, which keeps the accounting
// deadlock free.
func (d *DiskCache) noteErrorLocked(format string, args ...any) {
	if d == nil {
		return
	}
	if d.obs != nil {
		d.obs.OnDiskError()
	}
	if d.shouldWarnLocked() && d.log != nil {
		d.log.Warn("footer disk cache: "+fmt.Sprintf(format, args...), "dir", d.dir)
	}
}

// shouldWarnLocked reports whether the rate-limited warning may be emitted now and
// consumes the slot. d.mu must be held.
func (d *DiskCache) shouldWarnLocked() bool {
	now := d.now()
	if !d.lastWarn.IsZero() && now.Sub(d.lastWarn) < diskWarnInterval {
		return false
	}
	d.lastWarn = now
	return true
}
