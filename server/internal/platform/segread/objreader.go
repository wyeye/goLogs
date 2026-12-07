// Package segread holds the storage-side mechanics shared by the cold-path
// readers of the Logging and Tracing contexts (docs/glseg.md §3.4): a
// glseg.RangeReader over one objstore object, an LRU cache of parsed segment
// footers, a bounded-concurrency limiter and the time-overlap planning that
// turns manifest candidates into ordered groups of block reads.
//
// It is a neutral platform package so that tracing/infrastructure/cold and
// logging/application/cold can share the machinery without importing each
// other (docs/architecture.md §5, §6). It contains no query semantics: the
// callers decide which blocks to read and how to merge the rows.
package segread

import (
	"context"
	"fmt"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// ObjectReader must remain a valid glseg.RangeReader.
var _ glseg.RangeReader = (*ObjectReader)(nil)

// ObjectReader adapts one object of an objstore.Store to glseg.RangeReader so
// the codec can perform its ranged footer and block reads
// (docs/glseg.md §3.4). Reads are validated against the size reported by the
// manifest: a short or out-of-bounds read is an error, never silent truncation.
//
// It is safe for concurrent use: all fields are immutable, and ReadFooter issues
// the header and the footer GET concurrently (glseg.RangeReader contract).
type ObjectReader struct {
	store objstore.Store
	key   string
	size  int64
}

// NewObjectReader returns a RangeReader over the object key of st. size is the
// object size in bytes, normally the manifest row's StoredBytes.
func NewObjectReader(st objstore.Store, key string, size int64) *ObjectReader {
	return &ObjectReader{store: st, key: key, size: size}
}

// Key returns the object key.
func (r *ObjectReader) Key() string { return r.key }

// Size implements glseg.RangeReader.
func (r *ObjectReader) Size() int64 { return r.size }

// ReadRange implements glseg.RangeReader. A negative length means "until the
// end of the object". Concurrent calls are safe.
func (r *ObjectReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	if off < 0 {
		return nil, fmt.Errorf("segread: negative range offset %d for %q", off, r.key)
	}
	if length < 0 {
		length = r.size - off
	}
	if off > r.size || length > r.size-off {
		return nil, fmt.Errorf("segread: range [%d,%d) outside object %q of %d bytes", off, off+length, r.key, r.size)
	}
	if length == 0 {
		return nil, nil
	}
	data, err := objstore.ReadRangeBytes(ctx, r.store, r.key, off, length)
	if err != nil {
		return nil, fmt.Errorf("segread: read %q [%d,%d): %w", r.key, off, off+length, err)
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("segread: short read of %q: got %d of %d bytes", r.key, len(data), length)
	}
	return data, nil
}
