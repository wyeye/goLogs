// Package objstore abstracts the S3-compatible object store that holds glseg
// segments (docs/storage.md §5, docs/glseg.md §2).
//
// The interface is deliberately small: the Chunker puts and verifies objects,
// Query reads single objects (mostly with range requests), GC/Retention list
// and delete objects. Three implementations are provided:
//
//   - [S3], the production implementation backed by github.com/minio/minio-go.
//   - [Local], a single-node implementation on the local file system.
//   - [Memory], a thread-safe in-memory implementation for unit tests.
package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// ErrNotFound is returned (wrapped) when the requested object does not exist.
var ErrNotFound = errors.New("objstore: not found")

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	// Key is the full object key, e.g. "logs/order-svc/dt=2025-01-01/hh=03/ab12.glseg".
	Key string
	// Size is the object size in bytes.
	Size int64
	// ModTime is the last modification time reported by the store.
	ModTime time.Time
	// Meta is the user metadata (x-amz-meta-* headers, keys lower-cased).
	// It is a copy owned by the caller.
	Meta map[string]string
}

// Store is an S3-compatible object store scoped to a single bucket.
type Store interface {
	// Put uploads an object. size must be exact and non-negative; body must
	// yield exactly size bytes. meta entries are stored as x-amz-meta-<key>.
	Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error
	// Head returns the object metadata, or ErrNotFound.
	Head(ctx context.Context, key string) (ObjectInfo, error)
	// GetRange returns a reader over [off, off+length). A negative length
	// means "until the end of the object"; a length of zero yields an empty
	// reader. Reading past the end returns the bytes that exist (and no error,
	// unless off itself is at or beyond the end). A missing object yields
	// ErrNotFound, possibly on the first Read.
	GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error)
	// Delete removes an object. It is idempotent: deleting a missing key
	// returns nil.
	Delete(ctx context.Context, key string) error
	// List calls fn for every object whose key starts with prefix, in
	// lexicographic key order, following continuation pages. Listing stops and
	// returns fn's error when fn fails.
	List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error
}

// ReadRangeBytes reads a byte range into memory. It is a convenience wrapper
// around Store.GetRange for small reads such as glseg footers and block headers.
func ReadRangeBytes(ctx context.Context, st Store, key string, off, length int64) ([]byte, error) {
	rc, err := st.GetRange(ctx, key, off, length)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("objstore: read %q: %w", key, err)
	}
	return data, nil
}

// validatePutArgs checks the arguments shared by all Store implementations.
func validatePutArgs(key string, body io.Reader, size int64) error {
	if key == "" {
		return errors.New("objstore: empty object key")
	}
	if body == nil {
		return errors.New("objstore: nil body")
	}
	if size < 0 {
		return fmt.Errorf("objstore: negative size %d for %q", size, key)
	}
	return nil
}

// validateRangeArgs checks GetRange arguments shared by all implementations.
func validateRangeArgs(key string, off, length int64) error {
	if key == "" {
		return errors.New("objstore: empty object key")
	}
	if off < 0 {
		return fmt.Errorf("objstore: negative offset %d for %q", off, key)
	}
	return nil
}

// normalizeMeta lower-cases metadata keys so that implementations behave the
// same way as S3, which stores user metadata keys case-insensitively.
func normalizeMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		out[strings.ToLower(k)] = v
	}
	return out
}

// copyMeta returns a copy of meta (nil stays nil).
func copyMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		out[k] = v
	}
	return out
}
