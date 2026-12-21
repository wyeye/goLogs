package objstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Layout of a Local store below its root directory.
const (
	// localDataDir holds the objects, one file per key.
	localDataDir = "data"
	// localMetaDir holds the metadata sidecar of every object.
	localMetaDir = "meta"
	// localTmpDir stages an upload before it is renamed into place.
	localTmpDir = "tmp"
	// localMetaExt is the suffix of a metadata sidecar.
	localMetaExt = ".json"
	// localDirPerm is the mode of every directory the store creates.
	localDirPerm = 0o700
	// localFilePerm is the mode of the object and sidecar files.
	localFilePerm = 0o600
	// localTmpMaxAge is the age beyond which a file left in the staging
	// directory is considered crash residue. NewLocal removes only files older
	// than this, so a process that starts while another one shares the
	// directory does not delete an upload that is still in flight.
	localTmpMaxAge = time.Hour
	// localLockStripes is the number of mutexes that serialize the writers per
	// key. Reads are lock-free: an object is published with an atomic rename.
	localLockStripes = 64
)

// Local is a Store backed by a directory of the local filesystem. It is meant
// for single-node deployments (development, small on-premises installs) and for
// tests that want real files instead of the in-memory store.
//
// Layout below dir:
//
//	dir/data/<key>       the object bytes
//	dir/meta/<key>.json  the user metadata (x-amz-meta-* equivalent)
//	dir/tmp/             staging area; renamed into place on success
//
// Writes are atomic (staging file + rename), reads are lock-free, and
// concurrent writers of the same key are serialized. Object keys must be
// relative slash-separated paths without empty, "." or ".." segments, so a key
// can never escape the store directory.
//
// The store is NOT safe for several processes on a network file system: the
// rename/metadata ordering relies on POSIX rename semantics and on a local
// mutex. A shared file system is only acceptable when every object key is
// written by exactly one process (docs/operations.md §2.3).
//
// Unlike S3, a key cannot be both an object and the directory prefix of another
// object ("a/b" as an object and as the parent of "a/b/c"): the file system
// has no such overloading. goLogs keys are all leaves, so this does not matter
// in practice.
type Local struct {
	root    string
	dataDir string
	metaDir string
	tmpDir  string
	locks   [localLockStripes]sync.Mutex
}

// localMetaFile is the JSON document of a metadata sidecar. It is a struct (and
// not a bare map) so later versions can add fields without losing the ability to
// read the files written today.
type localMetaFile struct {
	// Meta is the user metadata with lower-cased keys (S3 semantics).
	Meta map[string]string `json:"meta"`
}

// NewLocal opens (creating it when missing) the local store rooted at dir and
// removes the staging files a previous crash left behind.
func NewLocal(dir string) (*Local, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("objstore: local store directory is required")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("objstore: local store directory %q: %w", dir, err)
	}
	l := &Local{
		root:    root,
		dataDir: filepath.Join(root, localDataDir),
		metaDir: filepath.Join(root, localMetaDir),
		tmpDir:  filepath.Join(root, localTmpDir),
	}
	for _, dir := range []string{l.root, l.dataDir, l.metaDir, l.tmpDir} {
		if err := ensureLocalDir(dir); err != nil {
			return nil, fmt.Errorf("objstore: local store directory %q: %w", dir, err)
		}
	}
	if err := l.cleanupStaging(); err != nil {
		return nil, err
	}
	return l, nil
}

// Root returns the absolute root directory of the store.
func (l *Local) Root() string { return l.root }

// ensureLocalDir creates dir (and parents) with 0700 and tightens an existing
// directory left by an older release.
func ensureLocalDir(dir string) error {
	if err := os.MkdirAll(dir, localDirPerm); err != nil {
		return err
	}
	return os.Chmod(dir, localDirPerm)
}

// cleanupStaging removes the staging files of a previous (crashed) process.
func (l *Local) cleanupStaging() error {
	entries, err := os.ReadDir(l.tmpDir)
	if err != nil {
		return fmt.Errorf("objstore: local store: read staging directory: %w", err)
	}
	cutoff := time.Now().Add(-localTmpMaxAge)
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return fmt.Errorf("objstore: local store: inspect staging file %q: %w", entry.Name(), err)
		}
		if !info.ModTime().Before(cutoff) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(l.tmpDir, entry.Name())); err != nil {
			return fmt.Errorf("objstore: local store: remove stale staging file %q: %w", entry.Name(), err)
		}
	}
	return nil
}

// validateKey rejects keys the store cannot map to a path below data/ without
// risking a path traversal.
func validateKey(key string) error {
	if key == "" {
		return errors.New("objstore: empty object key")
	}
	if strings.ContainsRune(key, 0) {
		return fmt.Errorf("objstore: object key %q contains a NUL byte", key)
	}
	if strings.Contains(key, `\`) {
		return fmt.Errorf("objstore: object key %q contains a backslash", key)
	}
	if strings.HasPrefix(key, "/") {
		return fmt.Errorf("objstore: object key %q must be relative (no leading '/')", key)
	}
	for _, seg := range strings.Split(key, "/") {
		switch seg {
		case "":
			return fmt.Errorf("objstore: object key %q contains an empty path segment", key)
		case ".":
			return fmt.Errorf("objstore: object key %q contains a '.' path segment", key)
		case "..":
			return fmt.Errorf("objstore: object key %q contains a '..' path segment", key)
		}
	}
	return nil
}

// dataPath maps key to its object file.
func (l *Local) dataPath(key string) string {
	return filepath.Join(l.dataDir, filepath.FromSlash(key))
}

// metaPath maps key to its metadata sidecar.
func (l *Local) metaPath(key string) string {
	return filepath.Join(l.metaDir, filepath.FromSlash(key)) + localMetaExt
}

// keyLock returns the mutex that serializes the writers of key.
func (l *Local) keyLock(key string) *sync.Mutex {
	var h uint32 = 2166136261 // FNV-1a, inlined to keep the package import-free
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return &l.locks[h%localLockStripes]
}

// Put stores an object of exactly size bytes and its metadata.
func (l *Local) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePutArgs(key, body, size); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}
	mu := l.keyLock(key)
	mu.Lock()
	defer mu.Unlock()

	// 1. Stage the body and fsync it, so a crash after the rename cannot leave a
	// truncated object behind.
	tmp, err := os.CreateTemp(l.tmpDir, "put-*")
	if err != nil {
		return fmt.Errorf("objstore: put %q: create staging file: %w", key, err)
	}
	tmpName := tmp.Name()
	discard := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	n, err := io.CopyN(tmp, contextReader{ctx: ctx, r: body}, size)
	if err != nil {
		discard()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("objstore: put %q: body is shorter than the declared size %d", key, size)
		}
		return fmt.Errorf("objstore: put %q: read body: %w", key, err)
	}
	if n != size {
		discard()
		return fmt.Errorf("objstore: put %q: body yielded %d of %d bytes", key, n, size)
	}
	if err := tmp.Sync(); err != nil {
		discard()
		return fmt.Errorf("objstore: put %q: fsync staging file: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: close staging file: %w", key, err)
	}
	if err := os.Chmod(tmpName, localFilePerm); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: chmod staging file: %w", key, err)
	}

	// 2. Publish the object first with an atomic rename, then make the directory
	// entry durable (best effort: not every file system supports fsync on a
	// directory). Publishing data before metadata means a crash can leave new
	// object bytes with the old (or no) sidecar, never a new sidecar pointing at
	// old data.
	dataPath := l.dataPath(key)
	if err := ensureLocalDir(filepath.Dir(dataPath)); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: create object directory: %w", key, err)
	}
	if err := os.Rename(tmpName, dataPath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: publish object: %w", key, err)
	}
	fsyncDir(filepath.Dir(dataPath))

	// 3. Atomically publish the metadata sidecar (staged in tmp/ and renamed).
	if err := l.writeMeta(key, meta); err != nil {
		return err
	}
	return nil
}

// writeMeta replaces the metadata sidecar of key. The sidecar is staged in
// tmp/ and renamed into place, so an overwrite is atomic as well.
func (l *Local) writeMeta(key string, meta map[string]string) error {
	data, err := json.Marshal(localMetaFile{Meta: normalizeMeta(meta)})
	if err != nil {
		return fmt.Errorf("objstore: put %q: encode metadata: %w", key, err)
	}
	tmp, err := os.CreateTemp(l.tmpDir, "meta-*")
	if err != nil {
		return fmt.Errorf("objstore: put %q: create metadata staging file: %w", key, err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: write metadata: %w", key, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: fsync metadata: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: close metadata: %w", key, err)
	}
	if err := os.Chmod(tmpName, localFilePerm); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: chmod metadata: %w", key, err)
	}
	metaPath := l.metaPath(key)
	if err := ensureLocalDir(filepath.Dir(metaPath)); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: create metadata directory: %w", key, err)
	}
	if err := os.Rename(tmpName, metaPath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objstore: put %q: publish metadata: %w", key, err)
	}
	fsyncDir(filepath.Dir(metaPath))
	return nil
}

// readMeta returns a copy of the stored user metadata (nil when the object has
// no sidecar).
func (l *Local) readMeta(key string) (map[string]string, error) {
	data, err := os.ReadFile(l.metaPath(key))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read metadata: %w", err)
	}
	var doc localMetaFile
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("decode metadata: %w", err)
	}
	return copyMeta(doc.Meta), nil
}

// Head returns the object metadata.
func (l *Local) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	if key == "" {
		return ObjectInfo{}, errors.New("objstore: empty object key")
	}
	if err := validateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	fi, err := os.Stat(l.dataPath(key))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, ErrNotFound)
		}
		return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, err)
	}
	if fi.IsDir() {
		return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, ErrNotFound)
	}
	meta, err := l.readMeta(key)
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, err)
	}
	return ObjectInfo{Key: key, Size: fi.Size(), ModTime: fi.ModTime().UTC(), Meta: meta}, nil
}

// GetRange returns a reader over the requested byte range. The range semantics
// are those of Memory and S3: a length of zero or an offset at or past the end
// of the object yields an empty reader, a negative length reads to the end, and
// a range that starts inside the object and ends past its end is truncated.
func (l *Local) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateRangeArgs(key, off, length); err != nil {
		return nil, err
	}
	if err := validateKey(key); err != nil {
		return nil, err
	}
	f, err := os.Open(l.dataPath(key))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("objstore: get %q: %w", key, ErrNotFound)
		}
		return nil, fmt.Errorf("objstore: get %q: %w", key, err)
	}
	// Stat the open file, not the path: a concurrent overwrite must not make the
	// reported size disagree with the bytes this handle reads.
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("objstore: get %q: %w", key, err)
	}
	if fi.IsDir() {
		_ = f.Close()
		return nil, fmt.Errorf("objstore: get %q: %w", key, ErrNotFound)
	}
	size := fi.Size()
	if off >= size || length == 0 {
		_ = f.Close()
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := size
	if length > 0 && off+length < end {
		end = off + length
	}
	return &localRangeReader{section: io.NewSectionReader(f, off, end-off), file: f}, nil
}

// localRangeReader reads a section of an open object file.
type localRangeReader struct {
	section *io.SectionReader
	file    *os.File
}

// Read implements io.Reader.
func (r *localRangeReader) Read(p []byte) (int, error) { return r.section.Read(p) }

// Close closes the underlying file.
func (r *localRangeReader) Close() error { return r.file.Close() }

// Delete removes the object and its metadata. Deleting a missing key is a
// no-op; directories that became empty are removed as well (the data/ and
// meta/ roots are never removed).
func (l *Local) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == "" {
		return errors.New("objstore: empty object key")
	}
	if err := validateKey(key); err != nil {
		return err
	}
	mu := l.keyLock(key)
	mu.Lock()
	defer mu.Unlock()

	dataPath := l.dataPath(key)
	if err := os.Remove(dataPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("objstore: delete %q: %w", key, err)
	}
	metaPath := l.metaPath(key)
	if err := os.Remove(metaPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("objstore: delete %q: remove metadata: %w", key, err)
	}
	fsyncDir(filepath.Dir(dataPath))
	l.pruneEmptyDirs(l.dataDir, filepath.Dir(dataPath))
	l.pruneEmptyDirs(l.metaDir, filepath.Dir(metaPath))
	return nil
}

// pruneEmptyDirs removes dir and its parents while they are empty, stopping at
// root (a data/ or meta/ root is never removed).
func (l *Local) pruneEmptyDirs(root, dir string) {
	for {
		dir = filepath.Clean(dir)
		if dir == filepath.Clean(root) || len(dir) <= len(filepath.Clean(root)) {
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) > 0 {
			return
		}
		if err := os.Remove(dir); err != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

// List calls fn for every object whose key starts with prefix, in lexicographic
// key order. Only the keys are collected/sorted in memory; stat and metadata are
// loaded one object at a time right before its callback, which keeps the peak
// memory small even for a bucket with a very large number of objects.
func (l *Local) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if fn == nil {
		return errors.New("objstore: nil list callback")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	keys, err := l.collectKeys(ctx, prefix)
	if err != nil {
		return err
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		fi, err := os.Stat(l.dataPath(key))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue // deleted between the walk and the callback
			}
			return fmt.Errorf("objstore: list %q: stat %q: %w", prefix, key, err)
		}
		if fi.IsDir() {
			continue
		}
		meta, err := l.readMeta(key)
		if err != nil {
			return fmt.Errorf("objstore: list %q: %s: %w", prefix, key, err)
		}
		info := ObjectInfo{Key: key, Size: fi.Size(), ModTime: fi.ModTime().UTC(), Meta: meta}
		if err := fn(info); err != nil {
			return err
		}
	}
	return nil
}

// collectKeys walks the data directory and returns the keys under prefix.
// Direct sub-trees that cannot contain a match are pruned, so a listing of one
// prefix does not read the whole store.
func (l *Local) collectKeys(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	err := filepath.WalkDir(l.dataDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if path == l.dataDir && errors.Is(walkErr, fs.ErrNotExist) {
				return nil // an empty store
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(l.dataDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		key := filepath.ToSlash(rel)
		if entry.IsDir() {
			dirPrefix := key + "/"
			if !strings.HasPrefix(dirPrefix, prefix) && !strings.HasPrefix(prefix, dirPrefix) {
				return filepath.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if !strings.HasPrefix(key, prefix) {
			return nil
		}
		keys = append(keys, key)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("objstore: list %q: %w", prefix, err)
	}
	return keys, nil
}

// fsyncDir makes a directory entry durable. It is best effort: some file systems
// do not support fsync on a directory, and the rename is already atomic.
func fsyncDir(dir string) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	_ = f.Sync()
}

// contextReader aborts a long body read as soon as ctx is cancelled.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

// Read implements io.Reader.
func (c contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
