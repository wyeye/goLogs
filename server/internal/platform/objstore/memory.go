package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// Memory is a thread-safe in-memory Store. It is meant for unit tests of
// packages that need an object store (Chunker, Query, GC, ...): it supports
// metadata, range reads and lexicographic listing just like S3.
//
// The zero value is not usable; call NewMemory.
type Memory struct {
	mu      sync.RWMutex
	objects map[string]*memObject
	now     func() time.Time
}

type memObject struct {
	data    []byte
	modTime time.Time
	meta    map[string]string
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{objects: make(map[string]*memObject), now: time.Now}
}

// Put stores a copy of the body's first size bytes.
func (m *Memory) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePutArgs(key, body, size); err != nil {
		return err
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(body, data); err != nil {
		return fmt.Errorf("objstore: put %q: read body: %w", key, err)
	}
	m.mu.Lock()
	m.objects[key] = &memObject{data: data, modTime: m.now().UTC(), meta: normalizeMeta(meta)}
	m.mu.Unlock()
	return nil
}

// Head returns the object metadata.
func (m *Memory) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	m.mu.RLock()
	obj, ok := m.objects[key]
	m.mu.RUnlock()
	if !ok {
		return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, ErrNotFound)
	}
	return ObjectInfo{Key: key, Size: int64(len(obj.data)), ModTime: obj.modTime, Meta: copyMeta(obj.meta)}, nil
}

// GetRange returns a reader over the requested byte range.
func (m *Memory) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateRangeArgs(key, off, length); err != nil {
		return nil, err
	}
	m.mu.RLock()
	obj, ok := m.objects[key]
	var data []byte
	if ok {
		data = obj.data
	}
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("objstore: get %q: %w", key, ErrNotFound)
	}
	size := int64(len(data))
	if off >= size || length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := size
	if length > 0 && off+length < end {
		end = off + length
	}
	out := make([]byte, end-off)
	copy(out, data[off:end])
	return io.NopCloser(bytes.NewReader(out)), nil
}

// Delete removes the object; deleting a missing key is a no-op.
func (m *Memory) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}

// List calls fn for every object whose key starts with prefix, sorted by key.
func (m *Memory) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if fn == nil {
		return errors.New("objstore: nil list callback")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	infos := make([]ObjectInfo, 0, len(m.objects))
	for key, obj := range m.objects {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		infos = append(infos, ObjectInfo{Key: key, Size: int64(len(obj.data)), ModTime: obj.modTime, Meta: copyMeta(obj.meta)})
	}
	m.mu.RUnlock()
	sort.Slice(infos, func(i, j int) bool { return infos[i].Key < infos[j].Key })
	for _, info := range infos {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(info); err != nil {
			return err
		}
	}
	return nil
}

// SetClock overrides the clock used for ModTime; it exists for deterministic
// tests of the store itself.
func (m *Memory) SetClock(now func() time.Time) {
	m.mu.Lock()
	m.now = now
	m.mu.Unlock()
}
