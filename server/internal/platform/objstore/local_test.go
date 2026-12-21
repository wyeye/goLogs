package objstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newLocalStore returns a Local store in a fresh temporary directory.
func newLocalStore(t *testing.T) *Local {
	t.Helper()
	dir := t.TempDir()
	st, err := NewLocal(dir)
	require.NoError(t, err)
	return st
}

func TestLocalStore(t *testing.T) {
	runStoreSuite(t, newLocalStore(t))
}

func TestLocalRejectsEmptyDirectory(t *testing.T) {
	_, err := NewLocal("")
	require.Error(t, err)
	_, err = NewLocal("   ")
	require.Error(t, err)
}

// TestLocalPathTraversal makes sure a key can never escape the store directory.
func TestLocalPathTraversal(t *testing.T) {
	dir := t.TempDir()
	st, err := NewLocal(dir)
	require.NoError(t, err)
	ctx := t.Context()

	bad := []string{
		"",
		"/etc/passwd",
		"..",
		"../escape",
		"a/../../escape",
		"a/..",
		"a//b",
		"a/",
		"a/./b",
		"a\\b",
		"a\x00b",
	}
	for _, key := range bad {
		t.Run(fmt.Sprintf("%q", key), func(t *testing.T) {
			require.Error(t, st.Put(ctx, key, bytes.NewReader([]byte("x")), 1, nil), "Put must reject the key")
			_, err := st.Head(ctx, key)
			require.Error(t, err, "Head must reject the key")
			_, err = st.GetRange(ctx, key, 0, -1)
			require.Error(t, err, "GetRange must reject the key")
			require.Error(t, st.Delete(ctx, key), "Delete must reject the key")
		})
	}

	// Nothing may exist outside the store root: only the three sub-directories
	// of the store are there.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.ElementsMatch(t, []string{localDataDir, localMetaDir, localTmpDir}, names)
	require.NoFileExists(t, filepath.Join(filepath.Dir(dir), "escape"))
}

// TestLocalListLexicographicOrder covers the "a.b" vs "a/b" case: the file
// system order of the directories differs from the lexicographic key order.
func TestLocalListLexicographicOrder(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	// "a.b" is a file next to the directory "a" that holds "a/b" and "a/c";
	// the raw directory order is a, a.b, the key order is a.b, a, ...
	keys := []string{"a.b", "a/b", "a/c", "b/1", "b/10", "b/2"}
	for _, key := range keys {
		body := []byte(key)
		require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), map[string]string{"Key": key}))
	}

	var got []string
	require.NoError(t, st.List(ctx, "", func(info ObjectInfo) error {
		got = append(got, info.Key)
		return nil
	}))
	require.Equal(t, []string{"a.b", "a/b", "a/c", "b/1", "b/10", "b/2"}, got,
		"keys must be listed in lexicographic order")
	require.Equal(t, "a/b", infosByKey(t, st)["a/b"].Meta["key"], "metadata keys are lower-cased")

	// A prefix of a directory must list its objects and still be sorted.
	got = nil
	require.NoError(t, st.List(ctx, "a", func(info ObjectInfo) error {
		got = append(got, info.Key)
		return nil
	}))
	require.Equal(t, []string{"a.b", "a/b", "a/c"}, got)
}

// infosByKey lists the whole store into a key → ObjectInfo map.
func infosByKey(t *testing.T, st Store) map[string]ObjectInfo {
	t.Helper()
	out := map[string]ObjectInfo{}
	require.NoError(t, st.List(t.Context(), "", func(info ObjectInfo) error {
		out[info.Key] = info
		return nil
	}))
	return out
}

// TestLocalMetaSidecar checks the on-disk metadata file and the round trip
// through Head/List.
func TestLocalMetaSidecar(t *testing.T) {
	root := t.TempDir()
	st, err := NewLocal(root)
	require.NoError(t, err)
	ctx := t.Context()
	const key = "logs/svc/dt=20250101/ab.glseg"
	require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("payload")), 7,
		map[string]string{"Golog-Format": "1", "Golog-Rows": "7"}))

	sidecar := filepath.Join(root, localMetaDir, filepath.FromSlash(key)) + localMetaExt
	require.FileExists(t, sidecar)
	data, err := os.ReadFile(sidecar)
	require.NoError(t, err)
	var doc localMetaFile
	require.NoError(t, json.Unmarshal(data, &doc))
	require.Equal(t, map[string]string{"golog-format": "1", "golog-rows": "7"}, doc.Meta)

	info, err := st.Head(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "1", info.Meta["golog-format"])
	require.Equal(t, "7", info.Meta["golog-rows"])

	// An overwrite without metadata must drop the old sidecar content.
	require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("next")), 4, nil))
	info, err = st.Head(ctx, key)
	require.NoError(t, err)
	require.Empty(t, info.Meta)
	require.Equal(t, int64(4), info.Size)
}

// TestLocalConcurrentPutSameKey writes one key from many goroutines: every Put
// must succeed and the object must end up with one complete body and *its*
// metadata (metadata is published before the data it belongs to).
func TestLocalConcurrentPutSameKey(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	const key = "conc/same-key.glt"
	const writers = 16

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := []byte(fmt.Sprintf("writer-%02d", i))
			err := st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), map[string]string{"writer": string(body)})
			require.NoError(t, err)
		}(i)
	}
	wg.Wait()

	info, err := st.Head(ctx, key)
	require.NoError(t, err)
	require.Equal(t, int64(len("writer-00")), info.Size)
	body, err := ReadRangeBytes(ctx, st, key, 0, -1)
	require.NoError(t, err)
	require.Equal(t, string(body), info.Meta["writer"], "metadata must belong to the stored body")
	require.Equal(t, int64(len(body)), info.Size)
}

// TestLocalConcurrentAccess mirrors the Memory concurrency test: the store must
// be safe for parallel writers, readers and listers.
func TestLocalConcurrentAccess(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("conc/%d/%d", w, i)
				body := []byte(key)
				require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), nil))
				got, err := ReadRangeBytes(ctx, st, key, 0, -1)
				require.NoError(t, err)
				require.Equal(t, body, got)
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = st.List(ctx, "conc/", func(ObjectInfo) error { return nil })
		}
	}()
	wg.Wait()

	count := 0
	require.NoError(t, st.List(ctx, "conc/", func(ObjectInfo) error { count++; return nil }))
	require.Equal(t, workers*perWorker, count)
}

// TestLocalCleansStaleStaging checks that a file a crash left in tmp/ is
// removed at startup while a fresh one (a concurrent upload) survives.
func TestLocalCleansStaleStaging(t *testing.T) {
	root := t.TempDir()
	stale := filepath.Join(root, localTmpDir, "put-crashed")
	require.NoError(t, os.MkdirAll(filepath.Dir(stale), localDirPerm))
	require.NoError(t, os.WriteFile(stale, []byte("partial"), localFilePerm))
	old := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(stale, old, old))

	fresh := filepath.Join(root, localTmpDir, "put-inflight")
	require.NoError(t, os.WriteFile(fresh, []byte("inflight"), localFilePerm))

	st, err := NewLocal(root)
	require.NoError(t, err)
	require.NoFileExists(t, stale, "crash residue must be removed at startup")
	require.FileExists(t, fresh, "a fresh staging file of another process must survive")
	require.Equal(t, root, st.Root())
}

// TestLocalDeletePrunesEmptyDirectories checks the empty-directory cleanup and
// that the data/ and meta/ roots survive it.
func TestLocalDeletePrunesEmptyDirectories(t *testing.T) {
	root := t.TempDir()
	st, err := NewLocal(root)
	require.NoError(t, err)
	ctx := t.Context()

	const key = "logs/svc/dt=20250101/hh=03/ab.glseg"
	require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("x")), 1, map[string]string{"m": "1"}))
	require.DirExists(t, filepath.Join(root, localDataDir, "logs", "svc", "dt=20250101", "hh=03"))
	require.DirExists(t, filepath.Join(root, localMetaDir, "logs", "svc", "dt=20250101", "hh=03"))

	require.NoError(t, st.Delete(ctx, key))
	require.NoDirExists(t, filepath.Join(root, localDataDir, "logs"))
	require.NoDirExists(t, filepath.Join(root, localMetaDir, "logs"))
	require.DirExists(t, filepath.Join(root, localDataDir), "the data root must never be removed")
	require.DirExists(t, filepath.Join(root, localMetaDir), "the meta root must never be removed")

	// A sibling object keeps the shared parent directories alive.
	require.NoError(t, st.Put(ctx, "logs/a.glt", bytes.NewReader([]byte("a")), 1, nil))
	require.NoError(t, st.Put(ctx, "logs/b.glt", bytes.NewReader([]byte("b")), 1, nil))
	require.NoError(t, st.Delete(ctx, "logs/a.glt"))
	require.DirExists(t, filepath.Join(root, localDataDir, "logs"), "a non-empty directory must stay")
	require.FileExists(t, filepath.Join(root, localDataDir, "logs", "b.glt"))
}

// TestLocalListIgnoresStaging checks that a staging file is never listed.
func TestLocalListIgnoresStaging(t *testing.T) {
	root := t.TempDir()
	st, err := NewLocal(root)
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, st.Put(ctx, "k/one.glt", bytes.NewReader([]byte("1")), 1, nil))
	require.NoError(t, os.WriteFile(filepath.Join(root, localTmpDir, "put-123"), []byte("x"), localFilePerm))

	var keys []string
	require.NoError(t, st.List(ctx, "", func(info ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	require.Equal(t, []string{"k/one.glt"}, keys)
}

// TestLocalGetRangeDoesNotReadPastEnd covers the SectionReader bound: reading
// more than the requested length must not return the following bytes.
func TestLocalGetRangeDoesNotReadPastEnd(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	require.NoError(t, st.Put(ctx, "range.glt", bytes.NewReader([]byte("abcdefgh")), 8, nil))
	rc, err := st.GetRange(ctx, "range.glt", 2, 3)
	require.NoError(t, err)
	defer func() { require.NoError(t, rc.Close()) }()
	buf := make([]byte, 16)
	n, err := rc.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "cde", string(buf[:n]))
}

// TestLocalHeadModTime checks that Head reports the file mtime in UTC.
func TestLocalHeadModTime(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	require.NoError(t, st.Put(ctx, "mtime.glt", bytes.NewReader([]byte("x")), 1, nil))
	stamp := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	require.NoError(t, os.Chtimes(st.dataPath("mtime.glt"), stamp, stamp))
	info, err := st.Head(ctx, "mtime.glt")
	require.NoError(t, err)
	require.True(t, info.ModTime.Equal(stamp), "mod time = %s", info.ModTime)
	require.Equal(t, time.UTC, info.ModTime.Location())
}

// TestLocalNotFound verifies the wrapped ErrNotFound of every read path.
func TestLocalNotFound(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	_, err := st.Head(ctx, "missing.glt")
	require.ErrorIs(t, err, ErrNotFound)
	_, err = st.GetRange(ctx, "missing.glt", 0, -1)
	require.ErrorIs(t, err, ErrNotFound)
	// Deleting a missing key is not an error.
	require.NoError(t, st.Delete(ctx, "missing.glt"))
	require.NotContains(t, strings.ToLower(err.Error()), "panic")
}

// TestLocalPermissionsAreTight checks the 0700 directory / 0600 file modes on
// the store layout and on nested object directories.
func TestLocalPermissionsAreTight(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	st, err := NewLocal(root)
	require.NoError(t, err)
	ctx := t.Context()
	const key = "logs/svc/dt=20250101/ab.glseg"
	require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("payload")), 7, map[string]string{"m": "1"}))

	checkDir := func(path string) {
		t.Helper()
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), fi.Mode().Perm(), "directory %s", path)
	}
	checkFile := func(path string) {
		t.Helper()
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), fi.Mode().Perm(), "file %s", path)
	}
	for _, dir := range []string{
		root,
		filepath.Join(root, localDataDir),
		filepath.Join(root, localMetaDir),
		filepath.Join(root, localTmpDir),
		filepath.Dir(st.dataPath(key)),
		filepath.Dir(st.metaPath(key)),
	} {
		checkDir(dir)
	}
	checkFile(st.dataPath(key))
	checkFile(st.metaPath(key))
}

// TestLocalPublishesDataBeforeMeta verifies the crash ordering: the data file is
// renamed into place before the metadata sidecar is published, so a metadata
// publication failure cannot leave new metadata describing old bytes.
func TestLocalPublishesDataBeforeMeta(t *testing.T) {
	st := newLocalStore(t)
	ctx := t.Context()
	const key = "ordering/object.glt"
	require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("old")), 3, map[string]string{"version": "old"}))

	// Turn the metadata sidecar path into a non-empty directory so the atomic
	// rename of the new sidecar must fail after the data file was published.
	metaPath := st.metaPath(key)
	require.NoError(t, os.Remove(metaPath))
	require.NoError(t, os.MkdirAll(filepath.Join(metaPath, "blocker"), 0o700))

	err := st.Put(ctx, key, bytes.NewReader([]byte("new-data")), 8, map[string]string{"version": "new"})
	require.Error(t, err)

	data, rerr := os.ReadFile(st.dataPath(key))
	require.NoError(t, rerr)
	require.Equal(t, "new-data", string(data), "the data file must have been published before metadata")
	// The failed metadata rename left no new sidecar file behind.
	_, statErr := os.Stat(filepath.Join(metaPath, "blocker"))
	require.NoError(t, statErr)
}
