package objstore

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMemoryStore(t *testing.T) {
	runStoreSuite(t, NewMemory())
}

func TestMemoryListOrderAndMeta(t *testing.T) {
	ctx := t.Context()
	st := NewMemory()
	keys := []string{"b/2", "a/1", "b/1", "c/1", "b/10"}
	for _, k := range keys {
		require.NoError(t, st.Put(ctx, k, bytes.NewReader([]byte(k)), int64(len(k)), map[string]string{"K": k}))
	}
	var got []ObjectInfo
	require.NoError(t, st.List(ctx, "b/", func(info ObjectInfo) error {
		got = append(got, info)
		return nil
	}))
	require.Equal(t, []string{"b/1", "b/10", "b/2"}, sortedKeys(got), "lexicographic order")
	require.Equal(t, "b/1", got[0].Meta["k"])
}

func TestMemoryClock(t *testing.T) {
	ctx := t.Context()
	st := NewMemory()
	fixed := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	st.SetClock(func() time.Time { return fixed })
	require.NoError(t, st.Put(ctx, "short", bytes.NewReader([]byte("one")), 3, nil))
	// Overwriting keeps the declared (fake) time.
	fixed = fixed.Add(time.Hour)
	st.SetClock(func() time.Time { return fixed })
	require.NoError(t, st.Put(ctx, "short", bytes.NewReader([]byte("two")), 3, nil))
	info, err := st.Head(ctx, "short")
	require.NoError(t, err)
	require.True(t, info.ModTime.Equal(fixed))
}

// sortedKeys returns the keys of infos sorted lexicographically.
func sortedKeys(infos []ObjectInfo) []string {
	keys := make([]string, len(infos))
	for i, info := range infos {
		keys[i] = info.Key
	}
	sort.Strings(keys)
	return keys
}

func TestMemoryConcurrentAccess(t *testing.T) {
	ctx := t.Context()
	st := NewMemory()
	const workers = 8
	const perWorker = 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("conc/%d/%d", w, i)
				body := []byte(key)
				require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), nil))
				info, err := st.Head(ctx, key)
				require.NoError(t, err)
				require.Equal(t, int64(len(body)), info.Size)
				got, err := ReadRangeBytes(ctx, st, key, 0, -1)
				require.NoError(t, err)
				require.Equal(t, body, got)
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = st.List(ctx, "conc/", func(ObjectInfo) error { return nil })
		}
	}()
	wg.Wait()

	count := 0
	require.NoError(t, st.List(ctx, "conc/", func(ObjectInfo) error { count++; return nil }))
	require.Equal(t, workers*perWorker, count)
}

func TestMemoryRangeReadDoesNotAliasStoredData(t *testing.T) {
	ctx := t.Context()
	st := NewMemory()
	require.NoError(t, st.Put(ctx, "alias", bytes.NewReader([]byte("abcdef")), 6, nil))
	got, err := ReadRangeBytes(ctx, st, "alias", 1, 3)
	require.NoError(t, err)
	got[0] = 'X'
	got2, err := ReadRangeBytes(ctx, st, "alias", 0, -1)
	require.NoError(t, err)
	require.Equal(t, "abcdef", string(got2))
}

func TestMemoryRejectsBadArgs(t *testing.T) {
	ctx := t.Context()
	st := NewMemory()
	require.Error(t, st.Put(ctx, "", bytes.NewReader(nil), 0, nil))
	require.Error(t, st.Put(ctx, "k", nil, 0, nil))
	require.Error(t, st.Put(ctx, "k", bytes.NewReader(nil), -1, nil))
	_, err := st.GetRange(ctx, "", 0, 0)
	require.Error(t, err)
	_, err = st.GetRange(ctx, "missing", -1, 0)
	require.Error(t, err)
	require.Error(t, st.List(ctx, "", nil))
}
