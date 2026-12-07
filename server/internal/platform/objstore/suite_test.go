package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// runStoreSuite exercises the Store contract; it is shared by the in-memory
// implementation and the S3 integration tests so both behave identically.
func runStoreSuite(t *testing.T, st Store) {
	t.Helper()

	t.Run("PutHeadGet", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/put-head-get.glt"
		body := []byte("hello world")
		require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), map[string]string{
			"Golog-Format": "1",
			"golog-rows":   "7",
		}))

		info, err := st.Head(ctx, key)
		require.NoError(t, err)
		require.Equal(t, key, info.Key)
		require.Equal(t, int64(len(body)), info.Size)
		require.False(t, info.ModTime.IsZero(), "mod time must be set")
		require.Equal(t, "1", info.Meta["golog-format"], "metadata keys are lower-cased")
		require.Equal(t, "7", info.Meta["golog-rows"])

		// Mutating the returned map must not affect the stored metadata.
		info.Meta["golog-format"] = "mutated"
		again, err := st.Head(ctx, key)
		require.NoError(t, err)
		require.Equal(t, "1", again.Meta["golog-format"])

		got, err := ReadRangeBytes(ctx, st, key, 0, -1)
		require.NoError(t, err)
		require.Equal(t, body, got)
	})

	t.Run("GetRange", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/get-range.glt"
		body := []byte("hello world") // 11 bytes
		require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), nil))

		cases := []struct {
			name   string
			off    int64
			length int64
			want   string
		}{
			{"whole-open-ended", 0, -1, "hello world"},
			{"whole-large-length", 0, 1000, "hello world"},
			{"start", 0, 5, "hello"},
			{"middle", 6, 5, "world"},
			{"middle-short", 6, 3, "wor"},
			{"to-end", 5, -1, " world"},
			{"past-end-length", 5, 1000, " world"},
			{"last-byte", 10, 1, "d"},
			{"at-end", 11, 1, ""},
			{"far-past-end", 5000, 10, ""},
			{"far-past-end-open", 5000, -1, ""},
			{"zero-length", 3, 0, ""},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := ReadRangeBytes(ctx, st, key, tc.off, tc.length)
				require.NoError(t, err)
				require.Equal(t, tc.want, string(got))
			})
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/does-not-exist.glt"

		_, err := st.Head(ctx, key)
		require.ErrorIs(t, err, ErrNotFound)

		// The not-found error may surface when the object is opened or on the
		// first read; both are allowed by the interface.
		rc, err := st.GetRange(ctx, key, 0, -1)
		if err == nil {
			_, err = io.ReadAll(rc)
			require.NoError(t, rc.Close())
		}
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("DeleteIsIdempotent", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/delete-me.glt"
		require.NoError(t, st.Put(ctx, key, bytes.NewReader([]byte("x")), 1, nil))
		require.NoError(t, st.Delete(ctx, key))
		_, err := st.Head(ctx, key)
		require.ErrorIs(t, err, ErrNotFound)
		require.NoError(t, st.Delete(ctx, key), "deleting a missing key must be a no-op")
	})

	t.Run("List", func(t *testing.T) {
		ctx := t.Context()
		keys := []string{"suite/list/a.glt", "suite/list/b.glt", "suite/list/sub/c.glt", "suite/other/x.glt"}
		for _, k := range keys {
			require.NoError(t, st.Put(ctx, k, bytes.NewReader([]byte("v")), 1, nil))
		}

		var got []string
		err := st.List(ctx, "suite/list/", func(info ObjectInfo) error {
			got = append(got, info.Key)
			require.Equal(t, int64(1), info.Size)
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{"suite/list/a.glt", "suite/list/b.glt", "suite/list/sub/c.glt"}, got)

		got = nil
		require.NoError(t, st.List(ctx, "suite/nothing/", func(info ObjectInfo) error {
			got = append(got, info.Key)
			return nil
		}))
		require.Empty(t, got)

		stop := errors.New("stop listing")
		visited := 0
		err = st.List(ctx, "suite/list/", func(ObjectInfo) error {
			visited++
			return stop
		})
		require.ErrorIs(t, err, stop, "List must return the callback error")
		require.Equal(t, 1, visited, "List must stop on the first callback error")
	})

	t.Run("PutRejectsWrongSize", func(t *testing.T) {
		ctx := t.Context()
		err := st.Put(ctx, "suite/short-body.glt", bytes.NewReader([]byte("abc")), 10, nil)
		require.Error(t, err)
	})

	t.Run("EmptyObject", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/empty.glt"
		require.NoError(t, st.Put(ctx, key, bytes.NewReader(nil), 0, nil))
		info, err := st.Head(ctx, key)
		require.NoError(t, err)
		require.Zero(t, info.Size)
		got, err := ReadRangeBytes(ctx, st, key, 0, -1)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("LargeObjectRanges", func(t *testing.T) {
		ctx := t.Context()
		const key = "suite/large.glt"
		// Keep the buffer small on purpose (see COMMON.md §2b).
		body := patternBytes(250<<10, 0x1234abcd)
		require.NoError(t, st.Put(ctx, key, bytes.NewReader(body), int64(len(body)), map[string]string{"golog-format": "1"}))

		info, err := st.Head(ctx, key)
		require.NoError(t, err)
		require.Equal(t, int64(len(body)), info.Size)

		got, err := ReadRangeBytes(ctx, st, key, 0, -1)
		require.NoError(t, err)
		require.Equal(t, sha256Hex(body), sha256Hex(got))

		for _, r := range []struct{ off, length int64 }{
			{0, 4096},
			{100_000, 1000},
			{int64(len(body)) - 512, 512},
			{int64(len(body)) - 512, 5000},
			{onlyFirst(body), -1},
		} {
			got, err := ReadRangeBytes(ctx, st, key, r.off, r.length)
			require.NoError(t, err)
			wantEnd := int64(len(body))
			if r.length > 0 && r.off+r.length < wantEnd {
				wantEnd = r.off + r.length
			}
			require.Equal(t, sha256Hex(body[r.off:wantEnd]), sha256Hex(got), "range off=%d len=%d", r.off, r.length)
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := st.Put(ctx, "suite/canceled.glt", bytes.NewReader([]byte("x")), 1, nil)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// onlyFirst returns 1, an offset just inside any non-empty buffer.
func onlyFirst(body []byte) int64 {
	if len(body) == 0 {
		return 0
	}
	return 1
}

// patternBytes builds a deterministic pseudo-random byte slice of n bytes.
func patternBytes(n int, seed uint32) []byte {
	out := make([]byte, n)
	x := seed
	for i := 0; i < n; i++ {
		x = x*1664525 + 1013904223
		out[i] = byte(x >> 24)
	}
	return out
}

// sha256Hex hashes b into a hex digest; comparing digests keeps failure
// messages readable while still covering the whole buffer.
func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
