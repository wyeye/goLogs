package buffer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// payloadMetricsRec records the R1 counters so tests can assert them without a
// prometheus registry.
type payloadMetricsRec struct {
	mu         sync.Mutex
	raw        int
	stored     int
	compresses int
	failures   map[string]int
}

func newPayloadMetricsRec() *payloadMetricsRec {
	return &payloadMetricsRec{failures: map[string]int{}}
}

func (m *payloadMetricsRec) PayloadBytes(stage string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch stage {
	case PayloadStageRaw:
		m.raw += n
	case PayloadStageStored:
		m.stored += n
	}
}

func (m *payloadMetricsRec) Compressed(_ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.compresses++
}

func (m *payloadMetricsRec) DecompressFailed(codec string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures[codec]++
}

func (m *payloadMetricsRec) failureCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, c := range m.failures {
		n += c
	}
	return n
}

// compressiblePayload returns NDJSON-like text that zstd compresses well.
func compressiblePayload(n int) []byte {
	line := []byte(`{"id":1234567890123,"ts_us":1700000000000000,"level":"INFO","service":"order-svc","msg":"cache miss for user profile"}` + "\n")
	out := make([]byte, 0, n)
	for len(out)+len(line) <= n {
		out = append(out, line...)
	}
	for len(out) < n {
		out = append(out, 'x')
	}
	return out
}

// incompressiblePayload returns random bytes (zstd cannot shrink them).
func incompressiblePayload(t *testing.T, n int) []byte {
	t.Helper()
	p := make([]byte, n)
	_, err := rand.Read(p)
	require.NoError(t, err)
	return p
}

// zstdBombFrame builds a syntactically valid zstd frame header that claims a
// 1 TiB decompressed content size with no blocks. It is 13 bytes, so the test
// itself stays far below the host's large-buffer hazard (COMMON §2b); the point
// is that the decoder must reject it without allocating 1 TiB.
func zstdBombFrame() []byte {
	// Magic, then Frame_Header_Descriptor with Single_Segment_Flag=1 and
	// Frame_Content_Size_flag=3 (8-byte content size), then the 8-byte size.
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xe0}
	var fcs [8]byte
	binary.LittleEndian.PutUint64(fcs[:], 1<<40)
	return append(frame, fcs[:]...)
}

func zstdCodec(t *testing.T, minBytes int, metrics PayloadMetrics) *payloadCodec {
	t.Helper()
	cfg, err := Config{
		Compression:      CompressionZstd,
		CompressMinBytes: minBytes,
		ZstdLevel:        1,
		Metrics:          metrics,
	}.normalize()
	require.NoError(t, err)
	return newPayloadCodec(cfg)
}

// TestPayloadCodecRoundTrip covers the required size matrix: below the
// threshold the payload stays raw, above it a compressible payload becomes a
// zstd frame, and decoding always restores the exact raw bytes.
func TestPayloadCodecRoundTrip(t *testing.T) {
	metrics := newPayloadMetricsRec()
	c := zstdCodec(t, DefaultCompressMinBytes, metrics)

	for _, n := range []int{0, 1, 4095, 4096, 100 << 10, 256 << 10} {
		n := n
		t.Run(fmt.Sprintf("size=%d", n), func(t *testing.T) {
			raw := compressiblePayload(n)
			stored, codec := c.encode(raw)
			if n < DefaultCompressMinBytes || n == 0 {
				require.Empty(t, codec, "payloads below compress_min_bytes stay raw")
				require.Equal(t, raw, stored)
			} else {
				require.Equal(t, CodecZstd, codec)
				require.Less(t, len(stored), len(raw), "a compressible payload must get smaller")
			}
			got, codecErr := c.decode(stored, codec, len(raw), codec != "")
			require.False(t, codecErr)
			require.True(t, bytes.Equal(raw, got), "the decoded payload must be byte-identical")
		})
	}
	require.Zero(t, metrics.failureCount())
	require.Greater(t, metrics.compresses, 0)
}

// TestPayloadCodecIncompressibleStaysRaw pins the "store compressed only if it is
// smaller" rule: random bytes must not be inflated by a frame header.
func TestPayloadCodecIncompressibleStaysRaw(t *testing.T) {
	c := zstdCodec(t, DefaultCompressMinBytes, nil)
	raw := incompressiblePayload(t, 64<<10)
	stored, codec := c.encode(raw)
	require.Empty(t, codec, "incompressible payload must be stored raw")
	require.Same(t, &raw[0], &stored[0], "raw storage must not copy the payload")
	got, codecErr := c.decode(stored, codec, 0, false)
	require.False(t, codecErr)
	require.True(t, bytes.Equal(raw, got))
}

// TestPayloadCodecDisabledStoresRaw pins buffer.compression=none: no codec field
// is written, but decoding still works for entries produced by a zstd writer.
func TestPayloadCodecDisabledStoresRaw(t *testing.T) {
	off := newPayloadCodec(Config{}) // normalize not needed for the codec itself
	raw := compressiblePayload(64 << 10)
	stored, codec := off.encode(raw)
	require.Empty(t, codec)
	require.Equal(t, raw, stored)

	// A node with compression=none must still decode entries written by a node
	// with compression=zstd (rolling upgrade).
	on := zstdCodec(t, DefaultCompressMinBytes, nil)
	compressed, _ := on.encode(raw)
	got, codecErr := off.decode(compressed, CodecZstd, len(raw), true)
	require.False(t, codecErr)
	require.True(t, bytes.Equal(raw, got))
}

// TestPayloadCodecDecodeFailures covers every failure path of the consumer side:
// each must return the stored bytes unchanged with codecErr set (so the poison
// path quarantines them), never panic and never drop the entry.
func TestPayloadCodecDecodeFailures(t *testing.T) {
	raw := compressiblePayload(64 << 10)
	on := zstdCodec(t, DefaultCompressMinBytes, nil)
	compressed, codec := on.encode(raw)
	require.Equal(t, CodecZstd, codec)

	cases := []struct {
		name     string
		stored   []byte
		codec    string
		rawLen   int
		hasRawLn bool
	}{
		{name: "unknown codec", stored: []byte("opaque"), codec: "lz4", rawLen: 6, hasRawLn: true},
		{name: "missing rawlen", stored: compressed, codec: CodecZstd},
		{name: "zero rawlen", stored: compressed, codec: CodecZstd, hasRawLn: true},
		{name: "rawlen over MaxEntryBytes", stored: compressed, codec: CodecZstd, rawLen: MaxEntryBytes + 1, hasRawLn: true},
		{name: "rawlen mismatch", stored: compressed, codec: CodecZstd, rawLen: len(raw) + 1, hasRawLn: true},
		{name: "truncated frame", stored: compressed[:len(compressed)/2], codec: CodecZstd, rawLen: len(raw), hasRawLn: true},
		{name: "not a frame", stored: []byte("garbage"), codec: CodecZstd, rawLen: 7, hasRawLn: true},
		{name: "bomb", stored: zstdBombFrame(), codec: CodecZstd, rawLen: 1024, hasRawLn: true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			metrics := newPayloadMetricsRec()
			c := zstdCodec(t, DefaultCompressMinBytes, metrics)
			got, codecErr := c.decode(tc.stored, tc.codec, tc.rawLen, tc.hasRawLn)
			require.True(t, codecErr)
			require.Equal(t, tc.stored, got, "the stored bytes are preserved as evidence")
			require.Equal(t, 1, metrics.failureCount(), "every decode failure is counted")
			require.NotZero(t, metrics.failures[tc.codec])
		})
	}
}

// TestPayloadCodecBombStaysBounded proves the decompression-bomb guard does not
// allocate the claimed 1 TiB: a successful decode would OOM the test, so simply
// reaching the assertion is the proof (the decoder enforces MaxEntryBytes).
func TestPayloadCodecBombStaysBounded(t *testing.T) {
	c := zstdCodec(t, DefaultCompressMinBytes, nil)
	got, codecErr := c.decode(zstdBombFrame(), CodecZstd, 1024, true)
	require.True(t, codecErr)
	require.Len(t, got, len(zstdBombFrame()))
}

// TestPayloadCodecRawEntriesReadAsBefore pins backward compatibility: entries
// without the codec field (and with an explicit "raw") are returned unchanged.
func TestPayloadCodecRawEntriesReadAsBefore(t *testing.T) {
	c := zstdCodec(t, DefaultCompressMinBytes, nil)
	payload := []byte("{\"n\":1}\n")
	for _, codec := range []string{"", CodecRaw} {
		got, codecErr := c.decode(payload, codec, 0, false)
		require.False(t, codecErr)
		require.Equal(t, payload, got)
	}
}

// TestPayloadCodecConcurrent exercises the pooled encoder/decoder under -race:
// many goroutines encode and decode different payloads at once.
func TestPayloadCodecConcurrent(t *testing.T) {
	c := zstdCodec(t, 1024, nil)
	const goroutines = 8
	const iterations = 25
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				raw := compressiblePayload(4096 + g*97 + i)
				stored, codec := c.encode(raw)
				got, codecErr := c.decode(stored, codec, len(raw), codec != "")
				if codecErr {
					errs <- fmt.Errorf("goroutine %d iteration %d: unexpected decode failure", g, i)
					return
				}
				if !bytes.Equal(raw, got) {
					errs <- fmt.Errorf("goroutine %d iteration %d: payload mismatch", g, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

// TestConfigNormalizeCompression pins the defaults and the validation of the new
// knobs (buffer.compression / compress_min_bytes / zstd_level).
func TestConfigNormalizeCompression(t *testing.T) {
	cfg, err := Config{}.normalize()
	require.NoError(t, err)
	require.Equal(t, CompressionNone, cfg.Compression)
	require.Equal(t, DefaultCompressMinBytes, cfg.CompressMinBytes)
	require.Equal(t, DefaultZstdLevel, cfg.ZstdLevel)

	cfg, err = Config{Compression: "ZSTD", CompressMinBytes: 100, ZstdLevel: 9}.normalize()
	require.NoError(t, err)
	require.Equal(t, CompressionZstd, cfg.Compression)
	require.Equal(t, 100, cfg.CompressMinBytes)
	require.Equal(t, 9, cfg.ZstdLevel)

	for name, bad := range map[string]Config{
		"unknown compression": {Compression: "lz4"},
		"negative min":        {Compression: CompressionZstd, CompressMinBytes: -1},
		"min over entry":      {Compression: CompressionZstd, CompressMinBytes: MaxEntryBytes + 1},
		"level too low":       {Compression: CompressionZstd, ZstdLevel: -1},
		"level too high":      {Compression: CompressionZstd, ZstdLevel: 10},
	} {
		_, err := bad.normalize()
		require.Error(t, err, name)
	}
}

// TestMemoryAcceptsCompressionConfig proves the in-memory buffer accepts the
// same configuration (and ignores the compression part) so tests and wiring are
// uniform with NewRedis.
func TestMemoryAcceptsCompressionConfig(t *testing.T) {
	metrics := newPayloadMetricsRec()
	m, err := NewMemoryWithConfig(Config{
		Partitions: 2, Groups: []string{"chunker", "indexer"},
		Compression: CompressionZstd, CompressMinBytes: 1, ZstdLevel: 9,
		Metrics: metrics,
	})
	require.NoError(t, err)
	require.Equal(t, 2, m.Partitions())

	payload := compressiblePayload(4096)
	_, err = m.Append(context.Background(), 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: payload})
	require.NoError(t, err)
	c, err := m.NewConsumer("chunker", 0, "c")
	require.NoError(t, err)
	got, err := c.Read(context.Background(), 1, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, payload, got[0].Payload, "the memory buffer keeps the raw payload")
	require.False(t, got[0].CodecError)
	require.Equal(t, len(payload), metrics.raw)
	require.Equal(t, len(payload), metrics.stored, "raw == stored without a wire format")

	_, err = NewMemoryWithConfig(Config{Compression: "lz4"})
	require.Error(t, err, "the memory buffer validates the same knobs")
}
