package chunker

import (
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// TestCompressedPoisonEntryGoesToDLQ pins the R1 (payload compression) poison
// path: when a consumer cannot decompress an entry it hands the stored
// (compressed) bytes to the caller as Entry.Payload. Those bytes are not NDJSON,
// so the existing rule (R1-016) quarantines them in the dead-letter store and
// only then ACKs the entry: no silent loss, the evidence is preserved.
func TestCompressedPoisonEntryGoesToDLQ(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	sink := &recordingDeadLetter{}
	cfg := env.configWithDeadLetter(sink)

	// The bytes a consumer delivers after a failed decode: a valid zstd frame
	// whose content is not usable NDJSON.
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	compressed := enc.EncodeAll([]byte("this payload never parsed as ndjson\n"), nil)
	enc.Close()
	require.NotEmpty(t, compressed)

	env.appendRaw(0, buffer.KindLog, "svc-poison", testStart.UnixMicro(), compressed, 1)
	c, _ := env.startNew(cfg)
	waitFor(t, "the compressed poison entry to be read", func() bool { return env.metrics.readCount() >= 1 })
	env.waitQuiet(c, 0)

	require.Zero(t, env.pendingEntries(), "the quarantined entry is acknowledged")
	items := sink.snapshot()
	require.Len(t, items, 1)
	require.Equal(t, compressed, items[0].Entry.Payload,
		"the dead-letter object keeps the stored (compressed) bytes, the only evidence of the failure")
	require.Equal(t, "undecodable_lines", items[0].Reason)
}
