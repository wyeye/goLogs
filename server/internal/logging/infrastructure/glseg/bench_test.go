package glseg

import (
	"context"
	"io"
	"testing"
)

// benchRows is the record count of the benchmarks.
const benchRows = 20_000

// BenchmarkLogBuilder measures the full log segment write path: NDJSON
// serialization, sorting, zstd compression, Bloom construction and footer
// encoding.
func BenchmarkLogBuilder(b *testing.B) {
	const n = benchRows
	recs := sortedTestLogs(n)
	builder := NewLogBuilder(Options{BlockRawBytes: 256 << 10, Service: testService, BucketStartUS: testBucketStart})
	for _, r := range recs {
		builder.Add(r)
	}
	raw := builder.RawBytes()
	b.SetBytes(int64(raw))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		builder.Reset()
		for j := range recs {
			builder.Add(recs[j])
		}
		meta, _, err := builder.Encode(io.Discard)
		if err != nil {
			b.Fatal(err)
		}
		if meta.Rows != n {
			b.Fatalf("rows %d", meta.Rows)
		}
	}
}

// BenchmarkReadBlocks measures footer parsing plus decoding every block of a
// log segment (the cold-query scan path).
func BenchmarkReadBlocks(b *testing.B) {
	const n = benchRows
	recs := sortedTestLogs(n)
	builder := NewLogBuilder(Options{BlockRawBytes: 256 << 10, Service: testService, BucketStartUS: testBucketStart})
	for _, r := range recs {
		builder.Add(r)
	}
	var out segBuffer
	meta, _, err := builder.Encode(&out)
	if err != nil {
		b.Fatal(err)
	}
	reader := &out
	b.SetBytes(meta.RawBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f, err := ReadFooter(context.Background(), reader)
		if err != nil {
			b.Fatal(err)
		}
		rows, err := ReadLogBlocks(context.Background(), reader, f.AllBlocks())
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) != n {
			b.Fatalf("rows %d", len(rows))
		}
	}
}
