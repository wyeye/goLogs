package cold

import (
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// idsOf flattens records into their ids for equality checks.
func idsOf(recs []logdomain.LogRecord) []kernel.RecordID {
	out := make([]kernel.RecordID, len(recs))
	for i := range recs {
		out[i] = recs[i].ID
	}
	return out
}

// TestSearchFooterLenHintVariants proves chunk_manifest.footer_len is only a hint
// (F1, docs/glseg.md §3.4): the encoded value, 0 ("unknown", the DDL default for
// rows written before the column existed) and deliberately wrong values return
// the same records in the same order, and every read still verifies the object
// header (R1-028).
func TestSearchFooterLenHintVariants(t *testing.T) {
	rng := mustRange(t, baseUS, baseUS+5*hourUS)
	queries := []logdomain.LogQuery{
		{Range: rng},
		{Range: rng, Order: logdomain.OrderAsc},
		{Range: rng, Services: []string{orderSvc}},
		{Range: rng, TraceID: traceA},
		{Range: rng, Keywords: mustKeywords(t, "payment")},
	}

	base := newFixture(t, standardSpecs(), nil)
	want := make([][]kernel.RecordID, len(queries))
	for i, q := range queries {
		rows := searchAll(t, base.reader, q, 7, kernel.ScanBudget{})
		require.NotEmpty(t, rows)
		want[i] = idsOf(rows)
	}

	variants := []struct {
		name   string
		mutate func([]segSpec)
	}{
		{"unknown", func(specs []segSpec) {
			for i := range specs {
				specs[i].unknownFooterLen = true
			}
		}},
		{"too-small", func(specs []segSpec) {
			for i := range specs {
				specs[i].footerLen = 1
			}
		}},
		{"too-large-but-fits", func(specs []segSpec) {
			for i := range specs {
				specs[i].footerLen = 4096
			}
		}},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			specs := standardSpecs()
			v.mutate(specs)
			f := newFixture(t, specs, nil)
			for i, q := range queries {
				got := idsOf(searchAll(t, f.reader, q, 7, kernel.ScanBudget{}))
				require.Equal(t, want[i], got, "query %d must be unchanged by the footer_len hint", i)
			}
			require.Positive(t, f.store.totalReads(), "the reader must still fetch footers")
		})
	}
}

// TestLookupFooterLenHintWrong checks the lookup path (which also passes
// m.FooterLen) with a stale hint: the record is still found.
func TestLookupFooterLenHintWrong(t *testing.T) {
	recs := make([]logdomain.LogRecord, 0, 20)
	for i := 0; i < 20; i++ {
		recs = append(recs, logRec(int64(700000+i), baseUS+int64(i)*30*secUS, kernel.LevelInfo,
			orderSvc, "pod-1", "lookup with a stale footer_len hint"))
	}
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: recs, blockRawBytes: 2 << 10, footerLen: 1},
	}, nil)
	for _, i := range []int{0, 9, 19} {
		want := recs[i]
		got, err := f.reader.Lookup(t.Context(), want.ID, orderSvc, want.TsUS)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, want.ID, got.ID)
	}
}
