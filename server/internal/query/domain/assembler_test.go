package domain_test

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const testTraceID kernel.TraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

func span(id, parent kernel.SpanID, service string, startUS, durUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:      testTraceID,
		SpanID:       id,
		ParentSpanID: parent,
		Service:      service,
		Name:         "op-" + string(id),
		Kind:         tracingdomain.KindServer,
		StartUS:      startUS,
		DurationUS:   durUS,
		Status:       tracingdomain.StatusUnset,
	}
}

// find returns the assembled row of spanID.
func find(t *testing.T, tr querydomain.AssembledTrace, spanID kernel.SpanID) querydomain.AssembledSpan {
	t.Helper()
	for _, s := range tr.Spans {
		if s.Span.SpanID == spanID {
			return s
		}
	}
	t.Fatalf("span %q not found in assembled trace", spanID)
	return querydomain.AssembledSpan{}
}

func TestAssembleNormalTree(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "gateway", 1000, 1000),
		span("0000000000000002", "0000000000000001", "order-svc", 1100, 400),
		span("0000000000000004", "0000000000000002", "order-svc", 1200, 100),
		span("0000000000000003", "0000000000000001", "pay-svc", 1600, 300),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.Equal(t, testTraceID, tr.TraceID)
	require.Equal(t, int64(1000), tr.StartUS)
	require.Equal(t, int64(1000), tr.DurationUS)
	require.Equal(t, 4, tr.SpanCount)
	require.Equal(t, []string{"gateway", "order-svc", "pay-svc"}, tr.Services)
	require.False(t, tr.Incomplete)
	require.Zero(t, tr.OrphanCount)
	require.Equal(t, tracingdomain.StatusUnset, tr.Status)

	// Pre-order by (start_us, span_id): root, a, c, b.
	order := []kernel.SpanID{"0000000000000001", "0000000000000002", "0000000000000004", "0000000000000003"}
	depths := []int{0, 1, 2, 1}
	offsets := []int64{0, 100, 200, 600}
	selfs := []int64{300, 300, 100, 300}
	require.Len(t, tr.Spans, len(order))
	for i, id := range order {
		row := tr.Spans[i]
		require.Equal(t, id, row.Span.SpanID, "row %d", i)
		require.Equal(t, depths[i], row.Depth, "depth of %s", id)
		require.Equal(t, offsets[i], row.OffsetUS, "offset of %s", id)
		require.Equal(t, selfs[i], row.SelfUS, "self of %s", id)
	}
}

// TestAssembleSelfTimeUnion checks that overlapping and out-of-parent children
// are unioned (and clipped) for the self time.
func TestAssembleSelfTimeUnion(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 0, 1000),
		span("0000000000000002", "0000000000000001", "svc", 100, 500), // [100,600)
		span("0000000000000003", "0000000000000001", "svc", 400, 500), // [400,900) overlaps
		span("0000000000000004", "0000000000000001", "svc", 950, 200), // [950,1150) clipped to [950,1000)
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	root := find(t, tr, "0000000000000001")
	require.Equal(t, int64(150), root.SelfUS, "union [100,900)+[950,1000) = 850")
	// Trace duration covers the overflowing child interval.
	require.Equal(t, int64(1150), tr.DurationUS)
}

func TestAssembleOrphanAndMissingRoot(t *testing.T) {
	// The root span never arrived: both children are orphans and there is no
	// real root at all.
	spans := []tracingdomain.Span{
		span("0000000000000002", "0000000000000001", "a", 100, 100),
		span("0000000000000003", "0000000000000009", "b", 200, 100),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.True(t, tr.Incomplete)
	require.Equal(t, 2, tr.OrphanCount)
	require.Len(t, tr.Spans, 2)
	// Both orphans are roots (depth 0), ordered by start.
	require.Equal(t, int64(0), tr.Spans[0].OffsetUS)
	require.Equal(t, 0, tr.Spans[0].Depth)
	require.Equal(t, int64(100), tr.Spans[1].OffsetUS)
	require.Equal(t, 0, tr.Spans[1].Depth)
	require.Equal(t, int64(200), tr.DurationUS)
}

func TestAssembleSelfParent(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 0, 100),
		span("0000000000000002", "0000000000000002", "svc", 10, 20),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.True(t, tr.Incomplete)
	require.Equal(t, 1, tr.OrphanCount)
	require.Len(t, tr.Spans, 2)
	require.Equal(t, 0, find(t, tr, "0000000000000002").Depth)
}

func TestAssembleCycle(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 0, 100),
		span("0000000000000002", "0000000000000003", "svc", 10, 90),
		span("0000000000000003", "0000000000000002", "svc", 20, 70),
		span("0000000000000004", "0000000000000003", "svc", 30, 40),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.True(t, tr.Incomplete)
	require.Equal(t, 1, tr.OrphanCount, "one cycle member is detached per broken cycle")
	require.Equal(t, 4, tr.SpanCount)
	require.Len(t, tr.Spans, 4)
	// The detached cycle member becomes a root; the whole component is still
	// reachable in pre-order.
	for _, row := range tr.Spans {
		require.NotNil(t, row)
	}
	ids := map[kernel.SpanID]bool{}
	for _, row := range tr.Spans {
		ids[row.Span.SpanID] = true
	}
	require.True(t, ids["0000000000000002"] && ids["0000000000000003"] && ids["0000000000000004"])
}

func TestAssembleDuplicateSpans(t *testing.T) {
	a := span("0000000000000001", "", "svc", 0, 100)
	b := span("0000000000000002", "0000000000000001", "svc", 10, 50)
	dup := b
	dup.DurationUS = 999 // the first copy wins
	tr := querydomain.AssembleTrace(testTraceID, []tracingdomain.Span{a, b, dup})
	require.Equal(t, 2, tr.SpanCount)
	require.Len(t, tr.Spans, 2)
	require.Equal(t, int64(50), find(t, tr, "0000000000000002").Span.DurationUS)

	// Spans of another trace are ignored.
	other := span("0000000000000005", "", "other", 0, 10)
	other.TraceID = "ffffffffffffffffffffffffffffffff"
	tr = querydomain.AssembleTrace(testTraceID, []tracingdomain.Span{a, other})
	require.Equal(t, 1, tr.SpanCount)
}

func TestAssembleSingleSpan(t *testing.T) {
	tr := querydomain.AssembleTrace(testTraceID, []tracingdomain.Span{span("0000000000000001", "", "svc", 500, 250)})
	require.Equal(t, int64(500), tr.StartUS)
	require.Equal(t, int64(250), tr.DurationUS)
	require.Equal(t, 1, tr.SpanCount)
	require.Len(t, tr.Spans, 1)
	require.Equal(t, int64(250), tr.Spans[0].SelfUS)
	require.Equal(t, int64(0), tr.Spans[0].OffsetUS)
	require.False(t, tr.Incomplete)
}

func TestAssembleClockSkewedChild(t *testing.T) {
	// The child starts before its parent (clock skew): the trace start is the
	// child's start and offsets stay non-negative.
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 100, 100),
		span("0000000000000002", "0000000000000001", "svc", 50, 100),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.Equal(t, int64(50), tr.StartUS)
	require.Equal(t, int64(150), tr.DurationUS)
	child := find(t, tr, "0000000000000002")
	require.Equal(t, int64(0), child.OffsetUS)
	require.Equal(t, 1, child.Depth)
	parent := find(t, tr, "0000000000000001")
	require.Equal(t, int64(50), parent.OffsetUS)
	require.Equal(t, int64(50), parent.SelfUS, "the child covers [100,150) of the parent")
}

func TestAssembleZeroDuration(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 0, 0),
		span("0000000000000002", "0000000000000001", "svc", 0, 0),
	}
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.Equal(t, int64(0), tr.DurationUS)
	for _, row := range tr.Spans {
		require.Equal(t, int64(0), row.SelfUS)
	}
}

func TestAssembleStatusAndEmpty(t *testing.T) {
	spans := []tracingdomain.Span{
		span("0000000000000001", "", "svc", 0, 100),
		span("0000000000000002", "0000000000000001", "svc", 10, 20),
	}
	spans[1].Status = tracingdomain.StatusOK
	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)
	require.Equal(t, tracingdomain.StatusOK, tr.Status)

	spans[1].Status = tracingdomain.StatusError
	tr = querydomain.AssembleTrace(testTraceID, spans)
	require.Equal(t, tracingdomain.StatusError, tr.Status)

	empty := querydomain.AssembleTrace(testTraceID, nil)
	require.Zero(t, empty.SpanCount)
	require.False(t, empty.Incomplete)
	require.Empty(t, empty.Spans)
	require.NotNil(t, empty.Services)
}

// deepChain returns n spans forming one parent chain of depth n-1.
func deepChain(n int) []tracingdomain.Span {
	spans := make([]tracingdomain.Span, 0, n)
	id := func(i int) kernel.SpanID { return kernel.SpanID(fmt.Sprintf("%016x", i+1)) }
	for i := 0; i < n; i++ {
		var parent kernel.SpanID
		if i > 0 {
			parent = id(i - 1)
		}
		spans = append(spans, span(id(i), parent, "svc", int64(i), 10))
	}
	return spans
}

// TestAssembleDeepChainIsIterative is the R1-015 regression test: the assembler
// used to recurse once per span, so a 200k-long parent chain grew the goroutine
// stack by tens of megabytes. The explicit stack keeps the stack flat.
func TestAssembleDeepChainIsIterative(t *testing.T) {
	const n = 200_000
	spans := deepChain(n)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	// No cap: this test is about the traversal, not the R1-015 cap.
	tr := querydomain.AssembleTraceLimit(testTraceID, spans, 0)

	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	require.Equal(t, n, tr.SpanCount)
	require.Len(t, tr.Spans, n)
	require.Equal(t, 0, tr.Spans[0].Depth)
	require.Equal(t, n-1, tr.Spans[n-1].Depth)
	require.False(t, tr.Incomplete)

	// A recursive implementation needs ~150-200 bytes of stack per frame, i.e.
	// 30-40 MiB for this chain; the iterative one needs a few hundred KiB.
	grew := int64(after.StackInuse) - int64(before.StackInuse)
	require.Less(t, grew, int64(8<<20), "the assembler must not grow the stack with the chain depth")
}

// TestAssembleCapsTraceSpans is the R1-015 cap regression test: the assembler
// keeps at most MaxTraceSpans spans, the earliest ones, and reports truncation.
func TestAssembleCapsTraceSpans(t *testing.T) {
	n := querydomain.MaxTraceSpans + 100
	spans := make([]tracingdomain.Span, 0, n)
	for i := 0; i < n; i++ {
		id := kernel.SpanID(fmt.Sprintf("%016x", i+1))
		spans = append(spans, span(id, "", "svc", int64(i), 10))
	}
	tr := querydomain.AssembleTrace(testTraceID, spans)
	require.True(t, tr.Truncated)
	require.Equal(t, querydomain.MaxTraceSpans, tr.SpanCount)
	require.Len(t, tr.Spans, querydomain.MaxTraceSpans)
	// The earliest spans (the trace start) are the ones kept.
	require.Equal(t, kernel.SpanID(fmt.Sprintf("%016x", 1)), tr.Spans[0].Span.SpanID)
}
