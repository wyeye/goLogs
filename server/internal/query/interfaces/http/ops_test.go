package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// newOpsHandler builds a handler with an OpsAPI fake.
func newOpsHandler(t *testing.T) (*Handler, *fakeOpsAPI) {
	t.Helper()
	deps := &testDeps{logs: &fakeLogsAPI{}, traces: &fakeTracesAPI{}, catalog: &fakeCatalogAPI{}, ops: &fakeOpsAPI{}}
	deps.ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		return nil, nil
	}
	h, err := New(Config{Clock: kernel.NewFakeClock(fixedNow)}, Deps{
		Logs: deps.logs, Traces: deps.traces, Catalog: deps.catalog, Ops: deps.ops,
	})
	require.NoError(t, err)
	return h, deps.ops
}

func TestListChunks(t *testing.T) {
	h, ops := newOpsHandler(t)
	from := fixedNow.Add(-3 * time.Hour).UnixMicro()
	to := fixedNow.Add(-30 * time.Minute).UnixMicro()
	ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		return []ChunkDTO{{
			SegmentID: "seg-1", Kind: "span", Service: "order-svc", BucketStartUS: from,
			MinTsUS: from, MaxTsUS: to, Rows: 10, RawBytes: 1000, StoredBytes: 200,
			S3Key: "spans/order-svc/x.glseg", State: "COMMITTED",
		}}, nil
	}

	rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?kind=SPAN&service=order-svc&service=pay-svc&from=%d&to=%d", from/1000, to/1000))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

	require.Equal(t, loggingdomain.SegmentSpan, ops.lastKind)
	require.Equal(t, []string{"order-svc", "pay-svc"}, ops.lastServices)
	require.Equal(t, from, ops.lastRange.FromUS())
	require.Equal(t, to, ops.lastRange.ToUS())

	var body ChunkListResponse
	require.NoError(t, decodeJSON(rec, &body))
	require.Len(t, body.Items, 1)
	require.Equal(t, "seg-1", body.Items[0].SegmentID)
	require.Equal(t, from, body.Window.FromUS)
	require.Equal(t, to, body.Window.ToUS)
	require.False(t, body.Window.Clamped)
	require.Empty(t, body.Warnings)
}

func TestListChunksDefaultsAndEmpty(t *testing.T) {
	h, ops := newOpsHandler(t)
	from := fixedNow.Add(-time.Hour).UnixMicro()
	to := fixedNow.UnixMicro()
	rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from/1000, to/1000))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, loggingdomain.SegmentLog, ops.lastKind, "kind defaults to log")
	require.Empty(t, ops.lastServices)
	var body ChunkListResponse
	require.NoError(t, decodeJSON(rec, &body))
	require.NotNil(t, body.Items, "an empty manifest is [] and not null")
	require.Empty(t, body.Items)
	require.NotNil(t, body.Warnings)
}

func TestListChunksTruncatesLargeManifests(t *testing.T) {
	h, ops := newOpsHandler(t)
	from := fixedNow.Add(-time.Hour).UnixMicro()
	to := fixedNow.UnixMicro()
	ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		items := make([]ChunkDTO, MaxOpsChunks+100)
		for i := range items {
			items[i] = ChunkDTO{SegmentID: fmt.Sprintf("seg-%d", i)}
		}
		return items, nil
	}
	rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from/1000, to/1000))
	require.Equal(t, http.StatusOK, rec.Code)
	var body ChunkListResponse
	require.NoError(t, decodeJSON(rec, &body))
	require.Len(t, body.Items, MaxOpsChunks)
}

func TestListChunksWindowRules(t *testing.T) {
	h, _ := newOpsHandler(t)
	nowMS := fixedNow.UnixMilli()

	t.Run("window above 24h", func(t *testing.T) {
		rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d",
			nowMS-26*3600*1000, nowMS-3600*1000))
		body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeTooLarge)
		require.Equal(t, float64(86400), body.Error.Details["max_window_seconds"])
	})

	t.Run("exactly 24h is accepted", func(t *testing.T) {
		rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d",
			nowMS-24*3600*1000, nowMS))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})

	t.Run("window out of retention", func(t *testing.T) {
		rec := serve(h, http.MethodGet, "/api/v1/ops/chunks?from=1577836800000&to=1577840400000")
		body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeOutOfRetention)
		require.Positive(t, body.Error.Details["retention_from_us"])
	})

	t.Run("partial overlap is clamped and warned", func(t *testing.T) {
		policy, err := newOpsWindowPolicy(nil)
		require.NoError(t, err)
		floor := policy.RetentionFromUS(fixedNow)
		from, to := floor-3600e6, floor+3600e6
		h, ops := newOpsHandler(t)
		rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from/1000, to/1000))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Equal(t, floor, ops.lastRange.FromUS(), "the query is clamped to the retention floor")
		var body ChunkListResponse
		require.NoError(t, decodeJSON(rec, &body))
		require.True(t, body.Window.Clamped)
		require.Equal(t, []queryapp.WarningCode{queryapp.WarningWindowClamped}, body.Warnings)
	})
}

func TestListChunksValidation(t *testing.T) {
	h, _ := newOpsHandler(t)
	from := fixedNow.Add(-time.Hour).UnixMicro() / 1000
	to := fixedNow.UnixMicro() / 1000
	for _, tc := range []struct {
		name      string
		target    string
		wantCode  string
		wantParam string
	}{
		{"missing range", "/api/v1/ops/chunks", httpx.CodeTimeRangeRequired, ""},
		{"invalid kind", fmt.Sprintf("/api/v1/ops/chunks?kind=trace&from=%d&to=%d", from, to), httpx.CodeInvalidParam, "kind"},
		{"comma services", fmt.Sprintf("/api/v1/ops/chunks?service=a,b&from=%d&to=%d", from, to), httpx.CodeInvalidParam, "service"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := serve(h, http.MethodGet, tc.target)
			body := requireAPIError(t, rec, http.StatusBadRequest, tc.wantCode)
			if tc.wantParam != "" {
				require.Equal(t, tc.wantParam, body.Error.Details["param"])
			}
		})
	}
}

func TestListChunksBackendError(t *testing.T) {
	h, ops := newOpsHandler(t)
	ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		return nil, fmt.Errorf("%w: manifest table is gone", queryapp.ErrUnavailable)
	}
	from := fixedNow.Add(-time.Hour).UnixMicro() / 1000
	to := fixedNow.UnixMicro() / 1000
	rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from, to))
	requireAPIError(t, rec, http.StatusServiceUnavailable, httpx.CodeBackendUnavailable)
}

func TestChunkStateNames(t *testing.T) {
	require.Equal(t, "COMMITTED", chunkStateName(loggingdomain.ChunkCommitted))
	require.Equal(t, "COMPACTED", chunkStateName(loggingdomain.ChunkCompacted))
	require.Equal(t, "EXPIRED", chunkStateName(loggingdomain.ChunkExpired))
	require.Equal(t, "UNKNOWN", chunkStateName(loggingdomain.ChunkState(99)))
	require.Equal(t, "log", loggingdomain.SegmentLog.String())
}

func TestOpsWindowPolicyIsBuilt(t *testing.T) {
	policy, err := newOpsWindowPolicy(nil)
	require.NoError(t, err)
	require.Equal(t, MaxOpsWindow, policy.MaxWindow(querydomain.KindStats))
}

// TestListChunksUsesConfiguredRetention covers HI-08: /ops/chunks must use the
// deployment's retention (cold_days), not the built-in 180-day default.
func TestListChunksUsesConfiguredRetention(t *testing.T) {
	base := querydomain.MustWindowPolicy(querydomain.WindowPolicyConfig{HotDays: 1, ColdDays: 30})
	deps := &testDeps{logs: &fakeLogsAPI{}, traces: &fakeTracesAPI{}, catalog: &fakeCatalogAPI{}, ops: &fakeOpsAPI{}}
	deps.ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		return nil, nil
	}
	h, err := New(Config{Clock: kernel.NewFakeClock(fixedNow), Policy: base}, Deps{
		Logs: deps.logs, Traces: deps.traces, Catalog: deps.catalog, Ops: deps.ops,
	})
	require.NoError(t, err)

	// Forty days old: outside the configured 30-day retention, inside the
	// built-in 180-day default.
	from := fixedNow.Add(-40 * 24 * time.Hour)
	to := from.Add(time.Hour)
	rec := serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from.UnixMilli(), to.UnixMilli()))
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeOutOfRetention)
	require.Equal(t, float64(base.RetentionFloorUS(querydomain.KindStats, fixedNow)), body.Error.Details["retention_from_us"])

	// Twenty days old is inside the configured retention.
	from = fixedNow.Add(-20 * 24 * time.Hour)
	to = from.Add(time.Hour)
	rec = serve(h, http.MethodGet, fmt.Sprintf("/api/v1/ops/chunks?from=%d&to=%d", from.UnixMilli(), to.UnixMilli()))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}
