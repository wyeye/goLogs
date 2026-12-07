package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// newLogsHandler returns a handler whose LogsAPI succeeds with an empty page.
func newLogsHandler(t *testing.T, configure func(*Config)) (*Handler, *fakeLogsAPI) {
	t.Helper()
	h, deps := newTestHandler(t, configure)
	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return queryapp.SearchLogsResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	return h, deps.logs
}

func TestSearchLogsParameters(t *testing.T) {
	const base = "/api/v1/logs"
	wideFrom := int64(fixedNow.Add(-time.Hour).UnixMilli())
	wideTo := int64(fixedNow.UnixMilli())

	tests := []struct {
		name      string
		target    string
		wantCode  string
		wantParam string
	}{
		{
			name:     "both times missing",
			target:   base,
			wantCode: httpx.CodeTimeRangeRequired,
		},
		{
			name:     "to missing",
			target:   base + "?from=" + itoa(wideFrom),
			wantCode: httpx.CodeTimeRangeRequired,
		},
		{
			name:     "unparsable time",
			target:   base + "?from=yesterday&to=" + itoa(wideTo),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:     "from equals to",
			target:   base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideFrom),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:     "from after to",
			target:   base + "?from=" + itoa(wideTo) + "&to=" + itoa(wideFrom),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:     "ambiguous small integer is rejected instead of guessed",
			target:   base + "?from=1735689600&to=" + itoa(wideTo),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:     "negative integer is rejected",
			target:   base + "?from=-1735689600000&to=" + itoa(wideTo),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:     "timestamp without offset is rejected",
			target:   base + "?from=2025-01-01T10:00:00&to=" + itoa(wideTo),
			wantCode: httpx.CodeTimeRangeInvalid,
		},
		{
			name:      "invalid level_min",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&level_min=LOUD",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "level_min",
		},
		{
			name:      "comma separated services are rejected",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&service=a,b",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "service",
		},
		{
			name:      "too many services",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + manyServices(MaxServeServices+1),
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "service",
		},
		{
			name:      "malformed trace_id",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&trace_id=xyz",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "trace_id",
		},
		{
			name:      "span_id without trace_id",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&span_id=00f0123456789abc",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "span_id",
		},
		{
			name:      "malformed span_id",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&trace_id=4bf92f3577b34da6a3ce929d0e0e4736&span_id=zz",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "span_id",
		},
		{
			name:      "invalid order",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&order=newest",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "order",
		},
		{
			name:      "limit zero",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&limit=0",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "limit",
		},
		{
			name:      "limit above the maximum",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&limit=1001",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "limit",
		},
		{
			name:      "non numeric limit",
			target:    base + "?from=" + itoa(wideFrom) + "&to=" + itoa(wideTo) + "&limit=ten",
			wantCode:  httpx.CodeInvalidParam,
			wantParam: "limit",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newLogsHandler(t, nil)
			rec := serve(h, http.MethodGet, tc.target)
			body := requireAPIError(t, rec, http.StatusBadRequest, tc.wantCode)
			if tc.wantParam != "" {
				require.Equal(t, tc.wantParam, body.Error.Details["param"])
			}
			if tc.wantCode == httpx.CodeTimeRangeRequired {
				require.ElementsMatch(t, currentMissing(tc.target), body.Error.Details["required"])
			}
		})
	}
}

// currentMissing returns the from/to parameters missing from target.
func currentMissing(target string) []any {
	var missing []any
	if !strings.Contains(target, "from=") {
		missing = append(missing, "from")
	}
	if !strings.Contains(target, "to=") {
		missing = append(missing, "to")
	}
	return missing
}

// itoa formats an int64 the way a UI sends epoch milliseconds.
func itoa(v int64) string { return fmt.Sprintf("%d", v) }

// manyServices returns n distinct service query parameters.
func manyServices(n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "&service=svc-%d", i)
	}
	return b.String()
}

func TestSearchLogsParsesTimeFormats(t *testing.T) {
	h, logs := newLogsHandler(t, nil)

	rec := serve(h, http.MethodGet,
		"/api/v1/logs?from=2025-01-01T10:00:00%2B08:00&to=1735700000000&limit=5")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	require.Equal(t, httpxContentTypeJSON, rec.Header().Get("Content-Type"))

	// 2025-01-01T10:00:00+08:00 == 2025-01-01T02:00:00Z.
	require.Equal(t, time.Date(2025, 1, 1, 2, 0, 0, 0, time.UTC).UnixMicro(), logs.lastSearch.Range.FromUS())
	require.Equal(t, int64(1735700000000)*1000, logs.lastSearch.Range.ToUS())
	require.Equal(t, 5, logs.lastSearch.Limit)
}

func TestSearchLogsDefaultsAndFilters(t *testing.T) {
	h, logs := newLogsHandler(t, nil)
	from, to := itoa(int64(fixedNow.Add(-time.Hour).UnixMilli())), itoa(int64(fixedNow.UnixMilli()))

	rec := serve(h, http.MethodGet, "/api/v1/logs?from="+from+"&to="+to+
		"&service=order-svc&service=order-svc&service=pay-svc&instance=pod-1&level_min=trace"+
		"&q=%20&trace_id=4BF92F3577B34DA6A3CE929D0E0E4736&span_id=00F067AA0BA902B7&order=ASC&limit=7")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	req := logs.lastSearch
	require.Equal(t, []string{"order-svc", "pay-svc"}, req.Services, "duplicates collapse, order is kept")
	require.Equal(t, "pod-1", req.Instance)
	require.Equal(t, kernel.LevelDebug, req.LevelMin, "TRACE is an alias of DEBUG")
	require.Equal(t, "", req.Q, "whitespace-only q means no keyword filter")
	require.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", req.TraceID)
	require.Equal(t, "00f067aa0ba902b7", req.SpanID)
	require.Equal(t, "asc", req.Order)
	require.Equal(t, 7, req.Limit)
	require.Equal(t, "", req.Cursor)
}

func TestSearchLogsCursorAndDefaultLevel(t *testing.T) {
	h, logs := newLogsHandler(t, nil)
	from, to := itoa(int64(fixedNow.Add(-time.Hour).UnixMilli())), itoa(int64(fixedNow.UnixMilli()))
	rec := serve(h, http.MethodGet, "/api/v1/logs?from="+from+"&to="+to+"&cursor=abc123")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "abc123", logs.lastSearch.Cursor)
	require.Equal(t, kernel.Level(0), logs.lastSearch.LevelMin, "unset level_min is left to the application default")
	require.Equal(t, 0, logs.lastSearch.Limit, "unset limit is left to the application default")
}

func TestSearchLogsApplicationErrorMapping(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantCode    string
		wantDetails map[string]any
		wantMessage string
	}{
		{
			name: "window too large",
			err: &querydomain.WindowError{
				Code: querydomain.CodeTimeRangeTooLarge, Kind: querydomain.KindLogsCold,
				MaxWindow: 24 * time.Hour, Window: 48 * time.Hour,
			},
			wantStatus:  http.StatusBadRequest,
			wantCode:    httpx.CodeTimeRangeTooLarge,
			wantDetails: map[string]any{"max_window_seconds": float64(86400)},
		},
		{
			name: "window out of retention",
			err: &querydomain.WindowError{
				Code: querydomain.CodeTimeRangeOutOfRetention, Kind: querydomain.KindLogsCold,
				RetentionFromUS: 1735689600000000,
			},
			wantStatus:  http.StatusBadRequest,
			wantCode:    httpx.CodeTimeRangeOutOfRetention,
			wantDetails: map[string]any{"retention_from_us": float64(1735689600000000)},
		},
		{
			name: "scan budget exceeded",
			err: &kernel.BudgetExceededError{
				EstimatedBytes: 1 << 40, EstimatedSegments: 9000,
				Budget: kernel.ScanBudget{MaxBytes: 5 << 30, MaxSegments: 5000},
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   httpx.CodeScanBudgetExceeded,
			wantDetails: map[string]any{
				"estimated_bytes":    float64(1 << 40),
				"estimated_segments": float64(9000),
				"budget": map[string]any{
					"max_bytes": float64(5 << 30), "max_segments": float64(5000),
				},
			},
		},
		{
			name:       "invalid cursor",
			err:        fmt.Errorf("%w: bad signature", queryapp.ErrInvalidCursor),
			wantStatus: http.StatusBadRequest,
			wantCode:   httpx.CodeInvalidCursor,
		},
		{
			name:       "hint required",
			err:        fmt.Errorf("%w: log 42", queryapp.ErrHintRequired),
			wantStatus: http.StatusBadRequest,
			wantCode:   httpx.CodeInvalidParam,
			wantDetails: map[string]any{
				"required": []any{"service", "ts_us"},
			},
		},
		{
			name:       "invalid request",
			err:        fmt.Errorf("%w: limit must be 1..1000", queryapp.ErrInvalidRequest),
			wantStatus: http.StatusBadRequest,
			wantCode:   httpx.CodeInvalidParam,
		},
		{
			name:       "contains requires a service",
			err:        queryapp.ErrServiceRequired,
			wantStatus: http.StatusBadRequest,
			wantCode:   httpx.CodeInvalidParam,
			wantDetails: map[string]any{
				"required": []any{"service"},
			},
		},
		{
			name:       "not found",
			err:        fmt.Errorf("%w: log 42", queryapp.ErrNotFound),
			wantStatus: http.StatusNotFound,
			wantCode:   httpx.CodeNotFound,
		},
		{
			name:       "deadline exceeded",
			err:        fmt.Errorf("query: cold search: %w", context.DeadlineExceeded),
			wantStatus: http.StatusGatewayTimeout,
			wantCode:   httpx.CodeQueryTimeout,
		},
		{
			name:       "cancelled",
			err:        context.Canceled,
			wantStatus: http.StatusGatewayTimeout,
			wantCode:   httpx.CodeQueryTimeout,
		},
		{
			name:        "backend unavailable",
			err:         fmt.Errorf("%w: mysql is down", queryapp.ErrUnavailable),
			wantStatus:  http.StatusServiceUnavailable,
			wantCode:    httpx.CodeBackendUnavailable,
			wantMessage: "a backend required by the query is unavailable",
		},
		{
			name:        "time range sentinels from the application",
			err:         kernel.ErrTimeRangeRequired,
			wantStatus:  http.StatusBadRequest,
			wantCode:    httpx.CodeTimeRangeRequired,
			wantDetails: map[string]any{"required": []any{"from", "to"}},
		},
		{
			name:        "unexpected error is internal and generic",
			err:         errors.New("kaboom: secret dsn user:pass"),
			wantStatus:  http.StatusInternalServerError,
			wantCode:    httpx.CodeInternal,
			wantMessage: "internal server error",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, deps := newTestHandler(t, nil)
			deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
				return queryapp.SearchLogsResponse{}, tc.err
			}
			rec := serve(h, http.MethodGet, "/api/v1/logs?from=1735689600000&to=1735689700000")
			body := requireAPIError(t, rec, tc.wantStatus, tc.wantCode)
			for key, want := range tc.wantDetails {
				require.Equal(t, want, body.Error.Details[key], "details.%s", key)
			}
			if tc.wantMessage != "" {
				require.Equal(t, tc.wantMessage, body.Error.Message)
			}
			if tc.wantCode == httpx.CodeInternal {
				require.NotContains(t, rec.Body.String(), "secret dsn", "internal details must stay in the logs")
				require.Nil(t, body.Error.Details)
			}
		})
	}
}

// TestQueryBusyMapsTo429 pins Q2 requirement 4 at the HTTP boundary: a cold
// read that could not get a process-wide gate slot within query.queue_timeout is
// retryable, so every query endpoint answers 429 QUERY_BUSY with Retry-After
// (docs/api.md §1) instead of a 503, an infinite wait or a degraded result.
func TestQueryBusyMapsTo429(t *testing.T) {
	busy := func(op string) error {
		return fmt.Errorf("query: %s: %w", op, queryapp.ErrQueryBusy)
	}

	t.Run("search", func(t *testing.T) {
		h, deps := newTestHandler(t, nil)
		deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
			return queryapp.SearchLogsResponse{}, busy("cold log search")
		}
		rec := serve(h, http.MethodGet, "/api/v1/logs?from=1735689600000&to=1735689700000")
		requireAPIError(t, rec, http.StatusTooManyRequests, httpx.CodeQueryBusy)
		require.Equal(t, "1", rec.Header().Get("Retry-After"))
	})

	t.Run("get by id", func(t *testing.T) {
		h, deps := newTestHandler(t, nil)
		deps.logs.getByIDFn = func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error) {
			return queryapp.LogRecordDTO{}, busy("cold log lookup")
		}
		rec := serve(h, http.MethodGet, "/api/v1/logs/404512121657037879?service=order-svc&ts_us=1796443205274530")
		requireAPIError(t, rec, http.StatusTooManyRequests, httpx.CodeQueryBusy)
		require.Equal(t, "1", rec.Header().Get("Retry-After"))
	})

	t.Run("trace detail", func(t *testing.T) {
		h, deps := newTestHandler(t, nil)
		deps.traces.detailFn = func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
			return queryapp.TraceDetailResponse{}, busy("cold span lookup")
		}
		rec := serve(h, http.MethodGet, "/api/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736?from=1735689600000&to=1735698000000")
		requireAPIError(t, rec, http.StatusTooManyRequests, httpx.CodeQueryBusy)
		require.Equal(t, "1", rec.Header().Get("Retry-After"))
	})

	// A busy gate is not a backend outage: the mapping must not be shadowed by
	// the 503 branch, and the 429 response must not carry a Retry-After on the
	// other error codes.
	t.Run("other errors keep no Retry-After", func(t *testing.T) {
		h, deps := newTestHandler(t, nil)
		deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
			return queryapp.SearchLogsResponse{}, fmt.Errorf("%w: s3 is down", queryapp.ErrUnavailable)
		}
		rec := serve(h, http.MethodGet, "/api/v1/logs?from=1735689600000&to=1735689700000")
		requireAPIError(t, rec, http.StatusServiceUnavailable, httpx.CodeBackendUnavailable)
		require.Empty(t, rec.Header().Get("Retry-After"))
	})
}

func TestInternalErrorIsLoggedButNotExposed(t *testing.T) {
	var buf bytes.Buffer
	h, deps := newTestHandler(t, func(c *Config) {
		c.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return queryapp.SearchLogsResponse{}, errors.New("kaboom: dial tcp 10.0.0.1:3306 user=root password=secret")
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs?from=1735689600000&to=1735689700000")
	requireAPIError(t, rec, http.StatusInternalServerError, httpx.CodeInternal)
	require.NotContains(t, rec.Body.String(), "kaboom")
	require.NotContains(t, rec.Body.String(), "secret")
	require.Contains(t, buf.String(), "query: http handler failed")
	require.Contains(t, buf.String(), "kaboom", "the underlying error must reach the logs")
}

func TestQueryTimeoutIsApplied(t *testing.T) {
	h, deps := newTestHandler(t, func(c *Config) { c.QueryTimeout = 20 * time.Millisecond })
	deps.logs.searchFn = func(ctx context.Context, _ queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		<-ctx.Done()
		return queryapp.SearchLogsResponse{}, ctx.Err()
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs?from=1735689600000&to=1735689700000")
	requireAPIError(t, rec, http.StatusGatewayTimeout, httpx.CodeQueryTimeout)
}

func TestGetLog(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.getByIDFn = func(_ context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
		return queryapp.LogRecordDTO{ID: id.String(), Msg: "hello"}, nil
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs/404512121657037879?service=order-svc&ts_us=1796443205274530")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, kernel.RecordID(404512121657037879), deps.logs.lastID)
	require.Equal(t, "order-svc", deps.logs.lastService)
	require.Equal(t, int64(1796443205274530), deps.logs.lastTsUS)

	var body map[string]any
	require.NoError(t, decodeJSON(rec, &body))
	require.Equal(t, "hello", body["msg"])
	require.Contains(t, body, "error", "the always-present error field must be null")
	require.Nil(t, body["error"])
}

func TestGetLogInvalidParameters(t *testing.T) {
	tests := []struct {
		name      string
		target    string
		wantCode  string
		wantParam string
	}{
		{"invalid id", "/api/v1/logs/abc", httpx.CodeInvalidParam, "id"},
		{"zero id", "/api/v1/logs/0", httpx.CodeInvalidParam, "id"},
		{"invalid ts_us", "/api/v1/logs/42?ts_us=soon", httpx.CodeInvalidParam, "ts_us"},
		{"negative ts_us", "/api/v1/logs/42?ts_us=-5", httpx.CodeInvalidParam, "ts_us"},
		{"too small ts_us", "/api/v1/logs/42?ts_us=99999999999999", httpx.CodeInvalidParam, "ts_us"},
		{"overflowing ts_us", "/api/v1/logs/42?ts_us=9223372036854775807", httpx.CodeInvalidParam, "ts_us"},
		{"comma separated service", "/api/v1/logs/42?service=a,b", httpx.CodeInvalidParam, "service"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newTestHandler(t, nil)
			rec := serve(h, http.MethodGet, tc.target)
			body := requireAPIError(t, rec, http.StatusBadRequest, tc.wantCode)
			require.Equal(t, tc.wantParam, body.Error.Details["param"])
		})
	}
}

func TestGetLogHintRequired(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.getByIDFn = func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error) {
		return queryapp.LogRecordDTO{}, fmt.Errorf("%w: log 42", queryapp.ErrHintRequired)
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs/42")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.ElementsMatch(t, []any{"service", "ts_us"}, body.Error.Details["required"])
	require.Contains(t, body.Error.Details, "hint")
}

func TestGetLogContext(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.contextFn = func(_ context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
		return queryapp.LogContextResponse{AnchorID: req.ID.String(), Scope: req.Scope}, nil
	}
	rec := serve(h, http.MethodGet,
		"/api/v1/logs/42/context?service=order-svc&ts_us=1735689601000000&before=5&after=7&scope=service")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, kernel.RecordID(42), deps.logs.lastContext.ID)
	require.Equal(t, "order-svc", deps.logs.lastContext.Service)
	require.Equal(t, int64(1735689601000000), deps.logs.lastContext.TsUS)
	require.Equal(t, 5, deps.logs.lastContext.Before)
	require.Equal(t, 7, deps.logs.lastContext.After)
	require.Equal(t, "service", deps.logs.lastContext.Scope)
}

func TestGetLogContextDefaultsAndValidation(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.contextFn = func(context.Context, queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
		return queryapp.LogContextResponse{}, nil
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs/42/context")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 0, deps.logs.lastContext.Before)
	require.Equal(t, 0, deps.logs.lastContext.After)
	require.Equal(t, "", deps.logs.lastContext.Scope)

	for _, tc := range []struct {
		name      string
		target    string
		wantParam string
	}{
		{"before too large", "/api/v1/logs/42/context?before=201", "before"},
		{"after too large", "/api/v1/logs/42/context?after=201", "after"},
		{"before zero", "/api/v1/logs/42/context?before=0", "before"},
		{"after zero", "/api/v1/logs/42/context?after=0", "after"},
		{"invalid scope", "/api/v1/logs/42/context?scope=cluster", "scope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := serve(h, http.MethodGet, tc.target)
			body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
			require.Equal(t, tc.wantParam, body.Error.Details["param"])
		})
	}
}

func TestListTraces(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.traces.listFn = func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
		return queryapp.TraceListResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	rec := serve(h, http.MethodGet,
		"/api/v1/traces?from=1735689600000&to=1735776000000&service=order-svc&name=GET%20/api"+
			"&status=error&min_duration_ms=25&sort=duration_desc&limit=20&cursor=c1")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	req := deps.traces.lastList
	require.Equal(t, []string{"order-svc"}, req.Services)
	require.Empty(t, req.InvolvedServices)
	require.Equal(t, "GET /api", req.Name)
	require.Equal(t, "ERROR", req.Status)
	require.Equal(t, int64(25), req.MinDurationMS)
	require.Equal(t, "duration_desc", req.Sort)
	require.Equal(t, 20, req.Limit)
	require.Equal(t, "c1", req.Cursor)
}

// TestListTracesInvolvedService pins the involved_service parser: comma-separated
// and/or repeated values, trimmed and de-duplicated (docs/api.md §4.1).
func TestListTracesInvolvedService(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.traces.listFn = func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
		return queryapp.TraceListResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	base := "/api/v1/traces?from=1735689600000&to=1735776000000"

	rec := serve(h, http.MethodGet, base+"&involved_service=inventory-svc,pay-svc&involved_service=order-svc,inventory-svc")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"inventory-svc", "pay-svc", "order-svc"}, deps.traces.lastList.InvolvedServices)

	// An empty value (e.g. a trailing comma) is ignored, and the parameter is
	// independent of the root service filter.
	rec = serve(h, http.MethodGet, base+"&service=gateway&involved_service=inventory-svc,")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"inventory-svc"}, deps.traces.lastList.InvolvedServices)
	require.Equal(t, []string{"gateway"}, deps.traces.lastList.Services)

	// Too many distinct services (comma-separated values count separately).
	tooMany := ""
	for i := 0; i < MaxTraceServices+1; i++ {
		if i > 0 {
			tooMany += ","
		}
		tooMany += "svc-" + itoa(int64(i))
	}
	rec = serve(h, http.MethodGet, base+"&involved_service="+tooMany)
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "involved_service", body.Error.Details["param"])

	// The old service parameter still rejects commas.
	rec = serve(h, http.MethodGet, base+"&service=a,b")
	body = requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "service", body.Error.Details["param"])
}

func TestListTracesValidation(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	for _, tc := range []struct {
		name      string
		target    string
		wantCode  string
		wantParam string
	}{
		{"missing range", "/api/v1/traces", httpx.CodeTimeRangeRequired, ""},
		{"invalid status", "/api/v1/traces?from=1735689600000&to=1735776000000&status=BAD", httpx.CodeInvalidParam, "status"},
		{"invalid sort", "/api/v1/traces?from=1735689600000&to=1735776000000&sort=random", httpx.CodeInvalidParam, "sort"},
		{"min duration too large", "/api/v1/traces?from=1735689600000&to=1735776000000&min_duration_ms=999999999", httpx.CodeInvalidParam, "min_duration_ms"},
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

func TestGetTrace(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.traces.detailFn = func(_ context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
		return queryapp.TraceDetailResponse{TraceID: string(traceID)}, nil
	}
	rec := serve(h, http.MethodGet,
		"/api/v1/traces/4BF92F3577B34DA6A3CE929D0E0E4736?from=1735689600000&to=1735698000000")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736"), deps.traces.lastTrace)

	rec = serve(h, http.MethodGet, "/api/v1/traces/nope?from=1735689600000&to=1735698000000")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "trace_id", body.Error.Details["param"])

	rec = serve(h, http.MethodGet, "/api/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736")
	requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeRequired)
}

// TestGetTraceErrorMapping pins the trace detail error contract (HI-04): a
// cold backend failure is 503, an unknown trace is 404.
func TestGetTraceErrorMapping(t *testing.T) {
	const target = "/api/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736?from=1735689600000&to=1735698000000"
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"backend unavailable", fmt.Errorf("%w: s3 down", queryapp.ErrUnavailable), http.StatusServiceUnavailable, httpx.CodeBackendUnavailable},
		{"not found", fmt.Errorf("%w: trace", queryapp.ErrNotFound), http.StatusNotFound, httpx.CodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, deps := newTestHandler(t, nil)
			deps.traces.detailFn = func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
				return queryapp.TraceDetailResponse{}, tc.err
			}
			rec := serve(h, http.MethodGet, target)
			requireAPIError(t, rec, tc.wantStatus, tc.wantCode)
		})
	}
}

func TestListServicesAndInstances(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.catalog.listServicesFn = func(context.Context, kernel.TimeRange, *int64) (queryapp.ServiceListResponse, error) {
		return queryapp.ServiceListResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	deps.catalog.listInstancesFn = func(_ context.Context, name string) (queryapp.InstanceListResponse, error) {
		return queryapp.InstanceListResponse{Service: name}, nil
	}

	rec := serve(h, http.MethodGet, "/api/v1/services?from=1735689600000&to=1735776000000")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, int64(1735689600000)*1000, deps.catalog.lastCatalogRng.FromUS())

	rec = serve(h, http.MethodGet, "/api/v1/services/order-svc/instances")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "order-svc", deps.catalog.lastService)

	rec = serve(h, http.MethodGet, "/api/v1/services?to=1735776000000")
	requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeRequired)
}

func TestStatsOverview(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.catalog.statsFn = func(context.Context, kernel.TimeRange, string, string) (queryapp.StatsOverviewResponse, error) {
		return queryapp.StatsOverviewResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	rec := serve(h, http.MethodGet, "/api/v1/stats/overview?from=1735689600000&to=1735776000000&service=order-svc&step=1h")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "order-svc", deps.catalog.lastService)
	require.Equal(t, "1h", deps.catalog.lastStep)

	rec = serve(h, http.MethodGet, "/api/v1/stats/overview?from=1735689600000&to=1735776000000")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "1h", deps.catalog.lastStep, "step defaults to 1h")

	rec = serve(h, http.MethodGet, "/api/v1/stats/overview?from=1735689600000&to=1735776000000&step=5m")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "step", body.Error.Details["param"])
}

func TestNewValidatesDeps(t *testing.T) {
	cfg := Config{}
	if _, err := New(cfg, Deps{}); err == nil {
		t.Fatal("want error for missing deps")
	}
	if _, err := New(cfg, Deps{Logs: &fakeLogsAPI{}}); err == nil {
		t.Fatal("want error for missing Traces")
	}
	if _, err := New(cfg, Deps{Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}}); err == nil {
		t.Fatal("want error for missing Catalog")
	}
	if _, err := New(Config{QueryTimeout: -time.Second}, Deps{
		Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{},
	}); err == nil {
		t.Fatal("want error for negative QueryTimeout")
	}
	h, err := New(Config{}, Deps{Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{}})
	require.NoError(t, err)
	require.Equal(t, DefaultQueryTimeout, h.cfg.QueryTimeout)
	require.Equal(t, DefaultMaxLimit, h.cfg.MaxLimit)
	require.Equal(t, DefaultStreamWriteTimeout, h.cfg.StreamWriteTimeout)
	require.Equal(t, DefaultMaxStreams, h.cfg.MaxStreams)
	require.NotNil(t, h.cfg.Logger)
	require.NotNil(t, h.cfg.Clock)

	// A configured limit cannot exceed the domain hard cap: the effective limit
	// is min(config, hard cap) so the HTTP parser and the application agree.
	clamped, err := New(Config{MaxLimit: DefaultMaxLimit * 5}, Deps{
		Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{},
	})
	require.NoError(t, err)
	require.Equal(t, DefaultMaxLimit, clamped.cfg.MaxLimit)
}

func TestMaxLimitClampedToHardCap(t *testing.T) {
	const base = "/api/v1/logs"
	from := int64(fixedNow.Add(-time.Hour).UnixMilli())
	to := int64(fixedNow.UnixMilli())

	h, _ := newLogsHandler(t, func(c *Config) { c.MaxLimit = 50 })
	rec := serve(h, http.MethodGet, base+"?from="+itoa(from)+"&to="+itoa(to)+"&limit=50")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	rec = serve(h, http.MethodGet, base+"?from="+itoa(from)+"&to="+itoa(to)+"&limit=51")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "limit", body.Error.Details["param"])

	// Even when a direct Config bypasses config validation, the handler clamps
	// to the domain cap instead of forwarding an impossible page size.
	h, deps := newLogsHandler(t, func(c *Config) { c.MaxLimit = DefaultMaxLimit * 5 })
	require.Equal(t, DefaultMaxLimit, h.cfg.MaxLimit)
	rec = serve(h, http.MethodGet, base+"?from="+itoa(from)+"&to="+itoa(to)+"&limit="+itoa(int64(DefaultMaxLimit)))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.EqualValues(t, DefaultMaxLimit, deps.lastSearch.Limit)
}

func TestOptionalDepsAnswer503(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=order-svc")
	requireAPIError(t, rec, http.StatusServiceUnavailable, httpx.CodeBackendUnavailable)

	rec = serve(h, http.MethodGet, "/api/v1/ops/chunks?from=1735689600000&to=1735689700000")
	requireAPIError(t, rec, http.StatusServiceUnavailable, httpx.CodeBackendUnavailable)
}
