package application

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The expected JSON below is hand-written from the contract in
// web/src/api/types.ts and the sample payloads of web/mock.

func strPtr(s string) *string { return &s }

func TestLogSearchResponseJSON(t *testing.T) {
	resp := SearchLogsResponse{
		Items: []LogRecordDTO{{
			ID:       "7280000000000001",
			TsUS:     1735689601000000,
			RecvUS:   1735689601000500,
			Level:    "ERROR",
			Service:  "order-svc",
			Instance: "pod-1",
			TraceID:  "4bf92f3577b34da6a3ce929d0e0e4736",
			SpanID:   "00f067aa0ba902b7",
			Logger:   "c.a.O",
			Caller:   "O.java:1",
			Msg:      "create order failed",
			Fields:   map[string]any{"order_id": "10086", "latency_ms": 42},
			Error:    &LogErrorDTO{Type: "java.sql.SQLTimeoutException", Message: "query timed out after 3000ms"},
			Flags:    kernel.Flags(kernel.FlagTsSkewed),
		}},
		NextCursor: strPtr("eyJ2IjoxfQ.c2ln"),
		Window:     QueryWindow{FromUS: 1735689600000000, ToUS: 1735689660000000},
		Stats: QueryStats{
			Path:            "cold",
			ScannedSegments: 12,
			ScannedBytes:    83886080,
			PrunedSegments:  340,
			ElapsedMS:       820,
		},
		Warnings:  []WarningCode{WarningRecentGap},
		RecentGap: &RecentGapDTO{FromUS: 1735689300000000, ToUS: 1735689600000000, MinLevel: "WARN"},
	}
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "items": [{
	    "id": "7280000000000001",
	    "ts_us": 1735689601000000,
	    "recv_us": 1735689601000500,
	    "level": "ERROR",
	    "service": "order-svc",
	    "instance": "pod-1",
	    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
	    "span_id": "00f067aa0ba902b7",
	    "logger": "c.a.O",
	    "caller": "O.java:1",
	    "msg": "create order failed",
	    "fields": {"order_id": "10086", "latency_ms": 42},
	    "error": {"type": "java.sql.SQLTimeoutException", "message": "query timed out after 3000ms"},
	    "flags": {"ts_skewed": true}
	  }],
	  "next_cursor": "eyJ2IjoxfQ.c2ln",
	  "window": {"from_us": 1735689600000000, "to_us": 1735689660000000, "clamped": false},
	  "stats": {"path": "cold", "scanned_segments": 12, "scanned_bytes": 83886080,
	            "pruned_segments": 340, "elapsed_ms": 820, "scan_truncated": false},
	  "warnings": ["recent_gap"],
	  "recent_gap": {"from_us": 1735689300000000, "to_us": 1735689600000000, "min_level": "WARN"}
	}`, string(b))
}

func TestLogRecordJSONRequiredFields(t *testing.T) {
	// The UI type marks instance, trace_id, span_id, msg and error as always
	// present; empty values are emitted instead of being omitted.
	dto := NewLogRecordDTO(logRecordFixture())
	b, err := json.Marshal(dto)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "id": "7280000000000001",
	  "ts_us": 1735689601000000,
	  "level": "INFO",
	  "service": "order-svc",
	  "instance": "",
	  "trace_id": "",
	  "span_id": "",
	  "msg": "hello",
	  "error": null,
	  "flags": {}
	}`, string(b))
}

func TestLogRecordJSONFlags(t *testing.T) {
	rec := logRecordFixture()
	rec.Flags = kernel.FlagTruncated | kernel.FlagTsSkewed
	b, err := json.Marshal(NewLogRecordDTO(rec))
	require.NoError(t, err)
	require.Contains(t, string(b), `"flags":{"ts_skewed":true,"truncated":true}`)
}

func TestSearchResponseEmptyCollections(t *testing.T) {
	resp := SearchLogsResponse{
		Items:    []LogRecordDTO{},
		Window:   QueryWindow{FromUS: 1, ToUS: 2},
		Stats:    QueryStats{Path: "hot"},
		Warnings: []WarningCode{},
	}
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "items": [],
	  "next_cursor": null,
	  "window": {"from_us": 1, "to_us": 2, "clamped": false},
	  "stats": {"path": "hot", "scanned_segments": 0, "elapsed_ms": 0, "scan_truncated": false},
	  "warnings": []
	}`, string(b))
	require.NotContains(t, string(b), "recent_gap")
}

func TestTraceDetailJSON(t *testing.T) {
	resp := TraceDetailResponse{
		TraceID:     "4bf92f3577b34da6a3ce929d0e0e4736",
		StartUS:     1735689600100000,
		DurationUS:  53456,
		SpanCount:   2,
		Services:    []string{"gateway", "order-svc"},
		Status:      "ERROR",
		Incomplete:  false,
		OrphanCount: 0,
		Spans: []SpanDTO{
			{
				SpanID: "00f067aa0ba902b7", ParentSpanID: "", Service: "gateway",
				Instance: "pod-1", Name: "POST /orders", Kind: "SERVER",
				StartUS: 1735689600100000, DurationUS: 53456, SelfUS: 12000,
				OffsetUS: 0, Depth: 0, Status: "ERROR", StatusMessage: "boom",
				Attrs: map[string]any{"http.method": "POST"},
			},
			{
				SpanID: "00f067aa0ba902b8", ParentSpanID: "00f067aa0ba902b7", Service: "order-svc",
				Instance: "pod-1", Name: "db.query", Kind: "CLIENT",
				StartUS: 1735689600120000, DurationUS: 4000, SelfUS: 4000,
				OffsetUS: 20000, Depth: 1, Status: "OK",
			},
		},
		ServiceStats: []ServiceStatDTO{
			{Service: "gateway", SpanCount: 1, ErrorCount: 1, BusyUS: 12000},
		},
		Edges: []TraceEdgeDTO{
			{From: "gateway", To: "order-svc", Calls: 1, TotalUS: 4000},
		},
		UnreportedCalls: []UnreportedCallDTO{
			{SpanID: "00f067aa0ba902b9", Service: "order-svc", Name: "GET /payments", Peer: "pay-svc"},
		},
		Stats: TraceStatsDTO{Path: "mixed", ScannedSegments: 30, ElapsedMS: 640},
	}
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
	  "start_us": 1735689600100000,
	  "duration_us": 53456,
	  "span_count": 2,
	  "services": ["gateway", "order-svc"],
	  "status": "ERROR",
	  "incomplete": false,
	  "orphan_count": 0,
	  "spans": [
	    {"span_id": "00f067aa0ba902b7", "parent_span_id": "", "service": "gateway",
	     "instance": "pod-1", "name": "POST /orders", "kind": "SERVER",
	     "start_us": 1735689600100000, "duration_us": 53456, "self_us": 12000,
	     "offset_us": 0, "depth": 0, "status": "ERROR", "status_message": "boom",
	     "attrs": {"http.method": "POST"}},
	    {"span_id": "00f067aa0ba902b8", "parent_span_id": "00f067aa0ba902b7", "service": "order-svc",
	     "instance": "pod-1", "name": "db.query", "kind": "CLIENT",
	     "start_us": 1735689600120000, "duration_us": 4000, "self_us": 4000,
	     "offset_us": 20000, "depth": 1, "status": "OK"}
	  ],
	  "service_stats": [{"service": "gateway", "span_count": 1, "error_count": 1, "busy_us": 12000}],
	  "edges": [{"from": "gateway", "to": "order-svc", "calls": 1, "errors": 0, "total_us": 4000}],
	  "unreported_calls": [{"span_id": "00f067aa0ba902b9", "service": "order-svc",
	                        "name": "GET /payments", "peer": "pay-svc"}],
	  "stats": {"path": "mixed", "scanned_segments": 30, "elapsed_ms": 640}
	}`, string(b))

	// Warnings is additive: it disappears when empty.
	require.NotContains(t, string(b), "warnings")
}

func TestTraceListResponseJSON(t *testing.T) {
	spanCount, errorCount := 3, 1
	services := []string{"gateway", "order-svc"}
	resp := TraceListResponse{
		Items: []TraceSummaryDTO{{
			TraceID:     "4bf92f3577b34da6a3ce929d0e0e4736",
			RootService: "gateway",
			RootName:    "POST /orders",
			StartUS:     1735689600100000,
			DurationUS:  53456,
			Status:      "ERROR",
			SpanCount:   &spanCount,
			Services:    &services,
			ErrorCount:  &errorCount,
		}},
		Window:   QueryWindow{FromUS: 1, ToUS: 2, Clamped: true},
		Stats:    QueryStats{Path: "hot", ElapsedMS: 7},
		Warnings: []WarningCode{WarningWindowClamped},
	}
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "items": [{
	    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
	    "root_service": "gateway",
	    "root_name": "POST /orders",
	    "start_us": 1735689600100000,
	    "duration_us": 53456,
	    "status": "ERROR",
	    "span_count": 3,
	    "services": ["gateway", "order-svc"],
	    "error_count": 1
	  }],
	  "next_cursor": null,
	  "window": {"from_us": 1, "to_us": 2, "clamped": true},
	  "stats": {"path": "hot", "scanned_segments": 0, "elapsed_ms": 7, "scan_truncated": false},
	  "warnings": ["window_clamped"]
	}`, string(b))

	// Without a hot aggregate the three summary fields are omitted, not zeroed.
	plain, err := json.Marshal(TraceSummaryDTO{TraceID: "abc", Status: "OK"})
	require.NoError(t, err)
	require.NotContains(t, string(plain), "span_count")
	require.NotContains(t, string(plain), "services")
	require.NotContains(t, string(plain), "error_count")
}

func TestLogContextResponseJSON(t *testing.T) {
	resp := LogContextResponse{
		AnchorID: "7280000000000001",
		Scope:    ScopeService,
		Window:   QueryWindow{FromUS: 10, ToUS: 20},
		Items:    []LogRecordDTO{NewLogRecordDTO(logRecordFixture())},
	}
	b, err := json.Marshal(resp)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "anchor_id": "7280000000000001",
	  "scope": "service",
	  "window": {"from_us": 10, "to_us": 20, "clamped": false},
	  "items": [{
	    "id": "7280000000000001", "ts_us": 1735689601000000, "level": "INFO",
	    "service": "order-svc", "instance": "", "trace_id": "", "span_id": "",
	    "msg": "hello", "error": null, "flags": {}
	  }]
	}`, string(b))
}

func TestCatalogResponseJSON(t *testing.T) {
	service := "order-svc"
	overview := StatsOverviewResponse{
		Step:     "1h",
		Service:  &service,
		Series:   []StatsPointDTO{{TsUS: 1735689600000000, LogCount: 10, Bytes: 2048, WarnCount: 1, ErrorCount: 2}},
		Window:   QueryWindow{FromUS: 1735689600000000, ToUS: 1735689660000000},
		Warnings: []WarningCode{},
	}
	b, err := json.Marshal(overview)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "step": "1h",
	  "service": "order-svc",
	  "series": [{"ts_us": 1735689600000000, "log_count": 10, "bytes": 2048, "warn_count": 1, "error_count": 2}],
	  "window": {"from_us": 1735689600000000, "to_us": 1735689660000000, "clamped": false},
	  "warnings": []
	}`, string(b))

	list := ServiceListResponse{Items: []ServiceSummaryDTO{}, Window: QueryWindow{FromUS: 1, ToUS: 2}, Warnings: []WarningCode{}}
	b, err = json.Marshal(list)
	require.NoError(t, err)
	require.JSONEq(t, `{"items": [], "window": {"from_us": 1, "to_us": 2, "clamped": false}, "warnings": []}`, string(b))

	instances := InstanceListResponse{Service: "order-svc", Items: []InstanceSummaryDTO{{
		Name: "pod-1", Host: "node-1", Version: "1.4.2", Lang: "java", SDK: "golog-java/0.1.0",
		LastSeenUS: 1735689600000000, LogCount: 12,
	}}}
	b, err = json.Marshal(instances)
	require.NoError(t, err)
	require.JSONEq(t, `{
	  "service": "order-svc",
	  "items": [{"name": "pod-1", "host": "node-1", "version": "1.4.2", "lang": "java",
	             "sdk": "golog-java/0.1.0", "last_seen_us": 1735689600000000, "log_count": 12}]
	}`, string(b))
}

// logRecordFixture is a minimal domain record used by the golden DTO tests.
func logRecordFixture() loggingdomain.LogRecord {
	return loggingdomain.LogRecord{
		ID:      kernel.RecordID(7280000000000001),
		TsUS:    1735689601000000,
		Level:   kernel.LevelInfo,
		Service: "order-svc",
		Msg:     "hello",
	}
}
