package application

import "github.com/wyeye/goLogs/server/pkg/kernel"

// EmptyLogsResponse is the answer of a log search whose service filter matches
// no service (for example an application without services): no storage is
// queried and the window echoes the request.
func EmptyLogsResponse(rng kernel.TimeRange) SearchLogsResponse {
	return SearchLogsResponse{
		Items:    []LogRecordDTO{},
		Window:   QueryWindow{FromUS: rng.FromUS(), ToUS: rng.ToUS()},
		Stats:    QueryStats{Path: "hot"},
		Warnings: []WarningCode{},
	}
}

// EmptyTracesResponse is EmptyLogsResponse for the trace list.
func EmptyTracesResponse(rng kernel.TimeRange) TraceListResponse {
	return TraceListResponse{
		Items:    []TraceSummaryDTO{},
		Window:   QueryWindow{FromUS: rng.FromUS(), ToUS: rng.ToUS()},
		Stats:    QueryStats{Path: "hot"},
		Warnings: []WarningCode{},
	}
}
