// Package golog is the goLogs Go SDK: a log/slog handler, a distributed
// tracing API and a batching HTTP transport that reports to the goLogs
// Collector (see docs/protocol.md).
//
// The SDK never blocks, panics or returns runtime errors to the host
// application: log records and spans are handed to a bounded in-memory queue
// and delivered by a single background sender goroutine.
package golog

const (
	// Version is the SDK version reported in the "sdk" resource field and in
	// the User-Agent header.
	Version = "0.1.0"

	sdkName          = "golog-go"
	sdkResourceValue = sdkName + "/" + Version
	langResource     = "go"

	logsPath  = "/api/v1/ingest/logs"
	spansPath = "/api/v1/ingest/spans"
)
