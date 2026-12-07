package indexer

import (
	"bytes"
	"encoding/json"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
)

// forEachLine calls fn for every non-empty NDJSON line of payload. A trailing
// carriage return (CRLF producers) is stripped. Blank lines are ignored.
func forEachLine(payload []byte, fn func(line []byte)) {
	for len(payload) > 0 {
		nl := bytes.IndexByte(payload, '\n')
		var line []byte
		if nl < 0 {
			line, payload = payload, nil
		} else {
			line, payload = payload[:nl], payload[nl+1:]
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		fn(line)
	}
}

// decodeLogs parses the NDJSON payload of a log entry. Lines that are not valid
// LogRecord JSON are counted and skipped: one poison line must not block the
// entry forever.
func decodeLogs(payload []byte) (recs []domain.LogRecord, malformed int) {
	forEachLine(payload, func(line []byte) {
		var r domain.LogRecord
		if err := json.Unmarshal(line, &r); err != nil {
			malformed++
			return
		}
		recs = append(recs, r)
	})
	return recs, malformed
}

// decodeSpans parses the NDJSON payload of a span entry.
func decodeSpans(payload []byte) (spans []tracingdomain.Span, malformed int) {
	forEachLine(payload, func(line []byte) {
		var s tracingdomain.Span
		if err := json.Unmarshal(line, &s); err != nil {
			malformed++
			return
		}
		spans = append(spans, s)
	})
	return spans, malformed
}
