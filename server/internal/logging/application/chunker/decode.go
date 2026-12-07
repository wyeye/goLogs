package chunker

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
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
		if n := len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		fn(line)
	}
}

// decodeLogs parses the NDJSON payload of a log entry. Lines that are not a
// usable LogRecord are counted and skipped: a poison line must never block the
// entry forever. `null`/`{}` lines unmarshal without error but have no record id
// and no valid level; the glseg writer would store them and its reader would
// reject the whole segment, so they count as malformed here (N-03).
func decodeLogs(payload []byte) (recs []domain.LogRecord, malformed int) {
	forEachLine(payload, func(line []byte) {
		var r domain.LogRecord
		if err := json.Unmarshal(line, &r); err != nil || r.ID <= 0 || !r.Level.Valid() {
			malformed++
			return
		}
		recs = append(recs, r)
	})
	return recs, malformed
}

// decodeSpans parses the NDJSON payload of a span entry. A span without a valid
// trace_id and span_id is malformed for the same reason as an empty log record
// (N-03).
func decodeSpans(payload []byte) (spans []tracingdomain.Span, malformed int) {
	forEachLine(payload, func(line []byte) {
		var s tracingdomain.Span
		if err := json.Unmarshal(line, &s); err != nil || !s.TraceID.Valid() || !s.SpanID.Valid() {
			malformed++
			return
		}
		spans = append(spans, s)
	})
	return spans, malformed
}

// serviceGroup keeps the records of one service in first-seen order.
type serviceGroup[T any] struct {
	service string
	recs    []T
}

// groupByService groups rows by service in first-seen order. Rows without a
// service fall back to the entry's service (the buffer partition key). Grouping
// per row (instead of blindly trusting the entry) keeps a segment's service
// metadata equal to the service of the rows it contains.
func groupByService[T any](rows []T, serviceOf func(T) string, fallback string) []serviceGroup[T] {
	index := make(map[string]int, 1)
	out := make([]serviceGroup[T], 0, 1)
	for _, row := range rows {
		svc := serviceOf(row)
		if svc == "" {
			svc = fallback
		}
		i, ok := index[svc]
		if !ok {
			i = len(out)
			index[svc] = i
			out = append(out, serviceGroup[T]{service: svc})
		}
		out[i].recs = append(out[i].recs, row)
	}
	return out
}

// groupLogs groups log records by service.
func groupLogs(recs []domain.LogRecord, fallback string) []serviceGroup[domain.LogRecord] {
	return groupByService(recs, func(r domain.LogRecord) string { return r.Service }, fallback)
}

// groupSpans groups spans by service.
func groupSpans(spans []tracingdomain.Span, fallback string) []serviceGroup[tracingdomain.Span] {
	return groupByService(spans, func(s tracingdomain.Span) string { return s.Service }, fallback)
}

// segmentKindOf maps a buffer kind to a manifest kind.
func segmentKindOf(k buffer.Kind) (domain.SegmentKind, bool) {
	switch k {
	case buffer.KindLog:
		return domain.SegmentLog, true
	case buffer.KindSpan:
		return domain.SegmentSpan, true
	}
	return 0, false
}

// BucketStart returns the start of the receive hour containing recvUS in loc, as
// UTC microseconds. dt=/hh= object key segments and the manifest bucket use it
// (docs/glseg.md §2, docs/storage.md §3.2).
func BucketStart(recvUS int64, loc *time.Location) int64 {
	if loc == nil {
		loc = time.UTC
	}
	t := time.UnixMicro(recvUS).In(loc)
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, loc).UnixMicro()
}
