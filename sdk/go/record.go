package golog

import (
	"strconv"
	"unicode/utf8"
)

// Protocol limits from docs/protocol.md §1.1 and §3.
const (
	MaxMsgBytes        = 32 * 1024
	MaxStackBytes      = 32 * 1024
	MaxErrorTypeBytes  = 255
	MaxFieldsKeys      = 64
	MaxFieldKeyBytes   = 64
	MaxFieldsBytes     = 16 * 1024
	MaxNameBytes       = 255
	MaxStatusMsgBytes  = 512
	MaxCallerBytes     = 255
	MaxLoggerBytes     = 255
	MaxThreadBytes     = 128
	MaskedValue        = "***"
	protocolVersionNum = 1
)

// field is one resolved key/value pair of a "fields" or "attrs" object.
// isErr marks a value that must become the record's "error" object instead of
// appearing in "fields" (attribute named err/error holding an error).
type field struct {
	key   string
	val   any
	isErr bool
}

// errorInfo is the protocol "error" object.
type errorInfo struct {
	typ     string
	message string
	stack   string
}

// resource is the per-batch resource block (docs/protocol.md §2.1).
type resource struct {
	service  string
	instance string
	version  string
	env      string
	host     string
	lang     string
	sdk      string
}

func (r *resource) appendJSON(dst []byte) []byte {
	dst = append(dst, '{')
	dst = appendJSONString(dst, "service")
	dst = append(dst, ':')
	dst = appendJSONString(dst, r.service)
	dst = append(dst, ',')
	dst = appendJSONString(dst, "instance")
	dst = append(dst, ':')
	dst = appendJSONString(dst, r.instance)
	if r.version != "" {
		dst = append(dst, ',')
		dst = appendJSONString(dst, "version")
		dst = append(dst, ':')
		dst = appendJSONString(dst, r.version)
	}
	if r.env != "" {
		dst = append(dst, ',')
		dst = appendJSONString(dst, "env")
		dst = append(dst, ':')
		dst = appendJSONString(dst, r.env)
	}
	if r.host != "" {
		dst = append(dst, ',')
		dst = appendJSONString(dst, "host")
		dst = append(dst, ':')
		dst = appendJSONString(dst, r.host)
	}
	if r.lang != "" {
		dst = append(dst, ',')
		dst = appendJSONString(dst, "lang")
		dst = append(dst, ':')
		dst = appendJSONString(dst, r.lang)
	}
	if r.sdk != "" {
		dst = append(dst, ',')
		dst = appendJSONString(dst, "sdk")
		dst = append(dst, ':')
		dst = appendJSONString(dst, r.sdk)
	}
	return append(dst, '}')
}

// logRecord is the SDK-internal, canonical form of a log record. Its JSON
// tags match the conformance vectors' "records" form.
type logRecord struct {
	tsUs    int64
	level   string
	msg     string
	traceID string
	spanID  string
	logger  string
	thread  string
	caller  string
	fields  []field
	err     *errorInfo
}

// appendFieldsJSON appends `"fields":{...}` when fs is not empty.
func appendFieldsJSON(dst []byte, name string, fs []field) []byte {
	if len(fs) == 0 {
		return dst
	}
	dst = append(dst, ',')
	dst = appendJSONString(dst, name)
	dst = append(dst, ':', '{')
	for i := range fs {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendKeyValue(dst, fs[i].key, fs[i].val)
	}
	return append(dst, '}')
}

// encodeLog appends the JSON object for one log record to dst.
func encodeLog(dst []byte, r *logRecord) []byte {
	dst = append(dst, `{"ts_us":`...)
	dst = strconv.AppendInt(dst, r.tsUs, 10)
	dst = append(dst, `,"level":`...)
	dst = appendJSONString(dst, r.level)
	dst = append(dst, `,"msg":`...)
	dst = appendJSONString(dst, r.msg)
	if r.traceID != "" {
		dst = append(dst, `,"trace_id":`...)
		dst = appendJSONString(dst, r.traceID)
	}
	if r.spanID != "" {
		dst = append(dst, `,"span_id":`...)
		dst = appendJSONString(dst, r.spanID)
	}
	if r.logger != "" {
		dst = append(dst, `,"logger":`...)
		dst = appendJSONString(dst, r.logger)
	}
	if r.thread != "" {
		dst = append(dst, `,"thread":`...)
		dst = appendJSONString(dst, r.thread)
	}
	if r.caller != "" {
		dst = append(dst, `,"caller":`...)
		dst = appendJSONString(dst, r.caller)
	}
	dst = appendFieldsJSON(dst, "fields", r.fields)
	if r.err != nil && (r.err.typ != "" || r.err.message != "" || r.err.stack != "") {
		dst = append(dst, `,"error":{`...)
		first := true
		for _, kv := range [3]struct {
			key string
			val string
		}{{"type", r.err.typ}, {"message", r.err.message}, {"stack", r.err.stack}} {
			if kv.val == "" {
				continue
			}
			if !first {
				dst = append(dst, ',')
			}
			first = false
			dst = appendJSONString(dst, kv.key)
			dst = append(dst, ':')
			dst = appendJSONString(dst, kv.val)
		}
		dst = append(dst, '}')
	}
	return append(dst, '}')
}

// Status is a span status (docs/protocol.md §3).
type Status string

// Span statuses.
const (
	StatusUnset Status = "UNSET"
	StatusOK    Status = "OK"
	StatusError Status = "ERROR"
)

// Kind is a span kind (docs/protocol.md §3).
type Kind string

// Span kinds.
const (
	KindInternal Kind = "INTERNAL"
	KindServer   Kind = "SERVER"
	KindClient   Kind = "CLIENT"
	KindProducer Kind = "PRODUCER"
	KindConsumer Kind = "CONSUMER"
)

// spanRecord is the SDK-internal, canonical form of a span.
type spanRecord struct {
	traceID       string
	spanID        string
	parentSpanID  string
	name          string
	kind          Kind
	startUs       int64
	durationUs    int64
	status        Status
	statusMessage string
	attrs         []field
}

// encodeSpan appends the JSON object for one span to dst.
func encodeSpan(dst []byte, s *spanRecord) []byte {
	dst = append(dst, `{"trace_id":`...)
	dst = appendJSONString(dst, s.traceID)
	dst = append(dst, `,"span_id":`...)
	dst = appendJSONString(dst, s.spanID)
	if s.parentSpanID != "" {
		dst = append(dst, `,"parent_span_id":`...)
		dst = appendJSONString(dst, s.parentSpanID)
	}
	dst = append(dst, `,"name":`...)
	dst = appendJSONString(dst, truncateUTF8(s.name, MaxNameBytes))
	if s.kind != "" && s.kind != KindInternal {
		dst = append(dst, `,"kind":`...)
		dst = appendJSONString(dst, string(s.kind))
	}
	dst = append(dst, `,"start_us":`...)
	dst = strconv.AppendInt(dst, s.startUs, 10)
	dst = append(dst, `,"duration_us":`...)
	dur := s.durationUs
	if dur < 0 {
		dur = 0
	}
	dst = strconv.AppendInt(dst, dur, 10)
	if s.status != "" && s.status != StatusUnset {
		dst = append(dst, `,"status":`...)
		dst = appendJSONString(dst, string(s.status))
	}
	if s.statusMessage != "" {
		dst = append(dst, `,"status_message":`...)
		dst = appendJSONString(dst, truncateUTF8(s.statusMessage, MaxStatusMsgBytes))
	}
	dst = appendFieldsJSON(dst, "attrs", s.attrs)
	return append(dst, '}')
}

// encodeBody builds a complete request body: the envelope plus the already
// encoded log/span objects.
func encodeBody(dst []byte, batchID string, res *resource, kind entryKind, items [][]byte) []byte {
	dst = append(dst, `{"v":`...)
	dst = strconv.AppendInt(dst, protocolVersionNum, 10)
	dst = append(dst, `,"batch_id":`...)
	dst = appendJSONString(dst, batchID)
	dst = append(dst, `,"resource":`...)
	dst = res.appendJSON(dst)
	if kind == entrySpan {
		dst = append(dst, `,"spans":[`...)
	} else {
		dst = append(dst, `,"logs":[`...)
	}
	for i, it := range items {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, it...)
	}
	return append(dst, ']', '}')
}

// truncateUTF8 cuts s to at most max bytes without splitting a rune.
func truncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
