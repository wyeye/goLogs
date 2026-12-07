package domain

import (
	"encoding/json"
	"sort"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/fastjson"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Normalizer validates and normalizes single records (docs/domain-model.md §4):
// level mapping, event time correction (ts_skewed), id validation and
// truncation to the protocol limits. It is pure and safe for concurrent use.
type Normalizer struct {
	// Limits are the protocol limits in force; zero fields mean defaults.
	Limits Limits
}

// NewNormalizer returns a Normalizer with the given limits; every zero field
// falls back to the protocol default.
func NewNormalizer(lim Limits) Normalizer { return Normalizer{Limits: lim.WithDefaults()} }

// CorrectTS applies the collector-side event time correction of
// docs/protocol.md §6: an event time outside [recv-PastSkew, recv+FutureSkew]
// is replaced by the receive time and reported as corrected.
func (n Normalizer) CorrectTS(tsUS, recvUS int64) (corrected int64, skewed bool) {
	l := n.Limits.WithDefaults()
	if tsUS < recvUS-l.PastSkewUS || tsUS > recvUS+l.FutureSkewUS {
		return recvUS, true
	}
	return tsUS, false
}

// NormalizeLog validates and normalizes one raw `logs[]` entry
// (docs/protocol.md §2.2). It returns the record and an empty reason on
// success, or a Rejection reason ("invalid_level", "missing_msg", ...).
//
// The record ID is left zero: the pipeline assigns it after sampling
// (docs/decisions.md D-05).
func (n Normalizer) NormalizeLog(raw []byte, res Resource, recvUS int64) (logdomain.LogRecord, string) {
	l := n.Limits.WithDefaults()

	var it LogItem
	if err := decodeLogItem(raw, &it); err != nil {
		return logdomain.LogRecord{}, ReasonInvalidField
	}
	if it.TsUS == nil {
		return logdomain.LogRecord{}, ReasonInvalidTS
	}
	if it.Level == nil {
		return logdomain.LogRecord{}, ReasonInvalidLevel
	}
	level, ok := kernel.ParseLevel(*it.Level)
	if !ok {
		return logdomain.LogRecord{}, ReasonInvalidLevel
	}
	if it.Msg == nil {
		return logdomain.LogRecord{}, ReasonMissingMsg
	}
	traceID, ok := ParseTraceID(it.TraceID)
	if !ok {
		return logdomain.LogRecord{}, ReasonInvalidTraceID
	}
	spanID, ok := ParseSpanID(it.SpanID)
	if !ok {
		return logdomain.LogRecord{}, ReasonInvalidSpanID
	}
	if spanID != "" && traceID == "" {
		return logdomain.LogRecord{}, ReasonSpanWithoutTrace
	}

	ts, skewed := n.CorrectTS(*it.TsUS, recvUS)
	rec := logdomain.LogRecord{
		TsUS:     ts,
		RecvUS:   recvUS,
		Level:    level,
		Service:  res.Service,
		Instance: res.Instance,
		TraceID:  traceID,
		SpanID:   spanID,
		Msg:      *it.Msg,
	}
	if skewed {
		rec.Flags |= kernel.FlagTsSkewed
	}

	var cut bool
	rec.Msg, cut = truncateUTF8(rec.Msg, l.MaxMsgBytes)
	truncated := cut
	rec.Logger, cut = truncateUTF8(it.Logger, l.MaxLoggerBytes)
	truncated = truncated || cut
	rec.Thread, cut = truncateUTF8(it.Thread, l.MaxThreadBytes)
	truncated = truncated || cut
	rec.Caller, cut = truncateUTF8(it.Caller, l.MaxCallerBytes)
	truncated = truncated || cut

	fields, cut := sanitizeFields(it.Fields, l)
	if len(fields) > 0 {
		rec.Fields = fields
	}
	truncated = truncated || cut

	if it.Error != nil {
		errInfo := &logdomain.ErrorInfo{
			Type:    it.Error.Type,
			Message: it.Error.Message,
			Stack:   it.Error.Stack,
		}
		// Every error field is bounded: an unbounded error.message would make the
		// record larger than buffer.MaxEntryBytes, the append would fail and the
		// whole batch would be retried forever (docs/protocol.md §1.1).
		errInfo.Type, cut = truncateUTF8(errInfo.Type, l.MaxErrorTypeBytes)
		truncated = truncated || cut
		errInfo.Message, cut = truncateUTF8(errInfo.Message, l.MaxMsgBytes)
		truncated = truncated || cut
		errInfo.Stack, cut = truncateUTF8(errInfo.Stack, l.MaxStackBytes)
		truncated = truncated || cut
		if !errInfo.IsZero() {
			rec.Error = errInfo
		}
	}
	if truncated {
		rec.Flags |= kernel.FlagTruncated
	}
	return rec, ""
}

// NormalizeSpan validates and normalizes one raw `spans[]` entry
// (docs/protocol.md §3). See NormalizeLog for the return convention.
func (n Normalizer) NormalizeSpan(raw []byte, res Resource, recvUS int64) (tracingdomain.Span, string) {
	l := n.Limits.WithDefaults()

	var it SpanItem
	if err := decodeSpanItem(raw, &it); err != nil {
		return tracingdomain.Span{}, ReasonInvalidField
	}
	traceID, ok := ParseTraceID(it.TraceID)
	if !ok || traceID == "" {
		return tracingdomain.Span{}, ReasonInvalidTraceID
	}
	spanID, ok := ParseSpanID(it.SpanID)
	if !ok || spanID == "" {
		return tracingdomain.Span{}, ReasonInvalidSpanID
	}
	parentID, ok := ParseSpanID(it.ParentSpanID)
	if !ok {
		return tracingdomain.Span{}, ReasonInvalidSpanID
	}
	if it.Name == nil || *it.Name == "" || len(*it.Name) > l.MaxNameBytes {
		return tracingdomain.Span{}, ReasonInvalidName
	}
	kind := tracingdomain.KindInternal
	if it.Kind != nil {
		kind, ok = tracingdomain.ParseSpanKind(*it.Kind)
		if !ok {
			return tracingdomain.Span{}, ReasonInvalidKind
		}
	}
	if it.StartUS == nil {
		return tracingdomain.Span{}, ReasonInvalidTS
	}
	if it.DurationUS == nil || *it.DurationUS < 0 {
		return tracingdomain.Span{}, ReasonInvalidDuration
	}
	status := tracingdomain.StatusUnset
	if it.Status != nil {
		status, ok = tracingdomain.ParseSpanStatus(*it.Status)
		if !ok {
			return tracingdomain.Span{}, ReasonInvalidStatus
		}
	}

	start, skewed := n.CorrectTS(*it.StartUS, recvUS)
	sp := tracingdomain.Span{
		TraceID:      traceID,
		SpanID:       spanID,
		ParentSpanID: parentID,
		Service:      res.Service,
		Instance:     res.Instance,
		Name:         *it.Name,
		Kind:         kind,
		StartUS:      start,
		DurationUS:   *it.DurationUS,
		Status:       status,
		RecvUS:       recvUS,
	}
	if skewed {
		sp.Flags |= kernel.FlagTsSkewed
	}
	var cut, truncated bool
	sp.StatusMessage, cut = truncateUTF8(it.StatusMessage, l.MaxStatusMessageBytes)
	truncated = truncated || cut
	attrs, cut := sanitizeFields(it.Attrs, l)
	if len(attrs) > 0 {
		sp.Attrs = attrs
	}
	truncated = truncated || cut
	if truncated {
		sp.Flags |= kernel.FlagTruncated
	}
	return sp, ""
}

// sanitizeFields applies the docs/protocol.md §1.1 limits to a flat field map:
// at most MaxFields entries, keys of at most MaxFieldNameBytes and at most
// MaxFieldsBytes of serialized JSON. Scalar values are kept as they are, nested
// values are serialized to a compact JSON string. Keys are visited in sorted
// order so the kept subset is deterministic. It reports whether anything was
// dropped or truncated.
func sanitizeFields(in map[string]any, l Limits) (map[string]any, bool) {
	if len(in) == 0 {
		return nil, false
	}
	keys := make([]string, 0, len(in))
	for k := range in {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make(map[string]any, len(keys))
	truncated := false
	total := 0
	for _, k := range keys {
		if len(k) > l.MaxFieldNameBytes {
			truncated = true
			continue
		}
		if len(out) >= l.MaxFields {
			truncated = true
			break
		}
		v, ok := normalizedFieldValue(in[k])
		if !ok {
			truncated = true
			continue
		}
		size := len(k) + 1 + valueSize(v)
		if total+size > l.MaxFieldsBytes {
			truncated = true
			break
		}
		total += size
		out[k] = v
	}
	if len(out) == 0 {
		return nil, truncated
	}
	return out, truncated
}

// normalizedFieldValue keeps JSON scalars and serializes nested values (objects,
// arrays) to a compact JSON string, as the protocol requires.
func normalizedFieldValue(v any) (any, bool) {
	switch v.(type) {
	case nil, string, bool, json.Number, float64, int, int64:
		return v, true
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	return string(b), true
}

// valueSize returns the size a field value contributes to the serialized
// `fields` object. It marshals the value instead of using len(v): JSON escaping
// (quotes, backslashes, control characters, <>&) makes the wire form longer than
// the raw string, and the budget must not under-count it.
func valueSize(v any) int {
	var stack [128]byte
	if b, ok := fastjson.AppendValue(stack[:0], v); ok {
		return len(b)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(b)
}
