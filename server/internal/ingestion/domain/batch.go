package domain

import (
	"bytes"
	"encoding/json"
	"strconv"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// BatchResource is the wire form of the `resource` object of a batch
// (docs/protocol.md §2.1). The domain form is Resource (see ports.go).
type BatchResource struct {
	Service  string `json:"service"`
	Instance string `json:"instance"`
	Version  string `json:"version"`
	Env      string `json:"env"`
	Host     string `json:"host"`
	Lang     string `json:"lang"`
	SDK      string `json:"sdk"`
}

// LogItem is one entry of the `logs` array (docs/protocol.md §2.2). Required
// fields are pointers so that "absent" (rejected) can be told apart from an
// empty value (accepted, e.g. msg may be empty).
type LogItem struct {
	TsUS    *int64         `json:"ts_us,omitempty"`
	Level   *string        `json:"level,omitempty"`
	Msg     *string        `json:"msg,omitempty"`
	TraceID string         `json:"trace_id,omitempty"`
	SpanID  string         `json:"span_id,omitempty"`
	Logger  string         `json:"logger,omitempty"`
	Thread  string         `json:"thread,omitempty"`
	Caller  string         `json:"caller,omitempty"`
	Fields  map[string]any `json:"fields,omitempty"`
	Error   *ErrorItem     `json:"error,omitempty"`
}

// ErrorItem is the `error` object of a log record (docs/protocol.md §2.2).
type ErrorItem struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

// SpanItem is one entry of the `spans` array (docs/protocol.md §3).
type SpanItem struct {
	TraceID       string         `json:"trace_id,omitempty"`
	SpanID        string         `json:"span_id,omitempty"`
	ParentSpanID  string         `json:"parent_span_id,omitempty"`
	Name          *string        `json:"name,omitempty"`
	Kind          *string        `json:"kind,omitempty"`
	StartUS       *int64         `json:"start_us,omitempty"`
	DurationUS    *int64         `json:"duration_us,omitempty"`
	Status        *string        `json:"status,omitempty"`
	StatusMessage string         `json:"status_message,omitempty"`
	Attrs         map[string]any `json:"attrs,omitempty"`
}

// LogBatch is a decoded and batch-validated native log batch. Individual
// records stay raw (json.RawMessage) so one malformed record cannot fail the
// whole batch: it becomes a Rejection instead.
type LogBatch struct {
	// Version is the protocol version of the body (always 1 today).
	Version int
	// BatchID is the body's `batch_id` (may be empty; the X-Golog-Batch-Id
	// header is used in that case, see the application layer).
	BatchID string
	// Resource is the validated batch resource.
	Resource Resource
	// Records holds the raw `logs[]` entries in request order.
	Records []json.RawMessage
}

// SpanBatch is a decoded and batch-validated native span batch.
type SpanBatch struct {
	Version  int
	BatchID  string
	Resource Resource
	Records  []json.RawMessage
}

type resourceJSON = BatchResource

type logBatchJSON struct {
	V        *int              `json:"v"`
	BatchID  string            `json:"batch_id"`
	Resource *resourceJSON     `json:"resource"`
	Logs     []json.RawMessage `json:"logs"`
}

type spanBatchJSON struct {
	V        *int              `json:"v"`
	BatchID  string            `json:"batch_id"`
	Resource *resourceJSON     `json:"resource"`
	Spans    []json.RawMessage `json:"spans"`
}

// decodeItem decodes one raw record with json.Number, which keeps numbers in
// `fields`/`attrs` in their original form (int64 values must not be rounded
// through float64).
func decodeItem(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	return nil
}

// fastDecodeBatch is the allocation-light decoder for the common batch shape:
// {"v":1,"batch_id":"..","resource":{..},"<arrayKey>":[ {..}, {..} ]}. Records
// are not copied: they alias body (the caller keeps body alive for the request).
// It validates the whole document like encoding/json would; on any doubt
// (unknown key, duplicate key, null, odd number forms, malformed JSON, ...) it
// reports ok=false and the caller uses the reference decoder, which also
// produces the authoritative error message.
func fastDecodeBatch(body []byte, arrayKey string) (v *int, batchID string, res *BatchResource, recs []json.RawMessage, ok bool) {
	v, batchID, res, recs, _, ok = fastDecodeBatchLimited(body, arrayKey, 0)
	return v, batchID, res, recs, ok
}

// fastDecodeBatchLimited is fastDecodeBatch with an early record cap. When the
// record array exceeds maxRecords it reports tooMany=true without scanning or
// allocating the rest of the array; maxRecords <= 0 disables the cap.
func fastDecodeBatchLimited(body []byte, arrayKey string, maxRecords int) (v *int, batchID string, res *BatchResource, recs []json.RawMessage, tooMany, ok bool) {
	sc := fastjson.Scanner{B: body}
	if !sc.Expect('{') {
		return
	}
	var seen int
	sc.SkipWS()
	if sc.I < len(sc.B) && sc.B[sc.I] == '}' {
		sc.I++
		return v, batchID, res, recs, false, sc.End()
	}
	for {
		key, kok := sc.Str()
		if !kok || !sc.Expect(':') {
			return
		}
		var bit int
		switch key {
		case "v":
			bit = 1
		case "batch_id":
			bit = 2
		case "resource":
			bit = 4
		case arrayKey:
			bit = 8
		default:
			return
		}
		if seen&bit != 0 {
			return
		}
		seen |= bit
		switch bit {
		case 1:
			tok, nok := sc.Number()
			if !nok {
				return
			}
			n, err := strconv.ParseInt(tok, 10, strconv.IntSize)
			if err != nil {
				return
			}
			iv := int(n)
			v = &iv
		case 2:
			if batchID, kok = sc.Str(); !kok {
				return
			}
		case 4:
			if res, kok = fastResource(&sc); !kok {
				return
			}
		case 8:
			if recs, tooMany, kok = fastRecordsLimited(&sc, maxRecords); !kok {
				return nil, "", nil, nil, tooMany, false
			}
		}
		sc.SkipWS()
		if sc.I >= len(sc.B) {
			return
		}
		switch sc.B[sc.I] {
		case ',':
			sc.I++
		case '}':
			sc.I++
			if !sc.End() {
				return
			}
			return v, batchID, res, recs, false, true
		default:
			return
		}
	}
}

func fastRecords(sc *fastjson.Scanner) ([]json.RawMessage, bool) {
	recs, _, ok := fastRecordsLimited(sc, 0)
	return recs, ok
}

func fastRecordsLimited(sc *fastjson.Scanner, maxRecords int) ([]json.RawMessage, bool, bool) {
	if !sc.Expect('[') {
		return nil, false, false
	}
	sc.SkipWS()
	if sc.I < len(sc.B) && sc.B[sc.I] == ']' {
		sc.I++
		return []json.RawMessage{}, false, true
	}
	capHint := 64
	if maxRecords > 0 && maxRecords < capHint {
		capHint = maxRecords
	}
	recs := make([]json.RawMessage, 0, capHint)
	for {
		if maxRecords > 0 && len(recs) >= maxRecords {
			return nil, true, false
		}
		start, ok := sc.SkipValue()
		if !ok {
			return nil, false, false
		}
		recs = append(recs, sc.B[start:sc.I:sc.I])
		sc.SkipWS()
		if sc.I >= len(sc.B) {
			return nil, false, false
		}
		switch sc.B[sc.I] {
		case ',':
			sc.I++
		case ']':
			sc.I++
			return recs, false, true
		default:
			return nil, false, false
		}
	}
}

// countBatchRecords scans a native batch body with json.Decoder tokens and
// counts the elements of the record array without materialising them. It is
// used on the reference-decoder fallback path so an oversized array is rejected
// before json.Unmarshal allocates every record. It reports over=true as soon as
// count exceeds maxRecords.
func countBatchRecords(body []byte, arrayKey string, maxRecords int) (count int, over bool, err error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	tok, err := dec.Token()
	if err != nil {
		return 0, false, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return 0, false, nil
	}
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return 0, false, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return 0, false, nil
		}
		if key != arrayKey {
			if err := skipDecoderValue(dec, 0); err != nil {
				return 0, false, err
			}
			continue
		}
		arrTok, err := dec.Token()
		if err != nil {
			return 0, false, err
		}
		arrDelim, ok := arrTok.(json.Delim)
		if !ok || arrDelim != '[' {
			return 0, false, nil
		}
		for dec.More() {
			count++
			if maxRecords > 0 && count > maxRecords {
				return count, true, nil
			}
			if err := skipDecoderValue(dec, 0); err != nil {
				return 0, false, err
			}
		}
		if _, err := dec.Token(); err != nil {
			return 0, false, err
		}
	}
	return count, false, nil
}

// skipDecoderValue consumes one JSON value from dec with a depth cap.
func skipDecoderValue(dec *json.Decoder, depth int) error {
	if depth > maxSkipDepth {
		return strconv.ErrRange
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		for dec.More() {
			if _, err := dec.Token(); err != nil { // key
				return err
			}
			if err := skipDecoderValue(dec, depth+1); err != nil {
				return err
			}
		}
		_, err = dec.Token() // }
		return err
	case '[':
		for dec.More() {
			if err := skipDecoderValue(dec, depth+1); err != nil {
				return err
			}
		}
		_, err = dec.Token() // ]
		return err
	}
	return nil
}

const maxSkipDepth = 64

func fastResource(sc *fastjson.Scanner) (*BatchResource, bool) {
	if !sc.Expect('{') {
		return nil, false
	}
	r := &BatchResource{}
	sc.SkipWS()
	if sc.I < len(sc.B) && sc.B[sc.I] == '}' {
		sc.I++
		return r, true
	}
	var seen int
	for {
		key, ok := sc.Str()
		if !ok || !sc.Expect(':') {
			return nil, false
		}
		var dst *string
		var bit int
		switch key {
		case "service":
			dst, bit = &r.Service, 1
		case "instance":
			dst, bit = &r.Instance, 2
		case "version":
			dst, bit = &r.Version, 4
		case "env":
			dst, bit = &r.Env, 8
		case "host":
			dst, bit = &r.Host, 16
		case "lang":
			dst, bit = &r.Lang, 32
		case "sdk":
			dst, bit = &r.SDK, 64
		default:
			return nil, false
		}
		if seen&bit != 0 {
			return nil, false
		}
		seen |= bit
		if *dst, ok = sc.Str(); !ok {
			return nil, false
		}
		sc.SkipWS()
		if sc.I >= len(sc.B) {
			return nil, false
		}
		switch sc.B[sc.I] {
		case ',':
			sc.I++
		case '}':
			sc.I++
			return r, true
		default:
			return nil, false
		}
	}
}

// ParseLogBatch decodes a native log batch body and validates everything that
// applies to the whole batch (docs/protocol.md §1.1, §2): protocol version,
// resource and record count. Per-record validation is done by the Normalizer.
func ParseLogBatch(body []byte, lim Limits) (*LogBatch, *ProtocolError) {
	maxRecords := lim.WithDefaults().MaxRecordsPerBatch
	var wire logBatchJSON
	if v, id, res, recs, tooMany, ok := fastDecodeBatchLimited(body, "logs", maxRecords); tooMany {
		return nil, TooLarge(CodeBatchTooLarge, "batch exceeds %d records", maxRecords)
	} else if ok {
		wire = logBatchJSON{V: v, BatchID: id, Resource: res, Logs: recs}
	} else {
		if n, over, _ := countBatchRecords(body, "logs", maxRecords); over {
			return nil, TooLarge(CodeBatchTooLarge, "batch has %d records, limit is %d", n, maxRecords)
		}
		if err := json.Unmarshal(body, &wire); err != nil {
			return nil, BadRequest(CodeInvalidJSON, "malformed request body: %v", err)
		}
	}
	version, perr := checkVersion(wire.V)
	if perr != nil {
		return nil, perr
	}
	res, perr := lim.validateResource(wire.Resource)
	if perr != nil {
		return nil, perr
	}
	if perr := ValidateBatchID(wire.BatchID); perr != nil {
		return nil, perr
	}
	if n := len(wire.Logs); n > maxRecords {
		return nil, TooLarge(CodeBatchTooLarge, "batch has %d records, limit is %d", n, maxRecords)
	}
	return &LogBatch{Version: version, BatchID: wire.BatchID, Resource: res, Records: wire.Logs}, nil
}

// ParseSpanBatch decodes a native span batch body and validates everything that
// applies to the whole batch (docs/protocol.md §1.1, §3).
func ParseSpanBatch(body []byte, lim Limits) (*SpanBatch, *ProtocolError) {
	maxRecords := lim.WithDefaults().MaxRecordsPerBatch
	var wire spanBatchJSON
	if v, id, res, recs, tooMany, ok := fastDecodeBatchLimited(body, "spans", maxRecords); tooMany {
		return nil, TooLarge(CodeBatchTooLarge, "batch exceeds %d records", maxRecords)
	} else if ok {
		wire = spanBatchJSON{V: v, BatchID: id, Resource: res, Spans: recs}
	} else {
		if n, over, _ := countBatchRecords(body, "spans", maxRecords); over {
			return nil, TooLarge(CodeBatchTooLarge, "batch has %d records, limit is %d", n, maxRecords)
		}
		if err := json.Unmarshal(body, &wire); err != nil {
			return nil, BadRequest(CodeInvalidJSON, "malformed request body: %v", err)
		}
	}
	version, perr := checkVersion(wire.V)
	if perr != nil {
		return nil, perr
	}
	res, perr := lim.validateResource(wire.Resource)
	if perr != nil {
		return nil, perr
	}
	if perr := ValidateBatchID(wire.BatchID); perr != nil {
		return nil, perr
	}
	if n := len(wire.Spans); n > maxRecords {
		return nil, TooLarge(CodeBatchTooLarge, "batch has %d records, limit is %d", n, maxRecords)
	}
	return &SpanBatch{Version: version, BatchID: wire.BatchID, Resource: res, Records: wire.Spans}, nil
}

// checkVersion enforces docs/protocol.md §1: only v=1 is understood, a missing
// version is not accepted either.
func checkVersion(v *int) (int, *ProtocolError) {
	if v == nil {
		return 0, BadRequest(CodeUnsupportedVersion, "missing protocol version `v` (want 1)")
	}
	if *v != 1 {
		return 0, BadRequest(CodeUnsupportedVersion, "unsupported protocol version %d (want 1)", *v)
	}
	return *v, nil
}

// validServiceName reports whether s matches [A-Za-z0-9._-]+ (docs/protocol.md
// §2.1) and is a safe object-store path segment: "." and ".." are rejected
// because they would make glseg.ObjectKey's path.Join escape the logs/ spans/
// prefix.
func validServiceName(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// ValidateResource validates a Resource that was built outside the JSON decoder
// (the OTLP ACL maps attributes straight onto Resource) with exactly the same
// rules as a native batch (docs/protocol.md §2.1): `service` must match
// [A-Za-z0-9._-] (except "."/"..") and fit MaxServiceNameBytes, `instance` is
// required and must fit MaxInstanceNameBytes, and the optional descriptive
// fields are truncated to MaxResourceFieldBytes. An invalid resource is
// rejected, never stored: an over-long service name would overflow
// chunk_manifest and wedge the chunker forever.
func ValidateResource(res Resource, lim Limits) (Resource, *ProtocolError) {
	l := lim.WithDefaults()
	if res.Service == "" {
		return Resource{}, BadRequest(CodeMissingResource, "resource.service is required")
	}
	if !validServiceName(res.Service) {
		return Resource{}, BadRequest(CodeInvalidResource,
			"resource.service %q must consist of [A-Za-z0-9._-] and must not be \".\" or \"..\"", truncateForMessage(res.Service))
	}
	if len(res.Service) > l.MaxServiceNameBytes {
		return Resource{}, BadRequest(CodeInvalidResource,
			"resource.service is %d bytes, limit is %d", len(res.Service), l.MaxServiceNameBytes)
	}
	if res.Instance == "" {
		return Resource{}, BadRequest(CodeMissingResource, "resource.instance is required")
	}
	if len(res.Instance) > l.MaxInstanceNameBytes {
		return Resource{}, BadRequest(CodeInvalidResource,
			"resource.instance is %d bytes, limit is %d", len(res.Instance), l.MaxInstanceNameBytes)
	}
	res.Version, _ = truncateUTF8(res.Version, l.MaxResourceFieldBytes)
	res.Env, _ = truncateUTF8(res.Env, l.MaxResourceFieldBytes)
	res.Host, _ = truncateUTF8(res.Host, l.MaxResourceFieldBytes)
	res.Lang, _ = truncateUTF8(res.Lang, l.MaxResourceFieldBytes)
	res.SDK, _ = truncateUTF8(res.SDK, l.MaxResourceFieldBytes)
	return res, nil
}

// validateResource checks the batch resource (docs/protocol.md §2.1).
func (l Limits) validateResource(wire *BatchResource) (Resource, *ProtocolError) {
	if wire == nil {
		return Resource{}, BadRequest(CodeMissingResource, "batch has no `resource` object")
	}
	return ValidateResource(Resource{
		Service:  wire.Service,
		Instance: wire.Instance,
		Version:  wire.Version,
		Env:      wire.Env,
		Host:     wire.Host,
		Lang:     wire.Lang,
		SDK:      wire.SDK,
	}, l)
}

// MaxBatchIDLen is the maximum length of a `batch_id` (header or body). Ids are
// recommended to be ULIDs/UUIDv7 (26-36 characters); the hard limit keeps the
// Redis dedupe key, the log lines and the sampling seed bounded
// (docs/protocol.md §5, R1-011).
const MaxBatchIDLen = 64

// ValidateBatchID validates a `batch_id` ("" is allowed: it disables dedupe).
// Accepted: 1..MaxBatchIDLen characters of [A-Za-z0-9_-], which covers ULIDs,
// UUIDs (with or without dashes) and base64url-ish ids. Anything else is
// rejected with 400 INVALID_PARAM so a 16 MiB id can never become a Redis key or
// a log line.
func ValidateBatchID(s string) *ProtocolError {
	if s == "" {
		return nil
	}
	if len(s) > MaxBatchIDLen {
		return BadRequest(CodeInvalidParam,
			"batch_id is %d bytes, limit is %d", len(s), MaxBatchIDLen)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '_', c == '-':
		default:
			return BadRequest(CodeInvalidParam,
				"batch_id must consist of [A-Za-z0-9_-], got %q", truncateForMessage(s))
		}
	}
	return nil
}

// truncateForMessage shortens an offending value for inclusion in an error
// message so the response stays small.
func truncateForMessage(s string) string {
	const max = 64
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// truncateUTF8 cuts s to at most max bytes without splitting a UTF-8 rune and
// reports whether it was cut.
func truncateUTF8(s string, max int) (string, bool) {
	if max <= 0 || len(s) <= max {
		return s, false
	}
	cut := max
	for cut > 0 && s[cut]&0xC0 == 0x80 { // continuation byte
		cut--
	}
	return s[:cut], true
}

// ParseTraceID validates a protocol trace id ("" means absent).
func ParseTraceID(s string) (kernel.TraceID, bool) {
	id, err := kernel.ParseTraceID(s)
	return id, err == nil
}

// ParseSpanID validates a protocol span id ("" means absent).
func ParseSpanID(s string) (kernel.SpanID, bool) {
	id, err := kernel.ParseSpanID(s)
	return id, err == nil
}
