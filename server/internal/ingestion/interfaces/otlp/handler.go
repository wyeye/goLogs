package otlp

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	httpapi "github.com/wyeye/goLogs/server/internal/ingestion/interfaces/http"
)

// wireFormat is the encoding of an OTLP request and its response.
type wireFormat int

const (
	wireProtobuf wireFormat = iota
	wireJSON
)

// Handler serves the OTLP/HTTP endpoints (docs/protocol.md §8):
// POST /v1/logs and POST /v1/traces.
type Handler struct {
	svc *application.Service
}

// NewHandler returns the OTLP ACL handler.
func NewHandler(svc *application.Service) *Handler { return &Handler{svc: svc} }

// Routes registers POST /v1/logs and POST /v1/traces.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/logs", h.ServeLogs)
	mux.HandleFunc("POST /v1/traces", h.ServeTraces)
}

// ServeLogs handles POST /v1/logs (OTLP logs).
func (h *Handler) ServeLogs(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusOK
	resp, perr := h.ingestLogs(r)
	if perr != nil {
		status = perr.Status
		httpapi.WriteError(w, perr)
	} else {
		writeResponse(w, r, resp)
	}
	h.svc.Metrics().ObserveRequest("log", status, time.Since(start))
}

// ServeTraces handles POST /v1/traces (OTLP traces).
func (h *Handler) ServeTraces(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusOK
	resp, perr := h.ingestTraces(r)
	if perr != nil {
		status = perr.Status
		httpapi.WriteError(w, perr)
	} else {
		writeResponse(w, r, resp)
	}
	h.svc.Metrics().ObserveRequest("span", status, time.Since(start))
}

// ingestLogs runs one OTLP logs export through the native pipeline. Partial
// success reports records that could not be translated (missing or invalid
// service resource) and records the native validation rejected
// (docs/protocol.md §8).
func (h *Handler) ingestLogs(r *http.Request) (*collectorlogs.ExportLogsServiceResponse, *domain.ProtocolError) {
	req := &collectorlogs.ExportLogsServiceRequest{}
	app, _, body, ticket, perr := h.decode(r, req)
	if perr != nil {
		return nil, perr
	}
	// The admission ticket is held until the export handler has finished: the
	// body, the decoded protobuf and the translated batches stay in memory until
	// the last Redis append is done (M3).
	defer ticket.Release()
	plans, rejected, perr := planLogs(req, h.svc.Config().Limits)
	if perr != nil {
		return nil, perr
	}
	counts := rejectionCounts(rejected)
	header := strings.TrimSpace(r.Header.Get("X-Golog-Batch-Id"))
	if _, perr := nativeOTLPBatchID(header); perr != nil {
		return nil, perr
	}
	countList := make([]int, len(plans))
	for i, p := range plans {
		countList[i] = p.records
	}
	shares := splitBytes(int64(len(body)), countList)
	for i, p := range plans {
		// Translate and enqueue one resource batch at a time: only the current
		// batch's translated JSON is held in memory.
		b, perr := translateLogPlan(p)
		if perr != nil {
			return nil, perr
		}
		// OTLP exporters have no batch id, so the ACL derives one from the
		// request body: an exporter retry of the same export then hits the same
		// dedupe markers and does not duplicate records (R1-008). The index keeps
		// the translated batches of one request apart (HI-01).
		opts := application.BatchOptions{BatchID: requestBatchID(header, body, i), Bytes: shares[i]}
		res, perr := h.svc.IngestLogBatch(r.Context(), app, b, opts)
		if perr != nil {
			return nil, perr
		}
		addRejections(counts, res.Rejected)
	}
	resp := &collectorlogs.ExportLogsServiceResponse{}
	if n := totalRejected(counts); n > 0 {
		resp.PartialSuccess = &collectorlogs.ExportLogsPartialSuccess{
			RejectedLogRecords: int64(n),
			ErrorMessage:       rejectionSummary(counts),
		}
	}
	return resp, nil
}

// ingestTraces is the span counterpart of ingestLogs.
func (h *Handler) ingestTraces(r *http.Request) (*collectortrace.ExportTraceServiceResponse, *domain.ProtocolError) {
	req := &collectortrace.ExportTraceServiceRequest{}
	app, _, body, ticket, perr := h.decode(r, req)
	if perr != nil {
		return nil, perr
	}
	defer ticket.Release()
	plans, rejected, perr := planTraces(req, h.svc.Config().Limits)
	if perr != nil {
		return nil, perr
	}
	counts := rejectionCounts(rejected)
	header := strings.TrimSpace(r.Header.Get("X-Golog-Batch-Id"))
	if _, perr := nativeOTLPBatchID(header); perr != nil {
		return nil, perr
	}
	countList := make([]int, len(plans))
	for i, p := range plans {
		countList[i] = p.records
	}
	shares := splitBytes(int64(len(body)), countList)
	for i, p := range plans {
		b, perr := translateTracePlan(p)
		if perr != nil {
			return nil, perr
		}
		opts := application.BatchOptions{BatchID: requestBatchID(header, body, i), Bytes: shares[i]}
		res, perr := h.svc.IngestSpanBatch(r.Context(), app, b, opts)
		if perr != nil {
			return nil, perr
		}
		addRejections(counts, res.Rejected)
	}
	resp := &collectortrace.ExportTraceServiceResponse{}
	if n := totalRejected(counts); n > 0 {
		resp.PartialSuccess = &collectortrace.ExportTracePartialSuccess{
			RejectedSpans: int64(n),
			ErrorMessage:  rejectionSummary(counts),
		}
	}
	return resp, nil
}

// rejectionCounts returns the rejection summary emitted by the translation
// phase (records of a resource without a usable service).
func rejectionCounts(rejected map[string]int) map[string]int {
	counts := make(map[string]int, len(rejected)+2)
	for reason, n := range rejected {
		counts[reason] += n
	}
	return counts
}

// addRejections folds the per-record rejections of one processed batch into
// the summary.
func addRejections(counts map[string]int, rejected []domain.Rejection) {
	for _, rej := range rejected {
		counts[rej.Reason]++
	}
}

// totalRejected returns the number of rejected records in the summary.
func totalRejected(counts map[string]int) int {
	total := 0
	for _, n := range counts {
		total += n
	}
	return total
}

// logBatchCounts returns the record count of every translated log batch.
func logBatchCounts(batches []*domain.LogBatch) []int {
	counts := make([]int, len(batches))
	for i, b := range batches {
		counts[i] = len(b.Records)
	}
	return counts
}

// spanBatchCounts returns the record count of every translated span batch.
func spanBatchCounts(batches []*domain.SpanBatch) []int {
	counts := make([]int, len(batches))
	for i, b := range batches {
		counts[i] = len(b.Records)
	}
	return counts
}

// splitBytes distributes total across the translated batches proportionally to
// their record count, so the shares sum to exactly total. Usage accounting and
// refunds are per batch, so attributing the whole request size to the first
// service would credit every other service 0 bytes (N-11).
func splitBytes(total int64, counts []int) []int64 {
	shares := make([]int64, len(counts))
	if len(counts) == 0 || total <= 0 {
		return shares
	}
	sum := 0
	for _, n := range counts {
		sum += n
	}
	if sum <= 0 {
		// No records at all (resources with empty scopes): keep the total on
		// the first batch so the request stays accounted for.
		shares[0] = total
		return shares
	}
	var prev int64
	cumulative := 0
	for i, n := range counts {
		cumulative += n
		end := total * int64(cumulative) / int64(sum)
		shares[i] = end - prev
		prev = end
	}
	return shares
}

// decode authenticates the request, reserves admission budget, reads the body
// with the protocol limits and unmarshals it into req. It also returns the
// authenticated application, the wire format, the raw body and the admission
// ticket, which the caller must Release once the whole export is processed.
func (h *Handler) decode(r *http.Request, req proto.Message) (domain.AppIdentity, wireFormat, []byte, *application.Ticket, *domain.ProtocolError) {
	format, perr := requestFormat(r)
	if perr != nil {
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	apiKey, perr := httpapi.BearerToken(r)
	if perr != nil {
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	app, perr := h.svc.Authenticate(r.Context(), apiKey)
	if perr != nil {
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	// Admission control (R1-010): reserve the request size before the body is
	// materialised, so concurrent maximum-size exports cannot exhaust memory.
	size := httpapi.AdmissionSize(r, h.svc.Config().Limits)
	ticket, perr := h.svc.AdmitTicket(size)
	if perr != nil {
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	body, perr := httpapi.ReadBodyAdmitted(r, h.svc.Config().Limits, ticket.Grow, httpapi.PrepaidDecompressed(size))
	if perr != nil {
		ticket.Release()
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	if perr := unmarshal(format, body, req); perr != nil {
		ticket.Release()
		return domain.AppIdentity{}, 0, nil, nil, perr
	}
	return app, format, body, ticket, nil
}

// requestBatchID returns the dedupe id of one translated OTLP batch: the
// X-Golog-Batch-Id header when the client sent one, otherwise a hash of the
// request body, always mixed with the batch index so the several batches of one
// export (one per resource) get distinct dedupe markers. Without the index every
// batch after the first would be answered as an already stored duplicate and
// dropped silently (HI-01). The result always satisfies domain.ValidateBatchID.
func requestBatchID(header string, body []byte, index int) string {
	if id, perr := nativeOTLPBatchID(header); perr == nil && id != "" {
		if index == 0 {
			return id
		}
		// A header close to MaxBatchIDLen has no room for the suffix: derive a
		// bounded id from it instead of truncating (which could collide).
		if candidate := id + "-" + strconv.Itoa(index); len(candidate) <= domain.MaxBatchIDLen {
			return candidate
		}
		sum := sha256.Sum256([]byte(id))
		return hashedBatchID(sum, index)
	}
	sum := sha256.Sum256(body)
	return hashedBatchID(sum, index)
}

// hashedBatchID renders a dedupe id from a body/header digest and the batch
// index: 33 hex characters plus "-<index>", always inside the protocol limits.
func hashedBatchID(sum [sha256.Size]byte, index int) string {
	return "h" + hex.EncodeToString(sum[:16]) + "-" + strconv.Itoa(index)
}

// nativeOTLPBatchID validates a client-supplied batch id header.
func nativeOTLPBatchID(header string) (string, *domain.ProtocolError) {
	id := strings.TrimSpace(header)
	if perr := domain.ValidateBatchID(id); perr != nil {
		return "", perr
	}
	return id, nil
}

// requestFormat reads the Content-Type of an OTLP request; an absent header
// means protobuf, which is what most OTLP exporters send.
func requestFormat(r *http.Request) (wireFormat, *domain.ProtocolError) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	switch {
	case ct == "", strings.Contains(ct, "protobuf"):
		return wireProtobuf, nil
	case strings.Contains(ct, "json"):
		return wireJSON, nil
	default:
		return wireProtobuf, domain.NewProtocolError(http.StatusUnsupportedMediaType,
			domain.CodeUnsupportedEncoding,
			"unsupported Content-Type %q (want application/x-protobuf or application/json)", ct)
	}
}

// unmarshal decodes an OTLP request body in the requested wire format.
func unmarshal(format wireFormat, body []byte, req proto.Message) *domain.ProtocolError {
	if format == wireJSON {
		opts := protojson.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: maxOTLPNestingDepth + 8}
		if err := opts.Unmarshal(body, req); err != nil {
			return domain.BadRequest(domain.CodeInvalidJSON, "invalid OTLP JSON body: %v", err)
		}
		return nil
	}
	if err := proto.Unmarshal(body, req); err != nil {
		return domain.BadRequest(domain.CodeInvalidJSON, "invalid OTLP protobuf body: %v", err)
	}
	return nil
}

// writeResponse writes an OTLP export response in the request's content type.
func writeResponse(w http.ResponseWriter, r *http.Request, msg proto.Message) {
	format, perr := requestFormat(r)
	if perr != nil {
		httpapi.WriteError(w, perr)
		return
	}
	if format == wireJSON {
		b, err := protojson.Marshal(msg)
		if err != nil {
			writeInternalError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
		return
	}
	b, err := proto.Marshal(msg)
	if err != nil {
		writeInternalError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

// writeInternalError is the fallback for an encoding failure of the response.
func writeInternalError(w http.ResponseWriter, err error) {
	slog.Default().Error("otlp: encoding response failed", slog.String("err", err.Error()))
	httpapi.WriteError(w, domain.BackendUnavailable("encoding the OTLP response failed"))
}

// rejectionSummary renders the rejection reasons as the partial-success error
// message, e.g. "invalid_level=2,missing_msg=1".
func rejectionSummary(counts map[string]int) string {
	if len(counts) == 0 {
		return ""
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	for i, k := range keys {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(k)
		sb.WriteString("=")
		sb.WriteString(strconv.Itoa(counts[k]))
	}
	return sb.String()
}
