package httpapi

import (
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
)

// Handler serves the native Collector endpoints (docs/protocol.md §1).
type Handler struct {
	svc *application.Service
}

// NewHandler returns a handler for the two native ingest endpoints.
func NewHandler(svc *application.Service) *Handler { return &Handler{svc: svc} }

// Routes registers POST /api/v1/ingest/logs and POST /api/v1/ingest/spans.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/ingest/logs", h.ServeLogs)
	mux.HandleFunc("POST /api/v1/ingest/spans", h.ServeSpans)
}

// ServeLogs handles POST /api/v1/ingest/logs.
func (h *Handler) ServeLogs(w http.ResponseWriter, r *http.Request) {
	h.serve(w, r, true)
}

// ServeSpans handles POST /api/v1/ingest/spans.
func (h *Handler) ServeSpans(w http.ResponseWriter, r *http.Request) {
	h.serve(w, r, false)
}

// serve runs one ingest request: authenticate (before reading the body, so an
// unauthorised client does not make the collector decompress anything) → read
// and decompress with the protocol limits → pipeline → response.
func (h *Handler) serve(w http.ResponseWriter, r *http.Request, logs bool) {
	start := time.Now()
	kind := "log"
	if !logs {
		kind = "span"
	}

	res, perr := h.ingest(r, logs)
	if perr != nil {
		WriteError(w, perr)
	} else {
		writeResult(w, res)
	}
	status := http.StatusAccepted
	if perr != nil {
		status = perr.Status
	}
	h.svc.Metrics().ObserveRequest(kind, status, time.Since(start))
}

// ingest performs authentication and the transport part of the pipeline.
func (h *Handler) ingest(r *http.Request, logs bool) (application.Result, *domain.ProtocolError) {
	apiKey, perr := BearerToken(r)
	if perr != nil {
		return application.Result{}, perr
	}
	app, perr := h.svc.Authenticate(r.Context(), apiKey)
	if perr != nil {
		return application.Result{}, perr
	}
	// Admission control (R1-010): reserve the request size before the body is
	// read, so an abusive tenant cannot make the collector hold dozens of
	// maximum-size batches at once.
	size := AdmissionSize(r, h.svc.Config().Limits)
	ticket, perr := h.svc.AdmitTicket(size)
	if perr != nil {
		return application.Result{}, perr
	}
	defer ticket.Release()
	// The estimate pays for the compressed body and a 4:1 decompressed copy;
	// decompressed bytes beyond it are charged while they are read (K-02).
	body, perr := ReadBodyAdmitted(r, h.svc.Config().Limits, ticket.Grow, PrepaidDecompressed(size))
	if perr != nil {
		return application.Result{}, perr
	}
	batchID := strings.TrimSpace(r.Header.Get("X-Golog-Batch-Id"))
	if logs {
		return h.svc.IngestLogsAuthorized(r.Context(), app, body, batchID)
	}
	return h.svc.IngestSpansAuthorized(r.Context(), app, body, batchID)
}

// admissionCostFactor is how many times the compressed body size a request is
// charged against the in-flight budget. A request costs the compressed body, the
// decompressed copy (up to 4× max_compressed_bytes) and the decoded JSON, so 5×
// the compressed size is a reasonable estimate that keeps small batches cheap
// (R1-010).
const admissionCostFactor = 5

// AdmissionSize is the number of bytes one request is charged against the
// collector's in-flight budget: the declared Content-Length when the client sent
// one, otherwise the protocol's maximum compressed body (the worst case the
// request can cost), scaled by admissionCostFactor.
func AdmissionSize(r *http.Request, lim domain.Limits) int64 {
	size := int64(0)
	if r != nil && r.ContentLength > 0 {
		size = r.ContentLength
	} else {
		lim = lim.WithDefaults()
		size = lim.MaxCompressedBytes
	}
	return size * admissionCostFactor
}

// PrepaidDecompressed is the number of decompressed bytes an admission estimate
// of the given size already pays for: the estimate is admissionCostFactor times
// the compressed size, i.e. the compressed body plus a decompressed copy of
// (admissionCostFactor-1) times its size.
func PrepaidDecompressed(admitted int64) int64 {
	return admitted - admitted/admissionCostFactor
}

// BearerToken extracts the API key of the Authorization header
// (docs/protocol.md §1: `Authorization: Bearer gl_<env>_<random>`).
func BearerToken(r *http.Request) (string, *domain.ProtocolError) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if auth == "" {
		return "", domain.Unauthorized("missing Authorization header")
	}
	scheme, token, ok := strings.Cut(auth, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		return "", domain.Unauthorized("malformed Authorization header (want `Bearer <api-key>`)")
	}
	return strings.TrimSpace(token), nil
}

// errorBody is the protocol error response of docs/protocol.md §4.2.
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeResult writes the 202 Accepted body of docs/protocol.md §4.1.
func writeResult(w http.ResponseWriter, res application.Result) {
	if res.Rejected == nil {
		res.Rejected = []domain.Rejection{}
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(res)
}

// WriteError writes a protocol error (docs/protocol.md §4.2), including the
// Retry-After and X-Golog-Reason headers of 429 responses.
func WriteError(w http.ResponseWriter, perr *domain.ProtocolError) {
	header := w.Header()
	header.Set("Content-Type", "application/json; charset=utf-8")
	if perr.Status == http.StatusTooManyRequests {
		if reason := perr.ReasonCode(); reason != "" {
			header.Set("X-Golog-Reason", reason)
		}
		header.Set("Retry-After", strconv.Itoa(retryAfterSeconds(perr.RetryAfter)))
	}
	w.WriteHeader(perr.Status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: errorDetail{Code: perr.Code, Message: perr.Message}})
}

// retryAfterSeconds converts a retry hint to the whole seconds the protocol
// uses, at least one.
func retryAfterSeconds(d time.Duration) int {
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		secs = 1
	}
	return secs
}
