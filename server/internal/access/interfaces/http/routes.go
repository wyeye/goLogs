// Package http exposes the Access admin endpoints (docs/api.md §6) on a
// http.ServeMux: applications, API keys and sampling rules.
//
// The JSON shapes are the contract consumed by the Web UI
// (web/src/api/types.ts and web/mock/server.mjs): ids are strings, times are
// epoch microseconds, keys/quota use the same field names. Errors use the
// docs/api.md §1.1 envelope with codes INVALID_PARAM (400), NOT_FOUND (404),
// CONFLICT (409), INTERNAL (500) and BACKEND_UNAVAILABLE (503, a retryable
// environmental failure such as an id generator that cannot allocate).
//
// Console authentication (the deployment token of docs/architecture.md §8) is
// NOT handled here; a middleware is expected to wrap the mux.
package http

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// API limits.
const (
	// DefaultMaxBodyBytes is the request body limit (1 MiB).
	DefaultMaxBodyBytes int64 = 1 << 20
	// MaxPageSize is the largest accepted ?limit=.
	MaxPageSize = 1000
)

// Option customises Routes.
type Option func(*options)

type options struct {
	logger  *slog.Logger
	maxBody int64
}

// WithLogger sets the logger used for internal (500) errors. The default is
// slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithMaxBodyBytes overrides the 1 MiB request body limit.
func WithMaxBodyBytes(n int64) Option {
	return func(o *options) {
		if n > 0 {
			o.maxBody = n
		}
	}
}

// Routes registers the Access admin endpoints on mux:
//
//	GET    /api/v1/apps
//	POST   /api/v1/apps
//	GET    /api/v1/apps/{id}
//	PATCH  /api/v1/apps/{id}
//	POST   /api/v1/apps/{id}/keys
//	DELETE /api/v1/apps/{id}/keys/{keyId}
//	GET    /api/v1/apps/{id}/sampling-rules
//	PUT    /api/v1/apps/{id}/sampling-rules
//
// It panics if svc is nil, which is a wiring bug, not a runtime condition.
func Routes(mux *http.ServeMux, svc *application.Service, opts ...Option) {
	if mux == nil {
		panic("access/http: nil mux")
	}
	if svc == nil {
		panic("access/http: nil application service")
	}
	o := options{logger: slog.Default(), maxBody: DefaultMaxBodyBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	h := &handler{svc: svc, logger: o.logger, maxBody: o.maxBody}
	mux.HandleFunc("GET /api/v1/apps", h.listApps)
	mux.HandleFunc("POST /api/v1/apps", h.createApp)
	mux.HandleFunc("GET /api/v1/apps/{id}", h.getApp)
	mux.HandleFunc("PATCH /api/v1/apps/{id}", h.updateApp)
	mux.HandleFunc("POST /api/v1/apps/{id}/keys", h.issueKey)
	mux.HandleFunc("DELETE /api/v1/apps/{id}/keys/{keyId}", h.revokeKey)
	mux.HandleFunc("GET /api/v1/apps/{id}/sampling-rules", h.getRules)
	mux.HandleFunc("PUT /api/v1/apps/{id}/sampling-rules", h.putRules)
}

// handler holds the shared dependencies of the endpoints.
type handler struct {
	svc     *application.Service
	logger  *slog.Logger
	maxBody int64
}

func (h *handler) listApps(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := parsePaging(r)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	apps, err := h.svc.ListApplications(r.Context(), domain.ListOptions{Limit: limit, Offset: offset})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	items := make([]appJSON, 0, len(apps))
	for _, app := range apps {
		items = append(items, toAppJSON(app))
	}
	h.writeJSON(w, http.StatusOK, appListResponse{Items: items})
}

func (h *handler) createApp(w http.ResponseWriter, r *http.Request) {
	var req createAppRequest
	if err := h.decode(w, r, &req, true); err != nil {
		h.fail(w, r, err)
		return
	}
	status := domain.StatusActive
	if req.Status != "" {
		parsed, ok := domain.ParseStatus(req.Status)
		if !ok {
			h.fail(w, r, &paramError{message: "status must be ACTIVE or DISABLED"})
			return
		}
		status = parsed
	}
	in := application.RegisterApplicationInput{
		Name:        req.Name,
		Description: req.Description,
		Status:      status,
	}
	if req.Quota != nil {
		in.DailyBytes = req.Quota.DailyBytes
		in.RateBps = req.Quota.RateBps
	}
	app, err := h.svc.RegisterApplication(r.Context(), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusCreated, toAppJSON(app))
}

func (h *handler) getApp(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	app, err := h.svc.GetApplication(r.Context(), id)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, toAppJSON(app))
}

func (h *handler) updateApp(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	var req patchAppRequest
	if err := h.decode(w, r, &req, false); err != nil {
		h.fail(w, r, err)
		return
	}
	in, err := patchInput(&req)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	app, err := h.svc.UpdateApplication(r.Context(), id, in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, toAppJSON(app))
}

func (h *handler) issueKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	var req issueKeyRequest
	if err := h.decode(w, r, &req, false); err != nil {
		h.fail(w, r, err)
		return
	}
	env := req.Env
	if env == "" {
		env = domain.DefaultKeyEnv
	}
	key, plaintext, err := h.svc.IssueKey(r.Context(), id, env, req.ExpiresUS)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	// The response carries the one-time plaintext key: no cache, no revalidation.
	w.Header().Set("Cache-Control", "no-store")
	h.writeJSON(w, http.StatusCreated, createKeyResponse{Key: toKeyJSON(key), Plaintext: plaintext})
}

func (h *handler) revokeKey(w http.ResponseWriter, r *http.Request) {
	appID, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	keyID, err := pathID(r, "keyId", "key id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if err := h.svc.RevokeKey(r.Context(), appID, keyID); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) getRules(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	policy, err := h.svc.GetSamplingRules(r.Context(), id)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, toRulesResponse(policy.Rules))
}

func (h *handler) putRules(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id", "app id")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	var req putRulesRequest
	if err := h.decode(w, r, &req, true); err != nil {
		h.fail(w, r, err)
		return
	}
	rules, err := toDomainRules(req.Rules)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	policy, err := h.svc.SetSamplingRules(r.Context(), id, rules)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, toRulesResponse(policy.Rules))
}

// decode reads one JSON value from the request body into dst, rejecting unknown
// fields. When required is false an empty body is accepted.
func (h *handler) decode(w http.ResponseWriter, r *http.Request, dst any, required bool) error {
	maxBody := h.maxBody
	if maxBody <= 0 {
		maxBody = DefaultMaxBodyBytes
	}
	body := http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) && !required {
			return nil
		}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return &paramError{message: fmt.Sprintf("request body exceeds %d bytes", maxBody)}
		}
		return &paramError{message: "invalid JSON body: " + err.Error()}
	}
	// Exactly one JSON value per request.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return &paramError{message: "invalid JSON body: unexpected trailing content"}
	}
	return nil
}

func (h *handler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		h.logger.Error("access api: encode response", "error", err)
	}
}

// errorDetail is the docs/api.md §1.1 error object.
type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

// paramError is a request problem detected by the HTTP layer itself (bad path
// parameter, malformed JSON, unknown field). It maps to 400 INVALID_PARAM.
type paramError struct {
	message string
	details any
}

// Error implements error.
func (e *paramError) Error() string { return e.message }

// Unwrap makes every paramError a classified application.ErrInvalid.
func (e *paramError) Unwrap() error { return application.ErrInvalid }

// fail maps an error to the docs/api.md §1.1 envelope.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	var (
		paramErr *paramError
		valErr   *application.ValidationError
	)
	switch {
	case errors.Is(err, application.ErrNotFound):
		h.writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error(), nil)
	case errors.Is(err, application.ErrConflict):
		h.writeError(w, http.StatusConflict, "CONFLICT", err.Error(), nil)
	case errors.Is(err, application.ErrUnavailable):
		// An environmental failure (the snowflake generator refused to allocate,
		// e.g. after the node-id lease was lost) is retryable and belongs to the
		// node, not to the request: 503 with a generic message, and an error log
		// for the operator.
		h.logger.ErrorContext(r.Context(), "access api: backend unavailable",
			"method", r.Method, "path", r.URL.Path, "error", err)
		h.writeError(w, http.StatusServiceUnavailable, "BACKEND_UNAVAILABLE",
			"the service cannot allocate ids right now, retry later", nil)
	case errors.Is(err, application.ErrInvalid):
		var details any
		if errors.As(err, &paramErr) {
			details = paramErr.details
		}
		if errors.As(err, &valErr) {
			details = valErr.Details
		}
		h.writeError(w, http.StatusBadRequest, "INVALID_PARAM", err.Error(), details)
	default:
		h.logger.ErrorContext(r.Context(), "access api: internal error",
			"method", r.Method, "path", r.URL.Path, "error", err)
		h.writeError(w, http.StatusInternalServerError, "INTERNAL", "internal error", nil)
	}
}

func (h *handler) writeError(w http.ResponseWriter, status int, code, message string, details any) {
	h.writeJSON(w, status, errorEnvelope{Error: errorDetail{Code: code, Message: message, Details: details}})
}

// pathID parses a positive decimal path parameter.
func pathID(r *http.Request, name, what string) (int64, error) {
	raw := r.PathValue(name)
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0, &paramError{message: what + " must be a positive integer"}
	}
	return v, nil
}

// parsePaging parses the optional limit/offset query parameters.
func parsePaging(r *http.Request) (limit, offset int, err error) {
	q := r.URL.Query()
	if raw := q.Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 0 || limit > MaxPageSize {
			return 0, 0, &paramError{message: fmt.Sprintf("limit must be an integer between 0 and %d", MaxPageSize)}
		}
	}
	if raw := q.Get("offset"); raw != "" {
		offset, err = strconv.Atoi(raw)
		if err != nil || offset < 0 {
			return 0, 0, &paramError{message: "offset must be a non-negative integer"}
		}
	}
	return limit, offset, nil
}

// decodeStrict unmarshals raw into dst rejecting unknown fields.
func decodeStrict(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing content")
	}
	return nil
}

// toDomainRules converts request rules into domain rules.
func toDomainRules(in []ruleInput) ([]domain.SamplingRule, error) {
	out := make([]domain.SamplingRule, 0, len(in))
	for i, ri := range in {
		if ri.LevelRange == nil {
			return nil, &paramError{message: fmt.Sprintf("rules[%d].level_range is required", i)}
		}
		min, ok := kernel.ParseLevel(ri.LevelRange.Min)
		if !ok {
			return nil, &paramError{message: fmt.Sprintf("rules[%d].level_range.min must be a valid level", i)}
		}
		max, ok := kernel.ParseLevel(ri.LevelRange.Max)
		if !ok {
			return nil, &paramError{message: fmt.Sprintf("rules[%d].level_range.max must be a valid level", i)}
		}
		action, ok := domain.ParseSamplingAction(ri.Action)
		if !ok {
			return nil, &paramError{message: fmt.Sprintf("rules[%d].action must be KEEP, DROP or SAMPLE", i)}
		}
		enabled := true
		if ri.Enabled != nil {
			enabled = *ri.Enabled
		}
		// An id that is not a positive decimal (e.g. the mock's "rule-1") means
		// "new rule"; the service assigns a fresh snowflake id.
		var id int64
		if ri.ID != "" {
			if v, err := strconv.ParseInt(ri.ID, 10, 64); err == nil && v > 0 {
				id = v
			}
		}
		out = append(out, domain.SamplingRule{
			ID:       id,
			Service:  ri.Service,
			Priority: ri.Priority,
			LevelMin: min,
			LevelMax: max,
			Action:   action,
			RatioPPM: ri.RatioPPM,
			Enabled:  enabled,
		})
	}
	return out, nil
}
