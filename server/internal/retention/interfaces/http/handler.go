// Package httpapi implements the Retention HTTP endpoints:
//
//	GET /api/v1/retention-policies
//	PUT /api/v1/retention-policies
//	GET /api/v1/ops/ddl-plan?days=N
//
// The JSON shapes are exactly those of web/src/api/types.ts (RetentionPolicy,
// RetentionPoliciesResponse, DdlPlanResponse) and the mock server, and errors use
// the docs/api.md §1.1 envelope.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/retention/application"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// APIPrefix is the versioned API prefix (docs/api.md).
const APIPrefix = "/api/v1"

// Paths of the endpoints served by this package.
const (
	// PathRetentionPolicies is GET/PUT /api/v1/retention-policies.
	PathRetentionPolicies = APIPrefix + "/retention-policies"
	// PathDDLPlan is GET /api/v1/ops/ddl-plan.
	PathDDLPlan = APIPrefix + "/ops/ddl-plan"
)

// Limits of the handlers.
const (
	// maxBodyBytes caps the PUT body (4096 policies are ~1 MiB).
	maxBodyBytes = 1 << 20
	// DefaultPlanDays is the default ?days= value (docs/api.md §6).
	DefaultPlanDays = 3
	// MaxPlanDays is the largest accepted ?days= value.
	MaxPlanDays = 30
)

// PolicyService is the policy administration surface used by the handlers.
// *application.Service implements it.
type PolicyService interface {
	// List returns the configured policies.
	List(ctx context.Context) ([]domain.RetentionPolicy, error)
	// Replace validates and atomically replaces the whole policy set.
	Replace(ctx context.Context, ps []domain.RetentionPolicy) ([]domain.RetentionPolicy, error)
}

// Planner renders the DBA DDL plan. *application.TablePlanner implements it.
type Planner interface {
	DDLPlan(ctx context.Context, now time.Time, days int, loc *time.Location) (application.DDLPlan, error)
}

// Config configures a Handler.
type Config struct {
	// Policies is the policy administration service. Required.
	Policies PolicyService
	// Planner renders /ops/ddl-plan. Required.
	Planner Planner
	// Location is bucket_tz used for the DDL plan dates (default UTC).
	Location *time.Location
	// Clock is the time source of the DDL plan (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger is optional.
	Logger *slog.Logger
}

// Handler serves the retention and DDL-plan endpoints.
type Handler struct {
	cfg Config
}

// New returns a Handler.
func New(cfg Config) (*Handler, error) {
	if cfg.Policies == nil {
		return nil, errors.New("retention/http: nil PolicyService")
	}
	if cfg.Planner == nil {
		return nil, errors.New("retention/http: nil Planner")
	}
	if cfg.Location == nil {
		cfg.Location = time.UTC
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	return &Handler{cfg: cfg}, nil
}

// Routes registers the retention endpoints on mux. It is the convenience entry
// point Routes(mux, svc, planner).
func Routes(mux *http.ServeMux, svc PolicyService, planner Planner) error {
	h, err := New(Config{Policies: svc, Planner: planner})
	if err != nil {
		return err
	}
	h.Routes(mux)
	return nil
}

// Routes registers the endpoints on mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("GET "+PathRetentionPolicies, h.listPolicies)
	mux.HandleFunc("PUT "+PathRetentionPolicies, h.putPolicies)
	mux.HandleFunc("GET "+PathDDLPlan, h.ddlPlan)
}

// ---- JSON shapes (web/src/api/types.ts) ----------------------------------

// scopeJSON is RetentionScope. app_id is a decimal string (int64 as a JS-safe
// string), like the other identifiers of the API; absent means 0 (global).
type scopeJSON struct {
	AppID   string `json:"app_id,omitempty"`
	Service string `json:"service,omitempty"`
}

// policyJSON is RetentionPolicy.
type policyJSON struct {
	ID          string    `json:"id,omitempty"`
	Scope       scopeJSON `json:"scope"`
	HotDays     int       `json:"hot_days"`
	ColdDays    int       `json:"cold_days"`
	HotMinLevel string    `json:"hot_min_level"`
}

// policiesResponse is RetentionPoliciesResponse.
type policiesResponse struct {
	Items []policyJSON `json:"items"`
}

// ddlPlanResponse is DdlPlanResponse.
type ddlPlanResponse struct {
	Days       int                        `json:"days"`
	FromDate   string                     `json:"from_date"`
	ToDate     string                     `json:"to_date"`
	Statements []application.DDLStatement `json:"statements"`
}

// requestPolicy is one incoming policy (PUT). Pointers distinguish "absent" from
// a zero value so missing fields become INVALID_PARAM violations.
type requestPolicy struct {
	ID          string        `json:"id"`
	Scope       *requestScope `json:"scope"`
	HotDays     *int          `json:"hot_days"`
	ColdDays    *int          `json:"cold_days"`
	HotMinLevel *string       `json:"hot_min_level"`
}

// requestScope is the incoming RetentionScope; app_id accepts a JSON string or
// number (the UI sends strings).
type requestScope struct {
	AppID   flexID `json:"app_id"`
	Service string `json:"service"`
}

// requestPolicies is the PUT body.
type requestPolicies struct {
	Items *[]requestPolicy `json:"items"`
}

// flexID accepts a decimal string ("1001"), a JS-style "app-1001" prefix or a
// bare JSON number.
type flexID string

// UnmarshalJSON implements json.Unmarshaler.
func (f *flexID) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "null" {
		*f = ""
		return nil
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		var v string
		if err := json.Unmarshal(b, &v); err != nil {
			return err
		}
		*f = flexID(strings.TrimSpace(v))
		return nil
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return fmt.Errorf("app_id must be a string or a number")
	}
	*f = flexID(s)
	return nil
}

// parseAppID converts the flexible app id to int64 (0 = global).
func parseAppID(v flexID) (int64, error) {
	s := strings.TrimSpace(string(v))
	if s == "" {
		return 0, nil
	}
	s = strings.TrimPrefix(s, "app-")
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("app_id must be a non-negative integer")
	}
	return id, nil
}

// ---- handlers ------------------------------------------------------------

// listPolicies implements GET /retention-policies.
func (h *Handler) listPolicies(w http.ResponseWriter, r *http.Request) {
	ps, err := h.cfg.Policies.List(r.Context())
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, policiesResponse{Items: policyViews(ps)})
}

// putPolicies implements PUT /retention-policies (replace the whole set).
func (h *Handler) putPolicies(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeViolations(w, "cannot read the request body: "+err.Error(),
			[]domain.Violation{{Index: -1, Field: "body", Message: err.Error()}})
		return
	}
	var in requestPolicies
	if err := json.Unmarshal(body, &in); err != nil {
		writeViolations(w, "invalid JSON: "+err.Error(),
			[]domain.Violation{{Index: -1, Field: "body", Message: err.Error()}})
		return
	}
	if in.Items == nil {
		writeViolations(w, "items must be an array",
			[]domain.Violation{{Index: -1, Field: "items", Message: "items must be an array"}})
		return
	}
	policies, violations := decodePolicies(*in.Items)
	// Validate the invariants here as well: the application service does the
	// same, but the HTTP contract must be independent of the implementation.
	if err := domain.ValidatePolicies(policies); err != nil {
		var ve *domain.ValidationError
		if errors.As(err, &ve) {
			violations = append(violations, ve.Violations...)
		}
	}
	if len(violations) > 0 {
		writeViolations(w, "invalid retention policies", violations)
		return
	}
	saved, err := h.cfg.Policies.Replace(r.Context(), policies)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, policiesResponse{Items: policyViews(saved)})
}

// ddlPlan implements GET /ops/ddl-plan?days=.
func (h *Handler) ddlPlan(w http.ResponseWriter, r *http.Request) {
	days := DefaultPlanDays
	if raw := r.URL.Query().Get("days"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > MaxPlanDays {
			writeError(w, http.StatusBadRequest, "INVALID_PARAM",
				fmt.Sprintf("days must be an integer in 1..%d", MaxPlanDays), map[string]any{"days": raw})
			return
		}
		days = v
	}
	plan, err := h.cfg.Planner.DDLPlan(r.Context(), h.cfg.Clock.Now(), days, h.cfg.Location)
	if err != nil {
		h.fail(w, err)
		return
	}
	items := plan.Items
	if len(items) == 0 {
		items = fallbackStatements(plan.Statements)
	}
	writeJSON(w, http.StatusOK, ddlPlanResponse{
		Days:       plan.Days,
		FromDate:   plan.FromDate,
		ToDate:     plan.ToDate,
		Statements: items,
	})
}

// fallbackStatements wraps raw SQL strings when a planner only filled the SQL
// list (keeps the response shape stable).
func fallbackStatements(sqls []string) []application.DDLStatement {
	out := make([]application.DDLStatement, 0, len(sqls))
	for _, s := range sqls {
		out = append(out, application.DDLStatement{Action: "SQL", SQL: s})
	}
	return out
}

// decodePolicies converts the request items into policies, collecting the
// contract violations (index/field/message) reported as details.violations.
func decodePolicies(items []requestPolicy) ([]domain.RetentionPolicy, []domain.Violation) {
	out := make([]domain.RetentionPolicy, 0, len(items))
	var violations []domain.Violation
	add := func(i int, field, msg string) {
		violations = append(violations, domain.Violation{Index: i, Field: field, Message: msg})
	}
	for i, it := range items {
		var p domain.RetentionPolicy
		if it.Scope != nil {
			appID, err := parseAppID(it.Scope.AppID)
			if err != nil {
				add(i, "scope.app_id", err.Error())
			} else {
				p.AppID = appID
			}
			p.Service = strings.TrimSpace(it.Scope.Service)
		}
		if it.HotDays == nil {
			add(i, "hot_days", "hot_days is required")
		} else {
			p.HotDays = *it.HotDays
		}
		if it.ColdDays == nil {
			add(i, "cold_days", "cold_days is required")
		} else {
			p.ColdDays = *it.ColdDays
		}
		if it.HotMinLevel == nil {
			add(i, "hot_min_level", "hot_min_level is required")
		} else if level, ok := kernel.ParseLevel(*it.HotMinLevel); !ok {
			add(i, "hot_min_level", "hot_min_level must be a valid level (DEBUG..FATAL)")
		} else {
			p.HotMinLevel = level
		}
		out = append(out, p)
	}
	return out, violations
}

// policyViews converts policies to their JSON representation.
func policyViews(ps []domain.RetentionPolicy) []policyJSON {
	out := make([]policyJSON, 0, len(ps))
	for _, p := range ps {
		v := policyJSON{
			Scope:       scopeJSON{Service: p.Service},
			HotDays:     p.HotDays,
			ColdDays:    p.ColdDays,
			HotMinLevel: p.HotMinLevel.String(),
		}
		if p.ID != 0 {
			v.ID = strconv.FormatInt(p.ID, 10)
		}
		if p.AppID != 0 {
			v.Scope.AppID = strconv.FormatInt(p.AppID, 10)
		}
		out = append(out, v)
	}
	return out
}

// ---- error handling (docs/api.md §1.1) -----------------------------------

// errorBody is the `error` object of the envelope.
type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

// errorEnvelope is the API error response.
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

// fail maps an application/domain error to the API envelope. Internal error
// details (driver errors, host names, timeouts) stay in the server log and are
// never reflected to the caller; every error response is marked no-store.
func (h *Handler) fail(w http.ResponseWriter, err error) {
	var validation *domain.ValidationError
	switch {
	case errors.As(err, &validation):
		writeError(w, http.StatusBadRequest, "INVALID_PARAM", "invalid retention policies",
			map[string]any{"violations": validation.Violations})
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		if h.cfg.Logger != nil {
			h.cfg.Logger.Error("retention: http handler timed out", "path", PathRetentionPolicies, "err", err)
		}
		writeError(w, http.StatusGatewayTimeout, "QUERY_TIMEOUT", "retention policy request timed out", nil)
	case errors.Is(err, domain.ErrConflict):
		if h.cfg.Logger != nil {
			h.cfg.Logger.Warn("retention: http handler conflict", "path", PathRetentionPolicies, "err", err)
		}
		writeError(w, http.StatusConflict, "CONFLICT", "retention policy set changed concurrently; retry", nil)
	default:
		if h.cfg.Logger != nil {
			h.cfg.Logger.Error("retention: http handler failed", "path", PathRetentionPolicies, "err", err)
		}
		writeError(w, http.StatusServiceUnavailable, "BACKEND_UNAVAILABLE", "retention policy backend unavailable", nil)
	}
}

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		return // the response is already committed
	}
}

// writeViolations writes the INVALID_PARAM envelope with details.violations.
func writeViolations(w http.ResponseWriter, message string, violations []domain.Violation) {
	writeError(w, http.StatusBadRequest, "INVALID_PARAM", message, map[string]any{"violations": violations})
}

// writeError writes the docs/api.md §1.1 error envelope.
func writeError(w http.ResponseWriter, status int, code, message string, details any) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{Code: code, Message: message, Details: details}})
}
