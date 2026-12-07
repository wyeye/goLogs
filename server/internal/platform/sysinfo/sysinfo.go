// Package sysinfo serves GET /api/v1/system/info, the console endpoint that
// tells the Web UI which build, node and retention/query settings it talks to
// (docs/api.md §6). It is a transport adapter: the composition root passes the
// already validated configuration in, so the response never depends on a
// package global and never fails for a role that is not enabled on this node.
package sysinfo

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Path is the console endpoint served by this package.
const Path = "/api/v1/system/info"

// Config is the static information of one process. It contains no secrets: no
// token, DSN or object-store credential may ever be added here.
type Config struct {
	// Version is the build version (the ldflags variable of main).
	Version string
	// NodeID is the configured node name (not the leased snowflake id).
	NodeID string
	// Roles are the configured roles of this process.
	Roles []string
	// BucketTZ is the configured bucket time zone.
	BucketTZ string
	// HotDays and ColdDays are the retention periods in days.
	HotDays  int
	ColdDays int
	// HotMinLevel is the lowest level stored in the hot tables ("WARN").
	HotMinLevel string
	// SealLag and SegmentMaxAge are the configured sealing delays.
	SealLag       time.Duration
	SegmentMaxAge time.Duration
	// Clock is the time source (nil means kernel.SystemClock).
	Clock kernel.Clock
}

// Response is the exact JSON body of GET /api/v1/system/info
// (web/src/api/types.ts SystemInfo).
type Response struct {
	Version      string        `json:"version"`
	NodeID       string        `json:"node_id"`
	Roles        []string      `json:"roles"`
	ServerTimeUS int64         `json:"server_time_us"`
	BucketTZ     string        `json:"bucket_tz"`
	Retention    retentionJSON `json:"retention"`
	Query        queryJSON     `json:"query"`
	Chunker      chunkerJSON   `json:"chunker"`
}

type retentionJSON struct {
	HotDays     int    `json:"hot_days"`
	ColdDays    int    `json:"cold_days"`
	HotMinLevel string `json:"hot_min_level"`
}

type queryJSON struct {
	SealLagSeconds int64 `json:"seal_lag_seconds"`
}

type chunkerJSON struct {
	SegmentMaxAgeSeconds int64 `json:"segment_max_age_seconds"`
}

// Handler serves the system info endpoint. Console authentication is applied by
// the composition root (httpx.ConsoleAuth wraps the /api/v1 mux), exactly like
// the other console endpoints.
type Handler struct {
	cfg Config
}

// New returns a Handler over cfg.
func New(cfg Config) *Handler {
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	// Copy the roles so a caller mutating its slice later cannot change the
	// response while requests are being served.
	roles := make([]string, len(cfg.Roles))
	copy(roles, cfg.Roles)
	cfg.Roles = roles
	return &Handler{cfg: cfg}
}

// Routes registers the endpoint on mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc("GET "+Path, h.handle)
}

// Info returns the current response (used by the handler and tests).
func (h *Handler) Info() Response {
	now := h.cfg.Clock.Now()
	roles := h.cfg.Roles
	if roles == nil {
		roles = []string{}
	}
	return Response{
		Version:      h.cfg.Version,
		NodeID:       h.cfg.NodeID,
		Roles:        roles,
		ServerTimeUS: now.UnixMicro(),
		BucketTZ:     h.cfg.BucketTZ,
		Retention: retentionJSON{
			HotDays:     h.cfg.HotDays,
			ColdDays:    h.cfg.ColdDays,
			HotMinLevel: h.cfg.HotMinLevel,
		},
		Query: queryJSON{
			SealLagSeconds: int64(h.cfg.SealLag / time.Second),
		},
		Chunker: chunkerJSON{
			SegmentMaxAgeSeconds: int64(h.cfg.SegmentMaxAge / time.Second),
		},
	}
}

// handle implements GET /api/v1/system/info.
func (h *Handler) handle(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(h.Info())
}
