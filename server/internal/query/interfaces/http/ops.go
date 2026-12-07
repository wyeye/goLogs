package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// ChunkDTO is one row of GET /ops/chunks (web/src/api/types.ts ChunkSummary,
// docs/api.md §6). JSON field names and shapes are the UI contract; empty
// strings and zero counts are emitted because the UI table renders every
// column.
type ChunkDTO struct {
	SegmentID     string `json:"segment_id"`
	Kind          string `json:"kind"`
	Service       string `json:"service"`
	BucketStartUS int64  `json:"bucket_start_us"`
	MinTsUS       int64  `json:"min_ts_us"`
	MaxTsUS       int64  `json:"max_ts_us"`
	Rows          int64  `json:"rows"`
	RawBytes      int64  `json:"raw_bytes"`
	StoredBytes   int64  `json:"stored_bytes"`
	S3Key         string `json:"s3_key"`
	State         string `json:"state"`
}

// ChunkListResponse is the body of GET /ops/chunks
// (web/src/api/types.ts ChunkListResponse).
type ChunkListResponse struct {
	Items    []ChunkDTO             `json:"items"`
	Window   queryapp.QueryWindow   `json:"window"`
	Warnings []queryapp.WarningCode `json:"warnings"`
}

// newOpsWindowPolicy builds the window policy of GET /ops/chunks: the stats
// family (retention floor = cold_days) with a 24h window bound (T12b brief;
// tighter than the 31d stats window because a manifest listing is an ops tool).
// base supplies the deployment's hot/cold retention; nil means the documented
// defaults.
func newOpsWindowPolicy(base *querydomain.WindowPolicy) (*querydomain.WindowPolicy, error) {
	cfg := querydomain.WindowPolicyConfig{}
	if base != nil {
		cfg = base.Config()
	}
	cfg.StatsWindow = MaxOpsWindow
	policy, err := querydomain.NewWindowPolicy(cfg)
	if err != nil {
		return nil, fmt.Errorf("query/http: build ops window policy: %w", err)
	}
	return policy, nil
}

// parseSegmentKind parses the `kind` parameter of /ops/chunks: log (default) or
// span.
func parseSegmentKind(r *http.Request) (loggingdomain.SegmentKind, *apiError) {
	switch kind := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("kind"))); kind {
	case "", "log", "logs":
		return loggingdomain.SegmentLog, nil
	case "span", "spans":
		return loggingdomain.SegmentSpan, nil
	default:
		return 0, invalidParam("kind", "kind must be log or span", map[string]any{"value": kind})
	}
}

// listChunks implements GET /ops/chunks?kind=&service=&from=&to=
// (docs/api.md §6).
func (h *Handler) listChunks(w http.ResponseWriter, r *http.Request) {
	if h.deps.Ops == nil {
		h.writeError(w, r, &apiError{
			Status:  http.StatusServiceUnavailable,
			Code:    httpx.CodeBackendUnavailable,
			Message: "the chunk manifest is not available on this node",
		})
		return
	}
	rng, aerr := queryparams.ParseRange(r.URL.Query())
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	kind, aerr := parseSegmentKind(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	services, aerr := queryparams.ParseServices(r.URL.Query(), MaxServeServices)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}

	now := h.cfg.Clock.Now()
	if err := h.opsPolicy.Check(querydomain.KindStats, rng, now); err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	window, clamped, ok := h.opsPolicy.ClampToRetention(rng, querydomain.KindStats, now)
	if !ok {
		h.writeError(w, r, h.mapError(&querydomain.WindowError{
			Code:            querydomain.CodeTimeRangeOutOfRetention,
			Kind:            querydomain.KindStats,
			MaxWindow:       h.opsPolicy.MaxWindow(querydomain.KindStats),
			Window:          rng.Size(),
			RetentionFromUS: h.opsPolicy.RetentionFloorUS(querydomain.KindStats, now),
		}))
		return
	}
	warnings := make([]queryapp.WarningCode, 0, 1)
	if clamped {
		warnings = append(warnings, queryapp.WarningWindowClamped)
	}

	ctx, cancel := h.requestContext(r)
	defer cancel()
	items, err := h.deps.Ops.ListChunks(ctx, kind, services, window)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	if items == nil {
		items = []ChunkDTO{}
	}
	if len(items) > MaxOpsChunks {
		items = items[:MaxOpsChunks]
	}
	h.writeJSON(w, http.StatusOK, ChunkListResponse{
		Items:    items,
		Window:   queryapp.QueryWindow{FromUS: window.FromUS(), ToUS: window.ToUS(), Clamped: clamped},
		Warnings: warnings,
	})
}

// ManifestOps adapts a logging domain.ChunkManifestRepository to OpsAPI. It is
// the production implementation wired by the composition root.
type ManifestOps struct {
	repo loggingdomain.ChunkManifestRepository
}

var _ OpsAPI = (*ManifestOps)(nil)

// NewManifestOps returns an OpsAPI over repo.
func NewManifestOps(repo loggingdomain.ChunkManifestRepository) (*ManifestOps, error) {
	if repo == nil {
		return nil, errors.New("query/http: nil ChunkManifestRepository")
	}
	return &ManifestOps{repo: repo}, nil
}

// ListChunks implements OpsAPI: it lists the COMMITTED segments of kind whose
// event-time range may overlap rng (docs/storage.md §3.2 pruning happens in the
// repository). The repository query is bounded by MaxOpsChunks rows (R1-019).
func (m *ManifestOps) ListChunks(ctx context.Context, kind loggingdomain.SegmentKind, services []string, rng kernel.TimeRange) ([]ChunkDTO, error) {
	rows, err := m.repo.Find(ctx, loggingdomain.ManifestQuery{
		Kind:     kind,
		Services: services,
		Range:    rng,
		// The response is cut to MaxOpsChunks anyway; passing the same bound as
		// the row limit keeps the repository from materialising a whole 24h
		// window in Go memory before the truncation (R1-019).
		Limit: MaxOpsChunks,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: list chunk manifest: %w", queryapp.ErrUnavailable, err)
	}
	out := make([]ChunkDTO, len(rows))
	for i, row := range rows {
		out[i] = ChunkDTO{
			SegmentID:     row.SegmentID,
			Kind:          row.Kind.String(),
			Service:       row.Service,
			BucketStartUS: row.BucketStartUS,
			MinTsUS:       row.MinTsUS,
			MaxTsUS:       row.MaxTsUS,
			Rows:          row.RowCount,
			RawBytes:      row.RawBytes,
			StoredBytes:   row.StoredBytes,
			S3Key:         row.S3Key,
			State:         chunkStateName(row.State),
		}
	}
	return out, nil
}

// chunkStateName renders a manifest state as the UI expects it.
func chunkStateName(state loggingdomain.ChunkState) string {
	switch state {
	case loggingdomain.ChunkCommitted:
		return "COMMITTED"
	case loggingdomain.ChunkCompacted:
		return "COMPACTED"
	case loggingdomain.ChunkExpired:
		return "EXPIRED"
	}
	return "UNKNOWN"
}
