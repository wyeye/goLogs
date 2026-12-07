// Package ingestion assembles the Ingestion bounded context: the Collector
// pipeline (docs/architecture.md §3.2), the native HTTP endpoints and the
// OTLP/HTTP anti-corruption layer of docs/protocol.md §8.
package ingestion

import (
	"net/http"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	httpapi "github.com/wyeye/goLogs/server/internal/ingestion/interfaces/http"
	"github.com/wyeye/goLogs/server/internal/ingestion/interfaces/otlp"
)

// Config is the ingestion configuration (see application.Config).
type Config = application.Config

// Deps are the ingestion collaborators (see application.Deps).
type Deps = application.Deps

// Service is the assembled Collector: the pipeline plus its transports.
type Service struct {
	*application.Service
	native *httpapi.Handler
	otlp   *otlp.Handler
}

// NewService assembles the Collector. Auth, Deps.Buffer and Deps.IDs are
// required; Redis-backed features need Deps.Redis (or explicit ports).
func NewService(cfg Config, deps Deps) (*Service, error) {
	svc, err := application.NewService(cfg, deps)
	if err != nil {
		return nil, err
	}
	return &Service{
		Service: svc,
		native:  httpapi.NewHandler(svc),
		otlp:    otlp.NewHandler(svc),
	}, nil
}

// Routes registers the four Collector endpoints on mux:
//
//	POST /api/v1/ingest/logs   native log batch  (docs/protocol.md §2)
//	POST /api/v1/ingest/spans  native span batch (docs/protocol.md §3)
//	POST /v1/logs              OTLP logs  (docs/protocol.md §8)
//	POST /v1/traces            OTLP traces
func (s *Service) Routes(mux *http.ServeMux) {
	s.native.Routes(mux)
	s.otlp.Routes(mux)
}
