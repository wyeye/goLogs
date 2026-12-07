// Package obs provides the process-level observability of golog-server
// (docs/architecture.md §7): the Prometheus registry and /metrics handler,
// the /healthz and /readyz endpoints, the slog logger factory and the concrete
// metrics adapters of the Chunker, HotIndexer, Compactor and cold readers.
//
// It is a platform package: it knows the metric names and the shape of the
// self-monitoring interfaces, but none of the business rules.
package obs

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry is the process metric registry. It is a Prometheus registry with the
// standard Go and process collectors already registered, so every component of
// the composition root can register its own collectors on it.
type Registry struct {
	*prometheus.Registry
	handler http.Handler
}

// NewRegistry returns a registry with the Go runtime and process collectors
// registered (docs/architecture.md §7: /metrics).
func NewRegistry() *Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return &Registry{
		Registry: reg,
		handler:  promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}),
	}
}

// Registerer returns the registry as a prometheus.Registerer (for components
// that accept an interface, e.g. ingestion/infrastructure/metrics).
func (r *Registry) Registerer() prometheus.Registerer {
	if r == nil || r.Registry == nil {
		return nil
	}
	return r.Registry
}

// Handler returns the /metrics handler of the registry.
func (r *Registry) Handler() http.Handler {
	if r == nil || r.handler == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "metrics registry is not initialised", http.StatusInternalServerError)
		})
	}
	return r.handler
}

// Register registers c, tolerating a collector that is already registered (the
// same metric set may be re-registered by a restarted in-process server, e.g.
// in tests).
func (r *Registry) Register(c prometheus.Collector) error {
	if r == nil || r.Registry == nil {
		return fmt.Errorf("obs: nil registry")
	}
	if c == nil {
		return fmt.Errorf("obs: nil collector")
	}
	if err := r.Registry.Register(c); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			// Re-registration happens when an in-process server is restarted
			// (tests) or two components share one metric set.
			return nil
		}
		return fmt.Errorf("obs: register collector: %w", err)
	}
	return nil
}

// MetricsHandler returns a handler for an arbitrary gatherer; it exists for
// tests that need a private registry.
func MetricsHandler(g prometheus.Gatherer) http.Handler {
	return promhttp.HandlerFor(g, promhttp.HandlerOpts{})
}

// DefaultBufferSampleInterval is how often the buffer gauges are refreshed
// (docs/architecture.md §7).
const DefaultBufferSampleInterval = 10 * time.Second
