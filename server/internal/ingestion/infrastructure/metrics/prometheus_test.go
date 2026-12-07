package metrics

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"
)

func scrape(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	rec := &responseRecorder{header: http.Header{}}
	req, err := http.NewRequest(http.MethodGet, "/metrics", nil)
	require.NoError(t, err)
	mux.ServeHTTP(rec, req)
	return rec.body.String()
}

type responseRecorder struct {
	header http.Header
	body   strings.Builder
	status int
}

func (r *responseRecorder) Header() http.Header         { return r.header }
func (r *responseRecorder) Write(b []byte) (int, error) { return r.body.Write(b) }
func (r *responseRecorder) WriteHeader(status int)      { r.status = status }

func TestPrometheusMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := NewPrometheusMetrics(reg)
	require.NoError(t, err)

	m.AddIngestBytes("acme", 1234)
	m.AddIngestRecords("log", 3)
	m.AddIngestRecords("span", 2)
	m.AddIngestDropped("sampling_rule", 4)
	m.AddIngestRejected("invalid_level", 1)
	m.ObserveRequest("log", 202, 12*time.Millisecond)

	out := scrape(t, reg)
	for _, want := range []string{
		`golog_ingest_bytes_total{app="acme"} 1234`,
		`golog_ingest_records_total{kind="log"} 3`,
		`golog_ingest_records_total{kind="span"} 2`,
		`golog_ingest_dropped_total{reason="sampling_rule"} 4`,
		`golog_ingest_rejected_total{reason="invalid_level"} 1`,
		`golog_ingest_request_duration_seconds_count{kind="log",status="202"} 1`,
	} {
		require.Contains(t, out, want)
	}

	// Registering the same metric set again is idempotent.
	_, err = NewPrometheusMetrics(reg)
	require.NoError(t, err)
}

// TestNilReceiverIsSafe is the CR-03 regression test: cmd/golog-server hands the
// UsageAggregator a method value (OnRowsDropped) before the metrics are built, so
// the aggregator can hold a nil *Prometheus. Calling it at the MaxRows limit must
// be a no-op instead of a nil-pointer panic in the ingest goroutine.
func TestNilReceiverIsSafe(t *testing.T) {
	var m *Prometheus
	require.NotPanics(t, func() {
		m.AddIngestBytes("app", 1)
		m.AddIngestRecords("log", 1)
		m.AddIngestDropped("reason", 1)
		m.AddIngestRejected("reason", 1)
		m.SetInflightBytes(1)
		m.AddIngestAdmissionRejected()
		m.AddCatalogUsageRowsDropped(1)
		m.ObserveRequest("log", 200, time.Millisecond)
		m.GroupCommitFlushed(2, time.Millisecond)
	})

	// The method value of a nil receiver is itself a valid function: the panic
	// happened inside the method body, which the guard now prevents.
	hook := m.AddCatalogUsageRowsDropped
	require.NotPanics(t, func() { hook(5) })
}
