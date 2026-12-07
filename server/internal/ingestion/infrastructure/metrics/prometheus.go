// Package metrics implements the Collector's self-monitoring counters
// (docs/architecture.md §7) for Prometheus.
package metrics

import (
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Prometheus implements application.Metrics with the metric names of
// docs/architecture.md §7.
type Prometheus struct {
	bytes            *prometheus.CounterVec
	records          *prometheus.CounterVec
	dropped          *prometheus.CounterVec
	rejected         *prometheus.CounterVec
	duration         *prometheus.HistogramVec
	inflight         *prometheus.GaugeVec
	admitted         *prometheus.CounterVec
	usageRowsDropped prometheus.Counter
	// R2 group commit (docs/perf-design.md §5 R2 item 2).
	groupCommitEntries prometheus.Histogram
	groupCommitWait    prometheus.Histogram
}

// NewPrometheusMetrics builds the collector metrics and registers them on reg.
// Registering the same collectors twice (e.g. two collectors in one process, or
// repeated tests) is not an error.
func NewPrometheusMetrics(reg prometheus.Registerer) (*Prometheus, error) {
	m := &Prometheus{
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "golog_ingest_bytes_total",
			Help: "Decompressed ingest bytes per application.",
		}, []string{"app"}),
		records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "golog_ingest_records_total",
			Help: "Records written to the durable buffer per kind.",
		}, []string{"kind"}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "golog_ingest_dropped_total",
			Help: "Records dropped by sampling rules per reason.",
		}, []string{"reason"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "golog_ingest_rejected_total",
			Help: "Records rejected by validation per reason.",
		}, []string{"reason"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "golog_ingest_request_duration_seconds",
			Help:    "Ingest request latency per kind and HTTP status.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"kind", "status"}),
	}
	m.inflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "golog_ingest_inflight_bytes",
		Help: "Ingest request bytes currently admitted by the collector (admission budget).",
	}, nil)
	m.admitted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "golog_ingest_admission_rejected_total",
		Help: "Ingest requests rejected because the in-flight byte budget was exhausted.",
	}, nil)
	m.usageRowsDropped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "golog_catalog_usage_rows_dropped_total",
		Help: "Usage counters not recorded because the aggregator row budget was full.",
	})
	m.groupCommitEntries = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "golog_ingest_group_commit_entries",
		Help:    "Ingest requests merged into one buffer entry per group-commit flush.",
		Buckets: []float64{1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64},
	})
	m.groupCommitWait = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "golog_ingest_group_commit_wait_seconds",
		Help:    "Time the slowest contributor of a group-commit flush waited from arrival to the Append result.",
		Buckets: []float64{0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	})
	if reg == nil {
		return m, nil
	}
	for _, c := range []prometheus.Collector{m.bytes, m.records, m.dropped, m.rejected, m.duration, m.inflight, m.admitted, m.usageRowsDropped,
		m.groupCommitEntries, m.groupCommitWait} {
		if err := reg.Register(c); err != nil {
			var already prometheus.AlreadyRegisteredError
			if errors.As(err, &already) {
				continue
			}
			return nil, err
		}
	}
	return m, nil
}

// AddIngestBytes implements application.Metrics.
func (m *Prometheus) AddIngestBytes(app string, n int64) {
	if m == nil {
		return
	}
	m.bytes.WithLabelValues(app).Add(float64(n))
}

// AddIngestRecords implements application.Metrics.
func (m *Prometheus) AddIngestRecords(kind string, n int64) {
	if m == nil {
		return
	}
	m.records.WithLabelValues(kind).Add(float64(n))
}

// AddIngestDropped implements application.Metrics.
func (m *Prometheus) AddIngestDropped(reason string, n int64) {
	if m == nil {
		return
	}
	m.dropped.WithLabelValues(reason).Add(float64(n))
}

// AddIngestRejected implements application.Metrics.
func (m *Prometheus) AddIngestRejected(reason string, n int64) {
	if m == nil {
		return
	}
	m.rejected.WithLabelValues(reason).Add(float64(n))
}

// SetInflightBytes implements application.Metrics.
func (m *Prometheus) SetInflightBytes(n int64) {
	if m == nil {
		return
	}
	m.inflight.WithLabelValues().Set(float64(n))
}

// AddIngestAdmissionRejected implements application.Metrics.
func (m *Prometheus) AddIngestAdmissionRejected() {
	if m == nil {
		return
	}
	m.admitted.WithLabelValues().Inc()
}

// GroupCommitFlushed implements application.GroupCommitMetrics: one observation
// of the entries merged per flush and of the longest contributor wait.
func (m *Prometheus) GroupCommitFlushed(entries int, wait time.Duration) {
	if m == nil || entries <= 0 {
		return
	}
	m.groupCommitEntries.Observe(float64(entries))
	m.groupCommitWait.Observe(wait.Seconds())
}

// AddCatalogUsageRowsDropped counts usage counters dropped by the aggregator's
// row budget (catalog.UsageAggregatorConfig.OnRowsDropped).
func (m *Prometheus) AddCatalogUsageRowsDropped(n int) {
	if m == nil || n <= 0 {
		return
	}
	m.usageRowsDropped.Add(float64(n))
}

// ObserveRequest implements application.Metrics.
func (m *Prometheus) ObserveRequest(kind string, status int, d time.Duration) {
	if m == nil {
		return
	}
	m.duration.WithLabelValues(kind, strconv.Itoa(status)).Observe(d.Seconds())
}
