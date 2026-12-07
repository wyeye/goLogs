package obs

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Readiness states reported in /readyz (docs/architecture.md §7).
const (
	// StatusOK means every check passed.
	StatusOK = "ok"
	// StatusWarning means only non-critical checks failed: the process serves
	// traffic but an operator should act (e.g. missing future day tables).
	StatusWarning = "warning"
	// StatusFailed means at least one critical dependency is unavailable.
	StatusFailed = "failed"
)

// Readiness defaults.
const (
	// DefaultCheckTimeout bounds one readiness check (a stuck database must not
	// hang /readyz).
	DefaultCheckTimeout = 3 * time.Second
	// DefaultReadinessCache is how long the readiness answer is cached, so a
	// scraping load balancer cannot turn /readyz into a database load test.
	DefaultReadinessCache = 2 * time.Second
)

// Check is one named readiness probe.
type Check struct {
	// Name is the stable check name shown in /readyz JSON and logs.
	Name string
	// Critical marks a dependency without which the process cannot serve. A
	// failing critical check makes /readyz return 503.
	Critical bool
	// Timeout bounds this check (default DefaultCheckTimeout).
	Timeout time.Duration
	// Fn reports nil when the check passes. It must honour the context.
	Fn func(ctx context.Context) error
}

// CheckResult is the JSON shape of one check of /readyz.
type CheckResult struct {
	Name      string  `json:"name"`
	Status    string  `json:"status"`
	Critical  bool    `json:"critical"`
	Error     string  `json:"error,omitempty"`
	ElapsedMS float64 `json:"elapsed_ms"`
}

// Report is the /readyz JSON body.
type Report struct {
	Status string        `json:"status"`
	TimeUS int64         `json:"time_us"`
	Checks []CheckResult `json:"checks"`
}

// ReadinessConfig configures a Readiness registry.
type ReadinessConfig struct {
	// CacheTTL is the answer cache lifetime (default DefaultReadinessCache).
	CacheTTL time.Duration
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives check failures (optional).
	Logger *slog.Logger
}

// Readiness holds the named checks of /readyz.
type Readiness struct {
	cfg ReadinessConfig

	mu       sync.Mutex
	checks   []Check
	cached   *Report
	cachedAt time.Time
	// flight is the refresh in progress, if any. Concurrent /readyz requests wait
	// for it instead of hammering the dependencies with their own probes (HI-04).
	flight *readinessFlight
}

// readinessFlight is one in-progress refresh: done is closed when the leader
// published (or skipped) the report, which every waiter then returns.
type readinessFlight struct {
	done chan struct{}
	rep  *Report
}

// NewReadiness returns an empty readiness registry.
func NewReadiness(cfg ReadinessConfig) *Readiness {
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = DefaultReadinessCache
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	return &Readiness{cfg: cfg}
}

// Add registers a check. It rejects an empty name and a nil probe. Registering
// the same name twice keeps the last one (useful when a role is added later).
func (r *Readiness) Add(check Check) error {
	if r == nil {
		return errString("obs: nil readiness")
	}
	if check.Name == "" {
		return errString("obs: readiness check needs a name")
	}
	if check.Fn == nil {
		return errString("obs: readiness check " + check.Name + " has no probe")
	}
	if check.Timeout <= 0 {
		check.Timeout = DefaultCheckTimeout
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.checks {
		if r.checks[i].Name == check.Name {
			r.checks[i] = check
			r.cached = nil
			return nil
		}
	}
	r.checks = append(r.checks, check)
	r.cached = nil
	return nil
}

// Report runs (or returns the cached) readiness report.
//
// The checks run with a context that ignores the caller's cancellation
// (context.WithoutCancel): a load balancer or an anonymous probe that disconnects
// must not turn the shared cache into a 503 for the next DefaultReadinessCache
// seconds (HI-04). Each check brings its own timeout, so a dead dependency still
// cannot hang the report. Concurrent callers coalesce onto one refresh, and a
// refresh whose caller went away is not cached.
func (r *Readiness) Report(ctx context.Context) Report {
	if r == nil {
		return Report{Status: StatusOK, TimeUS: time.Now().UnixMicro(), Checks: []CheckResult{}}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now := r.cfg.Clock.Now()
	r.mu.Lock()
	if rep, ok := r.freshLocked(now); ok {
		r.mu.Unlock()
		return rep
	}
	if f := r.flight; f != nil {
		r.mu.Unlock()
		// A refresh is already running: reuse its result instead of probing the
		// dependencies a second time. The probes are bounded by their timeouts.
		<-f.done
		return copyReport(*f.rep)
	}
	f := &readinessFlight{done: make(chan struct{})}
	r.flight = f
	checks := append([]Check(nil), r.checks...)
	r.mu.Unlock()

	rep := r.run(ctx, checks, now)

	r.mu.Lock()
	f.rep = &rep
	if r.flight == f {
		r.flight = nil
	}
	// Never cache a report produced for a caller that is gone: it may have been
	// cut short and would otherwise be served to everybody for the cache TTL.
	if ctx.Err() == nil {
		r.cached = &rep
		// Start the TTL when the probes finished, not when they started: a slow
		// probe should not shorten the cache window.
		r.cachedAt = r.cfg.Clock.Now()
	}
	close(f.done)
	r.mu.Unlock()
	return rep
}

// run executes every check concurrently and aggregates the report. The check
// context is detached from ctx's cancellation (see Report).
func (r *Readiness) run(ctx context.Context, checks []Check, now time.Time) Report {
	checkCtx := context.WithoutCancel(ctx)
	results := make([]CheckResult, len(checks))
	var wg sync.WaitGroup
	for i, c := range checks {
		wg.Add(1)
		go func(i int, c Check) {
			defer wg.Done()
			results[i] = runCheck(checkCtx, c)
		}(i, c)
	}
	wg.Wait()

	rep := Report{Status: StatusOK, TimeUS: now.UnixMicro(), Checks: results}
	for _, res := range results {
		switch {
		case res.Status == StatusFailed && res.Critical:
			rep.Status = StatusFailed
		case res.Status == StatusFailed && rep.Status == StatusOK:
			rep.Status = StatusWarning
		}
		if res.Status == StatusFailed && r.cfg.Logger != nil {
			r.cfg.Logger.Warn("readiness check failed",
				slog.String("check", res.Name),
				slog.Bool("critical", res.Critical),
				slog.String("err", res.Error))
		}
	}

	return rep
}

// freshLocked returns a copy of the cached report while it is still valid.
// Callers must hold r.mu.
func (r *Readiness) freshLocked(now time.Time) (Report, bool) {
	if r.cached == nil || now.Sub(r.cachedAt) >= r.cfg.CacheTTL {
		return Report{}, false
	}
	return copyReport(*r.cached), true
}

// copyReport returns a report the caller may keep and mutate.
func copyReport(rep Report) Report {
	rep.Checks = append([]CheckResult(nil), rep.Checks...)
	return rep
}

// runCheck executes one check with its timeout.
func runCheck(ctx context.Context, c Check) CheckResult {
	start := time.Now()
	checkCtx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	err := c.Fn(checkCtx)
	res := CheckResult{
		Name:      c.Name,
		Status:    StatusOK,
		Critical:  c.Critical,
		ElapsedMS: float64(time.Since(start).Microseconds()) / 1000,
	}
	if err != nil {
		res.Status = StatusFailed
		res.Error = err.Error()
	}
	return res
}

// Handler returns the /readyz handler: 200 when ready (or only warnings), 503
// when a critical check fails.
func (r *Readiness) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		rep := r.Report(req.Context())
		status := http.StatusOK
		if rep.Status == StatusFailed {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(rep)
	})
}

// BareHandler returns a /readyz handler that answers only the aggregate status
// ("ok"/"warning"/"failed", 200/503) without the per-check detail. It is what an
// unauthenticated caller gets when http.metrics_token protects the detailed
// report (R1-021): a load balancer can still probe, but dependency names and
// error strings are not exposed.
func (r *Readiness) BareHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		rep := r.Report(req.Context())
		status := http.StatusOK
		if rep.Status == StatusFailed {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": rep.Status})
	})
}

// HealthHandler returns the /healthz handler: 200 while the process is up
// (docs/api.md §6). It deliberately touches no dependency so a failing backend
// cannot make an orchestrator kill the process.
func (r *Readiness) HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		now := time.Now()
		if r != nil && r.cfg.Clock != nil {
			now = r.cfg.Clock.Now()
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  StatusOK,
			"time_us": now.UnixMicro(),
		})
	})
}

// Invalidate drops the cached report (every Add already does this; it exists for
// callers that want the next /readyz to run the checks immediately).
func (r *Readiness) Invalidate() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.cached = nil
	r.mu.Unlock()
}

// CheckCount returns the number of registered checks (diagnostics/tests).
func (r *Readiness) CheckCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.checks)
}
