// Command golog-loadgen is a load generator for the goLogs native ingest
// protocol (docs/protocol.md). It produces a realistic mix of log batches (level
// mix, message size distribution, stack traces, trace correlation) plus the
// matching span batches at a constant or stepped rate, retries 429/5xx like an
// SDK, and reports achieved rate, latency percentiles and accepted record
// counts so the lead can verify "no loss" against the server afterwards.
//
//	golog-loadgen --endpoint http://127.0.0.1:8080 --api-key gl_dev_... \
//	  --rate 2300 --duration 10m --peak-rate 12000 --peak-after 11m --peak-duration 60s
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type config struct {
	endpoint     string
	apiKey       string
	rate         float64
	peakRate     float64
	peakAfter    time.Duration
	peakDuration time.Duration
	duration     time.Duration
	services     int
	instances    int
	batchSize    int
	workers      int
	traceFrac    float64
	seed         int64
	runID        string
	reportPath   string
	progress     time.Duration
	maxRetries   int
}

// stats are updated by the workers.
type stats struct {
	sentBatches, okBatches, failedBatches, retries atomic.Int64
	recordsOffered, recordsAccepted                atomic.Int64
	recordsByLevel                                 [4]atomic.Int64 // INFO, WARN, ERROR, other
	spansAccepted                                  atomic.Int64
	rawBytes, wireBytes                            atomic.Int64
	status429, status5xx, statusOther, netErrors   atomic.Int64
	duplicates                                     atomic.Int64
	generatorOverruns                              atomic.Int64 // batches that could not be scheduled in time

	latMu sync.Mutex
	lat   []time.Duration
}

func (s *stats) observe(d time.Duration) {
	s.latMu.Lock()
	s.lat = append(s.lat, d)
	s.latMu.Unlock()
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

// job is one batch to send.
type job struct {
	kind    string // "logs" or "spans"
	service int
	body    []byte // plain JSON
	records int
	levels  [4]int
	spans   int
}

func main() {
	var c config
	flag.StringVar(&c.endpoint, "endpoint", "http://127.0.0.1:8080", "collector base URL")
	flag.StringVar(&c.apiKey, "api-key", "", "ingest API key (gl_...)")
	flag.Float64Var(&c.rate, "rate", 2300, "records/s of the base phase")
	flag.Float64Var(&c.peakRate, "peak-rate", 0, "records/s during the peak phase (0 = none)")
	flag.DurationVar(&c.peakAfter, "peak-after", 0, "start of the peak phase, relative to the start")
	flag.DurationVar(&c.peakDuration, "peak-duration", 60*time.Second, "length of the peak phase")
	flag.DurationVar(&c.duration, "duration", 60*time.Second, "total run time (the peak phase must fit inside)")
	flag.IntVar(&c.services, "services", 20, "number of distinct services")
	flag.IntVar(&c.instances, "instances-per-service", 3, "instances per service")
	flag.IntVar(&c.batchSize, "batch-size", 200, "records per batch")
	flag.IntVar(&c.workers, "concurrency", 32, "concurrent HTTP senders")
	flag.Float64Var(&c.traceFrac, "trace-fraction", 0.3, "fraction of records that belong to a trace (span batches are sent for them)")
	flag.Int64Var(&c.seed, "seed", time.Now().UnixNano(), "random seed")
	flag.StringVar(&c.runID, "run-id", "", "token embedded in every message (default: random)")
	flag.StringVar(&c.reportPath, "report", "", "write the JSON report here")
	flag.DurationVar(&c.progress, "progress", 10*time.Second, "progress line interval (0 = off)")
	flag.IntVar(&c.maxRetries, "max-retries", 8, "retries per batch on 429/5xx/network errors")
	flag.Parse()
	if c.apiKey == "" {
		fmt.Fprintln(os.Stderr, "golog-loadgen: --api-key is required")
		os.Exit(2)
	}
	if c.runID == "" {
		c.runID = strconv.FormatInt(c.seed&0xffffff, 36)
	}
	if c.batchSize < 1 || c.services < 1 || c.instances < 1 || c.workers < 1 {
		fmt.Fprintln(os.Stderr, "golog-loadgen: invalid sizing flags")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rep := run(ctx, c)
	out, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(out))
	if c.reportPath != "" {
		if err := os.WriteFile(c.reportPath, out, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write report:", err)
			os.Exit(1)
		}
	}
}

type report struct {
	RunID            string  `json:"run_id"`
	DurationSec      float64 `json:"duration_sec"`
	TargetRate       float64 `json:"target_rate"`
	AchievedRate     float64 `json:"achieved_records_per_sec"`
	RecordsOffered   int64   `json:"records_offered"`
	RecordsAccepted  int64   `json:"records_accepted"`
	RecordsInfo      int64   `json:"records_info"`
	RecordsWarn      int64   `json:"records_warn"`
	RecordsError     int64   `json:"records_error"`
	SpansAccepted    int64   `json:"spans_accepted"`
	BatchesSent      int64   `json:"batches_sent"`
	BatchesOK        int64   `json:"batches_ok"`
	BatchesFailed    int64   `json:"batches_failed"`
	Retries          int64   `json:"retries"`
	Status429        int64   `json:"status_429"`
	Status5xx        int64   `json:"status_5xx"`
	StatusOther      int64   `json:"status_other"`
	NetErrors        int64   `json:"net_errors"`
	GeneratorOverrun int64   `json:"generator_overruns"`
	RawMB            float64 `json:"raw_mb"`
	WireMB           float64 `json:"wire_mb"`
	P50ms            float64 `json:"latency_p50_ms"`
	P95ms            float64 `json:"latency_p95_ms"`
	P99ms            float64 `json:"latency_p99_ms"`
	MaxMS            float64 `json:"latency_max_ms"`
}

func run(ctx context.Context, c config) report {
	var st stats
	// Pre-generated resources.
	type res struct{ service, instance string }
	var resources []res
	for s := 0; s < c.services; s++ {
		for i := 0; i < c.instances; i++ {
			resources = append(resources, res{
				service:  fmt.Sprintf("lt-svc-%02d", s),
				instance: fmt.Sprintf("lt-svc-%02d-pod-%d", s, i),
			})
		}
	}

	jobs := make(chan job, c.workers*4)
	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        c.workers * 2,
			MaxIdleConnsPerHost: c.workers * 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	var wg sync.WaitGroup
	for w := 0; w < c.workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				send(ctx, client, c, &st, j)
			}
		}()
	}

	start := time.Now()
	rateAt := func(elapsed time.Duration) float64 {
		if c.peakRate > 0 && elapsed >= c.peakAfter && elapsed < c.peakAfter+c.peakDuration {
			return c.peakRate
		}
		return c.rate
	}

	// Progress reporter.
	progDone := make(chan struct{})
	if c.progress > 0 {
		go func() {
			t := time.NewTicker(c.progress)
			defer t.Stop()
			var lastRecs int64
			var lastT = start
			for {
				select {
				case <-progDone:
					return
				case now := <-t.C:
					recs := st.recordsAccepted.Load()
					dt := now.Sub(lastT).Seconds()
					fmt.Fprintf(os.Stderr, "[loadgen %5.0fs] target=%.0f/s accepted=%d (%.0f/s) 429=%d 5xx=%d neterr=%d retries=%d failed=%d overruns=%d\n",
						now.Sub(start).Seconds(), rateAt(now.Sub(start)), recs, float64(recs-lastRecs)/dt,
						st.status429.Load(), st.status5xx.Load(), st.netErrors.Load(), st.retries.Load(),
						st.failedBatches.Load(), st.generatorOverruns.Load())
					lastRecs, lastT = recs, now
				}
			}
		}()
	}

	// Generator: schedule log batches at the instantaneous rate. Each log batch
	// is followed by the span batch of its traced records.
	rng := rand.New(rand.NewSource(c.seed))
	var seq int64
	next := start
	for ctx.Err() == nil {
		elapsed := time.Since(start)
		if elapsed >= c.duration {
			break
		}
		r := rateAt(elapsed)
		interval := time.Duration(float64(time.Second) * float64(c.batchSize) / r)
		next = next.Add(interval)
		if d := time.Until(next); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
			}
		} else if d < -time.Second {
			// We are more than a second behind schedule (workers saturated):
			// do not build an unbounded burst, just record the overrun.
			st.generatorOverruns.Add(1)
			next = time.Now()
		}
		rs := resources[rng.Intn(len(resources))]
		lj, sj := buildBatches(rng, c, rs.service, rs.instance, &seq)
		select {
		case jobs <- lj:
		case <-ctx.Done():
		}
		if sj != nil {
			select {
			case jobs <- *sj:
			case <-ctx.Done():
			}
		}
	}
	close(jobs)
	wg.Wait()
	close(progDone)
	total := time.Since(start)

	st.latMu.Lock()
	lat := append([]time.Duration(nil), st.lat...)
	st.latMu.Unlock()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return report{
		RunID: c.runID, DurationSec: total.Seconds(), TargetRate: c.rate,
		AchievedRate:   float64(st.recordsAccepted.Load()) / total.Seconds(),
		RecordsOffered: st.recordsOffered.Load(), RecordsAccepted: st.recordsAccepted.Load(),
		RecordsInfo: st.recordsByLevel[0].Load(), RecordsWarn: st.recordsByLevel[1].Load(),
		RecordsError: st.recordsByLevel[2].Load(), SpansAccepted: st.spansAccepted.Load(),
		BatchesSent: st.sentBatches.Load(), BatchesOK: st.okBatches.Load(), BatchesFailed: st.failedBatches.Load(),
		Retries: st.retries.Load(), Status429: st.status429.Load(), Status5xx: st.status5xx.Load(),
		StatusOther: st.statusOther.Load(), NetErrors: st.netErrors.Load(),
		GeneratorOverrun: st.generatorOverruns.Load(),
		RawMB:            float64(st.rawBytes.Load()) / (1 << 20), WireMB: float64(st.wireBytes.Load()) / (1 << 20),
		P50ms: ms(pct(lat, 0.50)), P95ms: ms(pct(lat, 0.95)), P99ms: ms(pct(lat, 0.99)),
		MaxMS: ms(pct(lat, 1)),
	}
}

// ---------------------------------------------------------------------------
// sending
// ---------------------------------------------------------------------------

func gz(b []byte) []byte {
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	_, _ = zw.Write(b)
	_ = zw.Close()
	return buf.Bytes()
}

func send(ctx context.Context, client *http.Client, c config, st *stats, j job) {
	path := "/api/v1/ingest/logs"
	if j.kind == "spans" {
		path = "/api/v1/ingest/spans"
	}
	body := gz(j.body)
	var batchID string
	{
		// batch_id from the body is embedded; extract cheaply.
		const marker = `"batch_id":"`
		if i := bytes.Index(j.body, []byte(marker)); i >= 0 {
			rest := j.body[i+len(marker):]
			if k := bytes.IndexByte(rest, '"'); k >= 0 {
				batchID = string(rest[:k])
			}
		}
	}
	st.sentBatches.Add(1)
	if j.kind == "logs" {
		st.recordsOffered.Add(int64(j.records))
	}
	st.rawBytes.Add(int64(len(j.body)))
	st.wireBytes.Add(int64(len(body)))
	backoff := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		t0 := time.Now()
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		req.Header.Set("Content-Encoding", "gzip")
		if batchID != "" {
			req.Header.Set("X-Golog-Batch-Id", batchID)
		}
		resp, err := client.Do(req)
		var code int
		var retryAfter time.Duration
		if err != nil {
			if ctx.Err() != nil {
				st.failedBatches.Add(1)
				return
			}
			st.netErrors.Add(1)
		} else {
			code = resp.StatusCode
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if n, e := strconv.Atoi(ra); e == nil {
					retryAfter = time.Duration(n) * time.Second
				}
			}
		}
		if code >= 200 && code < 300 {
			st.observe(time.Since(t0))
			st.okBatches.Add(1)
			if j.kind == "logs" {
				st.recordsAccepted.Add(int64(j.records))
				for i := range j.levels {
					st.recordsByLevel[i].Add(int64(j.levels[i]))
				}
			} else {
				st.spansAccepted.Add(int64(j.spans))
			}
			return
		}
		switch {
		case code == 429:
			st.status429.Add(1)
		case code >= 500:
			st.status5xx.Add(1)
		case code != 0:
			st.statusOther.Add(1)
			st.failedBatches.Add(1) // 4xx other than 429 is not retryable
			return
		}
		if attempt >= c.maxRetries {
			st.failedBatches.Add(1)
			return
		}
		st.retries.Add(1)
		wait := backoff
		if retryAfter > wait {
			wait = retryAfter
		}
		wait += time.Duration(rand.Int63n(int64(wait/2) + 1))
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			st.failedBatches.Add(1)
			return
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// ---------------------------------------------------------------------------
// data generation
// ---------------------------------------------------------------------------

var words = strings.Fields(`order payment user session cache timeout connection retry upstream gateway
inventory price coupon shipping warehouse queue consumer producer commit rollback transaction latency
handler request response status database index partition replica shard token refresh login logout
checkout cart product catalog search recommend notification email sms webhook callback scheduler worker`)

var loggers = []string{"com.acme.order.OrderService", "com.acme.pay.PaymentClient", "http.server", "db.pool", "cache.redis", "mq.consumer"}

var stackFrames = []string{
	"\tat com.acme.order.OrderService.create(OrderService.java:142)",
	"\tat com.acme.order.OrderController.post(OrderController.java:58)",
	"\tat org.springframework.web.servlet.FrameworkServlet.service(FrameworkServlet.java:883)",
	"\tat org.apache.catalina.core.StandardWrapperValve.invoke(StandardWrapperValve.java:197)",
	"\tat java.base/java.lang.Thread.run(Thread.java:840)",
}

func sentence(rng *rand.Rand, n int) string {
	var b strings.Builder
	for b.Len() < n {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(words[rng.Intn(len(words))])
		if rng.Intn(6) == 0 {
			b.WriteByte('=')
			b.WriteString(strconv.Itoa(rng.Intn(100000)))
		}
	}
	return b.String()
}

func randHex(rng *rand.Rand, n int) string {
	const hex = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = hex[rng.Intn(16)]
	}
	return string(b)
}

func msgSize(rng *rand.Rand) int {
	switch p := rng.Float64(); {
	case p < 0.80:
		return 150 + rng.Intn(250)
	case p < 0.95:
		return 900 + rng.Intn(300)
	default:
		return 2000 + rng.Intn(6000)
	}
}

type logRec struct {
	TsUS    int64          `json:"ts_us"`
	Level   string         `json:"level"`
	Msg     string         `json:"msg"`
	TraceID string         `json:"trace_id,omitempty"`
	SpanID  string         `json:"span_id,omitempty"`
	Logger  string         `json:"logger,omitempty"`
	Thread  string         `json:"thread,omitempty"`
	Caller  string         `json:"caller,omitempty"`
	Fields  map[string]any `json:"fields,omitempty"`
	Error   *errRec        `json:"error,omitempty"`
}

type errRec struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

type spanRec struct {
	TraceID    string         `json:"trace_id"`
	SpanID     string         `json:"span_id"`
	ParentSpan string         `json:"parent_span_id,omitempty"`
	Name       string         `json:"name"`
	Kind       string         `json:"kind"`
	StartUS    int64          `json:"start_us"`
	DurationUS int64          `json:"duration_us"`
	Status     string         `json:"status"`
	Attrs      map[string]any `json:"attrs,omitempty"`
}

func resourceDoc(service, instance string) map[string]any {
	return map[string]any{
		"service": service, "instance": instance, "version": "1.0.0", "env": "loadtest",
		"host": "lt-host", "lang": "other", "sdk": "golog-loadgen/0.1.0",
	}
}

func buildBatches(rng *rand.Rand, c config, service, instance string, seq *int64) (job, *job) {
	now := time.Now().UnixMicro()
	logs := make([]logRec, 0, c.batchSize)
	var spans []spanRec
	var levels [4]int
	for i := 0; i < c.batchSize; i++ {
		*seq++
		ts := now - int64(rng.Intn(2_000_000))
		p := rng.Float64()
		lvl, li := "INFO", 0
		switch {
		case p >= 0.98:
			lvl, li = "ERROR", 2
		case p >= 0.90:
			lvl, li = "WARN", 1
		}
		levels[li]++
		rec := logRec{
			TsUS: ts, Level: lvl,
			Msg:    fmt.Sprintf("lt%s-%d ", c.runID, *seq) + sentence(rng, msgSize(rng)),
			Logger: loggers[rng.Intn(len(loggers))], Thread: "worker-" + strconv.Itoa(rng.Intn(16)),
			Caller: "Handler.java:" + strconv.Itoa(10+rng.Intn(500)),
			Fields: map[string]any{"order_id": rng.Intn(10_000_000), "user": "u-" + strconv.Itoa(rng.Intn(50000))},
		}
		if lvl == "ERROR" {
			rec.Error = &errRec{
				Type: "java.sql.SQLTimeoutException", Message: "query timed out",
				Stack: "java.sql.SQLTimeoutException: query timed out\n" + strings.Repeat(strings.Join(stackFrames, "\n")+"\n", 4+rng.Intn(8)),
			}
		}
		if rng.Float64() < c.traceFrac {
			tid := randHex(rng, 32)
			root := randHex(rng, 16)
			rec.TraceID, rec.SpanID = tid, root
			dur := int64(5_000 + rng.Intn(80_000))
			spans = append(spans,
				spanRec{TraceID: tid, SpanID: root, Name: "GET /api/order/{id}", Kind: "SERVER", StartUS: ts - dur,
					DurationUS: dur, Status: map[bool]string{true: "ERROR", false: "OK"}[lvl == "ERROR"],
					Attrs: map[string]any{"http.method": "GET", "http.status_code": 200}},
				spanRec{TraceID: tid, SpanID: randHex(rng, 16), ParentSpan: root, Name: "SELECT orders", Kind: "CLIENT",
					StartUS: ts - dur + 500, DurationUS: dur / 2, Status: "OK", Attrs: map[string]any{"db.system": "mysql"}},
			)
		}
		logs = append(logs, rec)
	}
	*seq += 0
	batchID := "lt" + c.runID + "-" + strconv.FormatInt(*seq, 36) + "-" + randHex(rng, 6)
	body, _ := json.Marshal(map[string]any{
		"v": 1, "batch_id": batchID, "resource": resourceDoc(service, instance), "logs": logs,
	})
	lj := job{kind: "logs", body: body, records: len(logs), levels: levels}
	if len(spans) == 0 {
		return lj, nil
	}
	sbody, _ := json.Marshal(map[string]any{
		"v": 1, "batch_id": batchID + "-s", "resource": resourceDoc(service, instance), "spans": spans,
	})
	sj := job{kind: "spans", body: sbody, spans: len(spans)}
	return lj, &sj
}
