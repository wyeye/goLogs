package buffer

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
)

// Realistic NDJSON payload generator for the Redis buffer benchmarks
// (docs/perf-baseline.md §9/§10).
//
// The pre-R2 benchmark used one repeated text line 128 KiB long, which compresses
// by a meaningless factor (~440x) and says nothing about real logs. This is a port
// of cmd/golog-loadgen's generator: the message-size mix (80% 150-400 B, 15%
// ~1 KiB, 5% 2-8 KiB), random ids/trace ids/timestamps/numbers, the level mix and
// Java stack traces on ERROR lines. It is test-only code (this file is compiled
// into the test binary), so nothing here affects production.

// benchGen generates reproducible but varied log records.
type benchGen struct {
	rng   *rand.Rand
	runID string
	seq   int64
}

// newBenchGen returns a generator with the given seed.
func newBenchGen(seed int64) *benchGen {
	return &benchGen{rng: rand.New(rand.NewSource(seed)), runID: "bench"}
}

var benchWords = strings.Fields(`order payment user session cache timeout connection retry upstream gateway
inventory price coupon shipping warehouse queue consumer producer commit rollback transaction latency
handler request response status database index partition replica shard token refresh login logout
checkout cart product catalog search recommend notification email sms webhook callback scheduler worker`)

var benchLoggers = []string{
	"com.acme.order.OrderService", "com.acme.pay.PaymentClient", "http.server",
	"db.pool", "cache.redis", "mq.consumer",
}

var benchStackFrames = []string{
	"\tat com.acme.order.OrderService.create(OrderService.java:142)",
	"\tat com.acme.order.OrderController.post(OrderController.java:58)",
	"\tat org.springframework.web.servlet.FrameworkServlet.service(FrameworkServlet.java:883)",
	"\tat org.apache.catalina.core.StandardWrapperValve.invoke(StandardWrapperValve.java:197)",
	"\tat java.base/java.lang.Thread.run(Thread.java:840)",
}

// benchLogRecord mirrors the NDJSON the collector writes (logging/domain.LogRecord
// subset; only the size and the shape matter for a compression benchmark).
type benchLogRecord struct {
	TsUS    int64          `json:"ts_us"`
	Level   string         `json:"level"`
	Msg     string         `json:"msg"`
	TraceID string         `json:"trace_id,omitempty"`
	SpanID  string         `json:"span_id,omitempty"`
	Logger  string         `json:"logger,omitempty"`
	Thread  string         `json:"thread,omitempty"`
	Caller  string         `json:"caller,omitempty"`
	Fields  map[string]any `json:"fields,omitempty"`
	Error   *benchErr      `json:"error,omitempty"`
}

type benchErr struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

// sentence returns roughly n bytes of lorem-like text.
func (g *benchGen) sentence(n int) string {
	var b strings.Builder
	for b.Len() < n {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(benchWords[g.rng.Intn(len(benchWords))])
		if g.rng.Intn(6) == 0 {
			b.WriteByte('=')
			b.WriteString(strconv.Itoa(g.rng.Intn(100000)))
		}
	}
	return b.String()
}

// randHex returns n random hex characters.
func (g *benchGen) randHex(n int) string {
	const hex = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = hex[g.rng.Intn(16)]
	}
	return string(b)
}

// msgSize picks the message size of one record (the loadgen mix).
func (g *benchGen) msgSize() int {
	switch p := g.rng.Float64(); {
	case p < 0.80:
		return 150 + g.rng.Intn(250)
	case p < 0.95:
		return 900 + g.rng.Intn(300)
	default:
		return 2000 + g.rng.Intn(6000)
	}
}

// record builds the next record. hotWarn selects the level mix that puts the
// record at WARN (and, with the ERROR share, above the hot level).
func (g *benchGen) record(nowUS int64) benchLogRecord {
	g.seq++
	rec := benchLogRecord{
		TsUS:   nowUS - int64(g.rng.Intn(2_000_000)),
		Msg:    fmt.Sprintf("%s-%d ", g.runID, g.seq) + g.sentence(g.msgSize()),
		Logger: benchLoggers[g.rng.Intn(len(benchLoggers))],
		Thread: "worker-" + strconv.Itoa(g.rng.Intn(16)),
		Caller: "Handler.java:" + strconv.Itoa(10+g.rng.Intn(500)),
		Fields: map[string]any{"order_id": g.rng.Intn(10_000_000), "user": "u-" + strconv.Itoa(g.rng.Intn(50000))},
	}
	// Level mix of the load generator: 90% INFO, 8% WARN, 2% ERROR.
	switch p := g.rng.Float64(); {
	case p >= 0.98:
		rec.Level = "ERROR"
		rec.Error = &benchErr{
			Type:    "java.sql.SQLTimeoutException",
			Message: "query timed out",
			Stack: "java.sql.SQLTimeoutException: query timed out\n" +
				strings.Repeat(strings.Join(benchStackFrames, "\n")+"\n", 4+g.rng.Intn(8)),
		}
	case p >= 0.90:
		rec.Level = "WARN"
	default:
		rec.Level = "INFO"
	}
	if g.rng.Float64() < 0.3 {
		rec.TraceID = g.randHex(32)
		rec.SpanID = g.randHex(16)
	}
	return rec
}

// entry builds one buffer entry payload of about targetBytes NDJSON bytes, plus
// the hot subset (the WARN+ records, i.e. what ingest's hot split would write to
// the hot stream). count/hotCount are the number of records in each.
func (g *benchGen) entry(targetBytes int, nowUS int64) (payload, hot []byte, count, hotCount int) {
	payload = make([]byte, 0, targetBytes+len(benchStackFrames[0]))
	hot = make([]byte, 0, targetBytes/10)
	line := func(rec benchLogRecord) []byte {
		b, err := json.Marshal(&rec)
		if err != nil {
			panic(err) // unreachable for this record shape
		}
		return b
	}
	for len(payload) < targetBytes {
		rec := g.record(nowUS)
		b := line(rec)
		b = append(b, '\n')
		payload = append(payload, b...)
		count++
		if rec.Level != "INFO" {
			hot = append(hot, b...)
			hotCount++
		}
	}
	if hotCount == 0 {
		return payload, nil, count, 0
	}
	return payload, hot, count, hotCount
}
