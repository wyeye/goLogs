package application

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
)

// admission is the process-wide in-flight byte budget of the Collector (R1-010).
//
// Reading a request costs the compressed body plus the decompressed copy plus
// the decoded JSON, so a handful of concurrent maximum-size batches can exhaust
// a collector's memory. Transports therefore reserve the request size before
// reading the body and release it when the request is finished; a request that
// does not fit is answered 429 backpressure with a Retry-After hint, which the
// SDKs already understand.
type admission struct {
	budget int64

	mu    sync.Mutex
	used  int64
	peak  int64
	onSet func(int64) // metric gauge callback (optional)
}

// newAdmission returns a limiter with the given budget (<= 0 disables it).
func newAdmission(budget int64, onSet func(int64)) *admission {
	return &admission{budget: budget, onSet: onSet}
}

// disabled reports whether the limiter admits everything.
func (a *admission) disabled() bool { return a == nil || a.budget <= 0 }

// acquire reserves n bytes. ok=false means the budget is exhausted.
func (a *admission) acquire(n int64) bool {
	if a.disabled() {
		return true
	}
	if n <= 0 {
		n = 0
	}
	if n > a.budget {
		// A single request larger than the whole budget could never be admitted;
		// admit it anyway rather than rejecting every such request forever.
		n = a.budget
	}
	a.mu.Lock()
	if a.used+n > a.budget {
		a.mu.Unlock()
		return false
	}
	a.used += n
	if a.used > a.peak {
		a.peak = a.used
	}
	used := a.used
	a.mu.Unlock()
	if a.onSet != nil {
		a.onSet(used)
	}
	return true
}

// release returns n bytes to the budget and wakes waiters.
func (a *admission) release(n int64) {
	if a.disabled() {
		return
	}
	if n <= 0 {
		n = 0
	}
	if n > a.budget {
		n = a.budget
	}
	a.mu.Lock()
	a.used -= n
	if a.used < 0 {
		a.used = 0
	}
	used := a.used
	a.mu.Unlock()
	if a.onSet != nil {
		a.onSet(used)
	}
}

// usedBytes reports the currently reserved bytes (observability/tests).
func (a *admission) usedBytes() int64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// peakBytes reports the highest reservation seen (observability/tests).
func (a *admission) peakBytes() int64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peak
}

// Ticket is one request's reservation of the admission budget. It starts with
// the size estimated from the headers and can Grow while the body is decoded, so
// a highly compressible body (100KB of gzip that expands to 16MiB) is charged
// for what it really costs instead of for its compressed size (K-02).
type Ticket struct {
	s        *Service
	mu       sync.Mutex
	held     int64
	released bool
}

// AdmitTicket reserves n bytes of the ingest admission budget for the duration
// of one request and returns the Ticket that tracks the reservation. A nil error
// is a successful reservation; a 429 backpressure error means the budget is
// exhausted.
//
// Transports call it with the header-derived estimate *before* reading the
// body, so the memory of a request that would not fit is never allocated, and
// then Grow the ticket as the decompressed size becomes known.
func (s *Service) AdmitTicket(n int64) (*Ticket, *domain.ProtocolError) {
	if s == nil || s.admission == nil || s.admission.disabled() {
		return &Ticket{released: true}, nil
	}
	if n < 0 {
		n = 0
	}
	if !s.admission.acquire(n) {
		s.deps.Metrics.AddIngestAdmissionRejected()
		return nil, admissionBackpressure()
	}
	return &Ticket{s: s, held: min(n, s.admission.budget)}, nil
}

// Grow reserves extra more bytes for the request (decompressed body bytes
// beyond the up-front estimate). A 429 backpressure error means the budget is
// exhausted; the caller must stop reading and answer it.
func (t *Ticket) Grow(extra int64) *domain.ProtocolError {
	if t == nil || t.s == nil || extra <= 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.released {
		return nil
	}
	if !t.s.admission.acquire(extra) {
		t.s.deps.Metrics.AddIngestAdmissionRejected()
		return admissionBackpressure()
	}
	t.held += min(extra, t.s.admission.budget)
	return nil
}

// Release returns the whole reservation to the budget. It is idempotent.
func (t *Ticket) Release() {
	if t == nil || t.s == nil {
		return
	}
	t.mu.Lock()
	if t.released {
		t.mu.Unlock()
		return
	}
	t.released = true
	held := t.held
	t.mu.Unlock()
	t.s.admission.release(held)
}

func admissionBackpressure() *domain.ProtocolError {
	return domain.RateLimited(domain.CodeBackpressure,
		"collector is at its in-flight ingestion budget, retry later", time.Second)
}

// Admit is AdmitTicket for callers that never grow the reservation: it returns
// the release function of a fixed reservation of n bytes.
func (s *Service) Admit(n int64) (release func(), perr *domain.ProtocolError) {
	t, perr := s.AdmitTicket(n)
	if perr != nil {
		return func() {}, perr
	}
	return t.Release, nil
}

// InflightBytes reports the bytes currently admitted by this collector.
func (s *Service) InflightBytes() int64 {
	if s == nil {
		return 0
	}
	return s.admission.usedBytes()
}

// newAttemptToken returns a random per-attempt dedupe token.
func (s *Service) newAttemptToken() string {
	if s != nil && s.newToken != nil {
		return s.newToken()
	}
	return randomToken()
}

// randomToken returns 8 random bytes as 16 hex characters.
func randomToken() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().Format(time.RFC3339Nano)))
	}
	return hex.EncodeToString(b[:])
}
