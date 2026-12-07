package golog

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBodyPoolSharedAcrossClients is a regression test for the package-wide
// body buffer pool: a Client must not return its encode buffer to the pool
// while it is still being compressed. Run it with -race; several Clients send
// concurrently.
//
// The fake collector below deliberately decodes every body (gunzip + JSON) and
// counts the records of every batch. Corruption caused by a prematurely reused
// buffer therefore fails the test twice: as invalid gzip/JSON and as a record
// count that is lower than what the clients logged. It also catches silently
// dropped records, which the original "discard the body" collector could not.
func TestBodyPoolSharedAcrossClients(t *testing.T) {
	const (
		clients          = 4
		recordsPerClient = 3000
	)
	var received int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading request body: %v", err)
			http.Error(w, "read", http.StatusBadRequest)
			return
		}
		body := raw
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(bytes.NewReader(raw))
			if err != nil {
				t.Errorf("bad gzip body (%d bytes): %v", len(raw), err)
				http.Error(w, "bad gzip", http.StatusBadRequest)
				return
			}
			body, err = io.ReadAll(zr)
			_ = zr.Close()
			if err != nil {
				t.Errorf("bad gzip body (%d bytes): %v", len(raw), err)
				http.Error(w, "bad gzip", http.StatusBadRequest)
				return
			}
		}
		var batch struct {
			Logs  []json.RawMessage `json:"logs"`
			Spans []json.RawMessage `json:"spans"`
		}
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Errorf("invalid JSON body (%d bytes): %v", len(body), err)
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		atomic.AddInt64(&received, int64(len(batch.Logs)+len(batch.Spans)))
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":[]}`))
	}))
	defer srv.Close()

	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		name := "pool" + string(rune('a'+i))
		c, err := New(Config{
			Endpoint: srv.URL, APIKey: "gl_test_key", Service: name,
			BatchMaxRecords: 20, FlushInterval: 5 * time.Millisecond,
			// Generous queue: the test must fail on corruption/drops, not on
			// the handler's own backpressure while the sender catches up.
			QueueSize: 20000,
		})
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			l := slog.New(c.Handler())
			for j := 0; j < recordsPerClient; j++ {
				l.Info(name + strings.Repeat("x", 200+j%50))
			}
			// Generous timeout: every Close must succeed (it drains the queue
			// and flushes the last batch).
			if err := c.Close(30 * time.Second); err != nil {
				t.Errorf("Close(%s): %v", name, err)
			}
		}()
	}
	wg.Wait()

	want := int64(clients * recordsPerClient)
	if got := atomic.LoadInt64(&received); got != want {
		t.Fatalf("collector decoded %d records, want %d (records were corrupted or dropped)", got, want)
	}
}
