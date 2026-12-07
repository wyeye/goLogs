// Command go-inventory is the Go service of the cross-language goLogs example:
// a plain net/http server, instrumented with the Go SDK
// (docs/examples.md).
//
//	go java-gateway  --GET /api/order/{id}-->  go-inventory
//	go-inventory     --GET /price/{id}------>  py-pricing
//
// The service shows the three SDK integration points a real Go service needs:
//
//   - log/slog bridged to goLogs through golog.Client.Handler(), so every
//     record carries trace_id/span_id from the request context;
//   - the net/http middleware, which extracts the inbound traceparent, starts
//     the SERVER span and writes X-Trace-Id;
//   - golog.WrapTransport on the outbound *http.Client, which starts the CLIENT
//     span and injects traceparent into the call to the Python service.
//
// GET /inventory/boom additionally produces the ERROR path: it calls the
// Python /price/boom endpoint and logs the downstream failure with the
// protocol error object (type/message/stack).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	golog "github.com/wyeye/goLogs/sdk/go"
	gologmw "github.com/wyeye/goLogs/sdk/go/middleware/nethttp"
)

// Defaults of the example; every value can be overridden with the environment.
const (
	defaultAddr       = "127.0.0.1:8081"
	defaultPricingURL = "http://127.0.0.1:8082"
	defaultService    = "go-inventory"
	warehouse         = "wh-berlin"
	lowStockThreshold = 20
	shutdownTimeout   = 10 * time.Second
	outboundTimeout   = 5 * time.Second
)

func main() {
	if err := run(); err != nil {
		slog.Error("go-inventory: fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	addr := envOr("INVENTORY_ADDR", defaultAddr)
	pricingURL := envOr("PRICING_URL", defaultPricingURL)
	service := envOr("GOLOG_SERVICE", defaultService)

	// The SDK is optional so the example also starts without a Collector: the
	// service then logs to stdout only.
	var (
		client   *golog.Client
		handlers []slog.Handler
	)
	handlers = append(handlers, slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	endpoint := os.Getenv("GOLOG_ENDPOINT")
	apiKey := os.Getenv("GOLOG_API_KEY")
	if endpoint != "" && apiKey != "" {
		var err error
		client, err = golog.New(golog.Config{
			Endpoint: endpoint,
			APIKey:   apiKey,
			Service:  service,
			Env:      envOr("GOLOG_ENV", "dev"),
			Version:  "1.0.0",
			// INFO records carry the caller too, which makes the example's
			// file:line visible in the UI for every level.
			CaptureCaller: golog.CallerAlways,
			// A short flush interval keeps the example responsive when a human
			// pokes at it by hand.
			FlushInterval: 500 * time.Millisecond,
		})
		if err != nil {
			return fmt.Errorf("configure goLogs SDK: %w", err)
		}
		defer func() {
			if err := client.Close(5 * time.Second); err != nil {
				fmt.Fprintf(os.Stderr, "go-inventory: closing goLogs client: %v\n", err)
			}
		}()
		handlers = append(handlers, client.Handler())
		golog.SetDefault(client)
	} else {
		fmt.Fprintln(os.Stderr, "go-inventory: GOLOG_ENDPOINT/GOLOG_API_KEY not set; logs go to stdout only")
	}
	log := slog.New(teeHandler(handlers...))
	slog.SetDefault(log)

	a := &app{
		log:        log,
		pricingURL: pricingURL,
		// The wrapped transport turns every outbound call into a CLIENT span and
		// propagates the W3C traceparent header.
		http: &http.Client{
			Timeout:   outboundTimeout,
			Transport: golog.WrapTransport(client, nil),
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("GET /inventory/{id}", a.handleInventory)
	mux.HandleFunc("GET /inventory/boom", a.handleBoom)

	srv := &http.Server{
		Addr: addr,
		// The middleware wraps the mux and adopts the matched ServeMux pattern
		// (http.Request.Pattern, Go >= 1.23) once the handler ran, so the SERVER
		// span is named "GET /inventory/{id}": a low-cardinality template, no
		// route mapping needed here.
		Handler:           gologmw.Middleware(client)(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Info("go-inventory listening", "addr", addr, "pricing_url", pricingURL, "service", service)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	log.Info("go-inventory shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if client != nil {
		if err := client.Flush(shutdownCtx); err != nil {
			log.Warn("go-inventory: flushing goLogs client", "err", err)
		}
	}
	return nil
}

// app holds the dependencies of the HTTP handlers.
type app struct {
	log        *slog.Logger
	pricingURL string
	http       *http.Client
}

// priceResponse is the body of GET /price/{id} of the Python service.
type priceResponse struct {
	ID       string  `json:"id"`
	Price    float64 `json:"price"`
	Currency string  `json:"currency"`
	Slow     bool    `json:"slow"`
}

// handleInventory serves GET /inventory/{id}: it logs, calls the Python pricing
// service and answers with the inventory reservation.
func (a *app) handleInventory(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	a.log.InfoContext(ctx, "inventory lookup started", "item_id", id, "warehouse", warehouse)

	price, err := a.fetchPrice(ctx, id)
	if err != nil {
		a.log.ErrorContext(ctx, "inventory lookup failed", "err", err, "item_id", id)
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":    err.Error(),
			"trace_id": traceID(ctx),
		})
		return
	}

	stock := stockFor(id)
	if stock < lowStockThreshold {
		a.log.WarnContext(ctx, "inventory is running low",
			"item_id", id, "stock", stock, "warehouse", warehouse)
	}
	a.log.InfoContext(ctx, "inventory reserved",
		"item_id", id, "stock", stock, "price", price.Price, "currency", price.Currency)

	writeJSON(w, http.StatusOK, map[string]any{
		"id":        id,
		"stock":     stock,
		"warehouse": warehouse,
		"price":     price.Price,
		"currency":  price.Currency,
	})
}

// handleBoom serves GET /inventory/boom. It deliberately fails: the Python
// service raises on /price/boom and this handler reports the downstream error
// as an ERROR record, which the SDK enriches with type/message/stack.
func (a *app) handleBoom(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	a.log.WarnContext(ctx, "starting the deliberate error path", "item_id", "boom")

	err := a.fetchBoom(ctx)
	a.log.ErrorContext(ctx, "inventory reservation exploded", "err", err, "item_id", "boom")

	writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
}

// fetchPrice asks the Python pricing service for the price of id.
func (a *app) fetchPrice(ctx context.Context, id string) (priceResponse, error) {
	body, err := a.get(ctx, "/price/"+url.PathEscape(id))
	if err != nil {
		return priceResponse{}, fmt.Errorf("pricing service: %w", err)
	}
	var price priceResponse
	if err := json.Unmarshal(body, &price); err != nil {
		return priceResponse{}, fmt.Errorf("pricing service: decode response: %w", err)
	}
	if price.ID == "" {
		price.ID = id
	}
	return price, nil
}

// fetchBoom calls the failing path of the Python pricing service.
func (a *app) fetchBoom(ctx context.Context) error {
	_, err := a.get(ctx, "/price/boom")
	if err != nil {
		return fmt.Errorf("pricing service exploded: %w", err)
	}
	return errors.New("pricing service unexpectedly succeeded on /price/boom")
}

// get performs one GET against the pricing service and returns a non-2xx status
// as an error (with a truncated body for the log record).
func (a *app) get(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.pricingURL+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg := string(body)
		if len(msg) > 200 {
			msg = msg[:200]
		}
		return nil, fmt.Errorf("unexpected status %d: %s", resp.StatusCode, msg)
	}
	return body, nil
}

// traceID returns the trace id of the current context (empty when untraced).
func traceID(ctx context.Context) string {
	if tc, ok := golog.TraceContextFromContext(ctx); ok {
		return tc.TraceID
	}
	return ""
}

// stockFor derives a deterministic stock level from the item id, so the example
// is reproducible: even ids are low (WARN path), odd ids are plentiful.
func stockFor(id string) int {
	n, err := strconv.Atoi(id)
	if err != nil {
		return lowStockThreshold * 2
	}
	if n%2 == 0 {
		return 3
	}
	return 120
}

// writeJSON writes v as a JSON response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// envOr returns the environment variable name or def when it is empty.
func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// teeHandler fans a record out to several handlers; it reports Enabled when at
// least one child accepts the level, so slog does not skip the record.
func teeHandler(handlers ...slog.Handler) slog.Handler {
	return &tee{handlers: handlers}
}

type tee struct{ handlers []slog.Handler }

func (t *tee) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range t.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (t *tee) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range t.handlers {
		if h.Enabled(ctx, r.Level) {
			if err := h.Handle(ctx, r.Clone()); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (t *tee) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return &tee{handlers: next}
}

func (t *tee) WithGroup(name string) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithGroup(name)
	}
	return &tee{handlers: next}
}
