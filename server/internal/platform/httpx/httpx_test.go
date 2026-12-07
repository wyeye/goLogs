package httpx_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
)

// okHandler answers 200 with a tiny JSON body.
func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

// decodeError decodes the docs/api.md §1.1 error envelope.
func decodeError(t *testing.T, rec *httptest.ResponseRecorder) httpx.ErrorEnvelope {
	t.Helper()
	require.Equal(t, httpx.ContentTypeJSON, rec.Header().Get("Content-Type"))
	var env httpx.ErrorEnvelope
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	return env
}

func TestConsoleAuth(t *testing.T) {
	tests := []struct {
		name       string
		tokens     []string
		opts       []httpx.AuthOption
		method     string
		path       string
		header     string
		query      string
		wantStatus int
		wantCode   string
	}{
		{
			name:       "valid bearer token",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs",
			header:     "Bearer console-token",
			wantStatus: http.StatusOK,
		},
		{
			name:       "scheme is case insensitive and spaces are trimmed",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs",
			header:     "  bearer   console-token  ",
			wantStatus: http.StatusOK,
		},
		{
			name:       "second configured token is accepted (constant-time loop)",
			tokens:     []string{"first-token", "second-token", "third-token"},
			path:       "/api/v1/logs",
			header:     "Bearer third-token",
			wantStatus: http.StatusOK,
		},
		{
			name:       "missing token",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "invalid token",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs",
			header:     "Bearer nope",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "non bearer scheme is rejected",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs",
			header:     "Basic console-token",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "empty token list rejects everything",
			tokens:     nil,
			path:       "/api/v1/logs",
			header:     "Bearer anything",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "auth disabled for dev",
			tokens:     nil,
			opts:       []httpx.AuthOption{httpx.AuthDisabled()},
			path:       "/api/v1/logs",
			wantStatus: http.StatusOK,
		},
		{
			name:       "query token allowed on the configured prefix",
			tokens:     []string{"console-token"},
			opts:       []httpx.AuthOption{httpx.AllowQueryToken("/api/v1/logs/stream")},
			path:       "/api/v1/logs/stream",
			query:      "?service=a&token=console-token",
			wantStatus: http.StatusOK,
		},
		{
			name:       "query token rejected outside the allowed prefix",
			tokens:     []string{"console-token"},
			opts:       []httpx.AuthOption{httpx.AllowQueryToken("/api/v1/logs/stream")},
			path:       "/api/v1/logs",
			query:      "?token=console-token",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "query token without the option is rejected",
			tokens:     []string{"console-token"},
			path:       "/api/v1/logs/stream",
			query:      "?token=console-token",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "query token is only accepted for GET",
			tokens:     []string{"console-token"},
			opts:       []httpx.AuthOption{httpx.AllowQueryToken("/api/v1/logs/stream")},
			method:     http.MethodPost,
			path:       "/api/v1/logs/stream",
			query:      "?token=console-token",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
		{
			name:       "invalid query token",
			tokens:     []string{"console-token"},
			opts:       []httpx.AuthOption{httpx.AllowQueryToken("/api/v1/logs/stream")},
			path:       "/api/v1/logs/stream",
			query:      "?token=wrong",
			wantStatus: http.StatusUnauthorized,
			wantCode:   httpx.CodeUnauthorized,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			method := tc.method
			if method == "" {
				method = http.MethodGet
			}
			h := httpx.Chain(okHandler(), httpx.ConsoleAuth(tc.tokens, tc.opts...))
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(method, tc.path+tc.query, nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			h.ServeHTTP(rec, req)
			require.Equal(t, tc.wantStatus, rec.Code)
			if tc.wantCode != "" {
				env := decodeError(t, rec)
				require.Equal(t, tc.wantCode, env.Error.Code)
				require.NotEmpty(t, env.Error.Message)
				require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
				require.Contains(t, rec.Header().Get("WWW-Authenticate"), "Bearer")
			}
		})
	}
}

func TestConsoleAuthTrimsConfiguredTokens(t *testing.T) {
	h := httpx.Chain(okHandler(), httpx.ConsoleAuth([]string{"  padded-token  ", ""}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
	req.Header.Set("Authorization", "Bearer padded-token")
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
}

func TestChainOrder(t *testing.T) {
	var order []string
	mw := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name+"-before")
				next.ServeHTTP(w, r)
				order = append(order, name+"-after")
			})
		}
	}
	final := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		order = append(order, "handler")
	})
	httpx.Chain(final, mw("a"), nil, mw("b")).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, []string{"a-before", "b-before", "handler", "b-after", "a-after"}, order)
}

func TestWriteJSONAndErrorEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	httpx.WriteJSON(rec, http.StatusCreated, map[string]int{"n": 1})
	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, httpx.ContentTypeJSON, rec.Header().Get("Content-Type"))
	require.JSONEq(t, `{"n":1}`, rec.Body.String())

	rec = httptest.NewRecorder()
	httpx.JSONError(rec, http.StatusBadRequest, httpx.CodeTimeRangeTooLarge, "too wide",
		map[string]any{"max_window_seconds": 86400})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	require.JSONEq(t,
		`{"error":{"code":"TIME_RANGE_TOO_LARGE","message":"too wide","details":{"max_window_seconds":86400}}}`,
		rec.Body.String())

	// details is omitted when nil.
	rec = httptest.NewRecorder()
	httpx.JSONError(rec, http.StatusNotFound, httpx.CodeNotFound, "missing", nil)
	require.JSONEq(t, `{"error":{"code":"NOT_FOUND","message":"missing"}}`, rec.Body.String())
}

// nonFlushingWriter hides every optional interface of the wrapped writer.
type nonFlushingWriter struct {
	http.ResponseWriter
}

func TestStatusRecorderPreservesFlusher(t *testing.T) {
	rr := httptest.NewRecorder()
	rec := httpx.NewStatusRecorder(rr)
	require.True(t, httpx.SupportsFlush(rec), "http.ResponseRecorder flushes")
	rec.WriteHeader(http.StatusAccepted)
	require.True(t, rec.WroteHeader())
	_, err := rec.Write([]byte("abcd"))
	require.NoError(t, err)
	rec.Flush()
	require.Equal(t, http.StatusAccepted, rec.Status())
	require.Equal(t, int64(4), rec.Bytes())
	require.True(t, rr.Flushed)
	require.Same(t, rr, rec.Unwrap())

	// A writer that does not flush is detected as such, even through the
	// recorder.
	hidden := httpx.NewStatusRecorder(nonFlushingWriter{ResponseWriter: httptest.NewRecorder()})
	require.False(t, httpx.SupportsFlush(hidden))
	hidden.Flush() // must not panic and must not claim success
	require.Equal(t, http.StatusOK, hidden.Status())
}

func TestStatusRecorderDefaultsTo200OnWrite(t *testing.T) {
	rec := httpx.NewStatusRecorder(httptest.NewRecorder())
	_, err := rec.Write([]byte("x"))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec.Status())
	require.Equal(t, http.StatusOK, httpx.StatusOf(rec))
	require.Equal(t, 0, httpx.StatusOf(httptest.NewRecorder()))
}

func TestRecover(t *testing.T) {
	t.Run("panic becomes an INTERNAL envelope", func(t *testing.T) {
		h := httpx.Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic("boom")
		}), httpx.Recover(nil))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Equal(t, http.StatusInternalServerError, rec.Code)
		env := decodeError(t, rec)
		require.Equal(t, httpx.CodeInternal, env.Error.Code)
		require.Equal(t, "internal server error", env.Error.Message)
		require.Nil(t, env.Error.Details)
	})

	t.Run("a committed response is not rewritten", func(t *testing.T) {
		h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"partial":true}`))
			panic("late boom")
		}), httpx.Recover(nil), httpx.RequestLog(nil))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.JSONEq(t, `{"partial":true}`, rec.Body.String())
	})

	t.Run("ErrAbortHandler is re-panicked", func(t *testing.T) {
		h := httpx.Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic(http.ErrAbortHandler)
		}), httpx.Recover(nil))
		require.PanicsWithValue(t, http.ErrAbortHandler, func() {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
		})
	})

	t.Run("normal requests pass through", func(t *testing.T) {
		h := httpx.Chain(okHandler(), httpx.Recover(nil))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		require.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestSecurityHeaders(t *testing.T) {
	h := httpx.Chain(okHandler(), httpx.SecurityHeaders())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
	require.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
	require.Equal(t, "DENY", rec.Header().Get("X-Frame-Options"))
	require.Equal(t, "no-referrer", rec.Header().Get("Referrer-Policy"))

	csp := rec.Header().Get("Content-Security-Policy")
	// The exact policy matters: the console stores its token in localStorage and
	// renders untrusted log content, so no directive may be dropped or widened
	// silently. The UI needs inline style attributes and the data: favicon only.
	require.Equal(t, "default-src 'self'; script-src 'self'; "+
		"style-src 'self' 'unsafe-inline'; img-src 'self' data:; "+
		"font-src 'self' data:; connect-src 'self'; object-src 'none'; "+
		"base-uri 'self'; frame-ancestors 'none'; form-action 'self'", csp)
	require.NotContains(t, csp, "unsafe-eval")
	require.NotContains(t, csp, "blob:")
	require.NotContains(t, csp, "*")
}

func TestSecurityHeadersOnEveryResponseKind(t *testing.T) {
	tests := []struct {
		name string
		h    http.Handler
	}{
		{
			name: "json error",
			h: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				httpx.JSONError(w, http.StatusUnauthorized, httpx.CodeUnauthorized, "no token", nil)
			}),
		},
		{
			name: "sse stream",
			h: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: ping\ndata: {}\n\n"))
			}),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			httpx.Chain(tc.h, httpx.SecurityHeaders()).ServeHTTP(rec,
				httptest.NewRequest(http.MethodGet, "/api/v1/logs/stream", nil))
			require.NotEmpty(t, rec.Header().Get("Content-Security-Policy"))
			require.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
		})
	}
}

func TestSecurityHeadersRespectsExistingCSP(t *testing.T) {
	t.Run("inner handler may overwrite the policy", func(t *testing.T) {
		h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Security-Policy", "default-src 'none'")
			w.WriteHeader(http.StatusNoContent)
		}), httpx.SecurityHeaders())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Equal(t, "default-src 'none'", rec.Header().Get("Content-Security-Policy"))
	})

	t.Run("a policy set outside the middleware is not replaced", func(t *testing.T) {
		outer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Security-Policy", "default-src 'self' https://logs.example.com")
			httpx.Chain(okHandler(), httpx.SecurityHeaders()).ServeHTTP(w, r)
		})
		rec := httptest.NewRecorder()
		outer.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Equal(t, "default-src 'self' https://logs.example.com",
			rec.Header().Get("Content-Security-Policy"))
		require.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestRequestID(t *testing.T) {
	var captured string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = httpx.RequestIDFrom(r.Context())
	})

	t.Run("incoming id is echoed", func(t *testing.T) {
		h := httpx.Chain(handler, httpx.RequestID())
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
		req.Header.Set(httpx.RequestIDHeader, "trace-abc_1.2")
		h.ServeHTTP(rec, req)
		require.Equal(t, "trace-abc_1.2", rec.Header().Get(httpx.RequestIDHeader))
		require.Equal(t, "trace-abc_1.2", captured)
	})

	t.Run("missing id is generated", func(t *testing.T) {
		h := httpx.Chain(handler, httpx.RequestID())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		id := rec.Header().Get(httpx.RequestIDHeader)
		require.Len(t, id, 16)
		require.Equal(t, id, captured)
	})

	t.Run("unsafe id is replaced", func(t *testing.T) {
		h := httpx.Chain(handler, httpx.RequestID())
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
		req.Header.Set(httpx.RequestIDHeader, "evil\r\nX-Injected: 1")
		h.ServeHTTP(rec, req)
		require.NotContains(t, rec.Header().Get(httpx.RequestIDHeader), "evil")
		require.Len(t, rec.Header().Get(httpx.RequestIDHeader), 16)
	})
}
