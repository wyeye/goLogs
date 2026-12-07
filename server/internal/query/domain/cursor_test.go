package domain_test

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var cursorSecret = []byte("test-cursor-secret")

func sampleCursor(now time.Time) querydomain.Cursor {
	return querydomain.Cursor{
		Version:    querydomain.CursorVersion,
		FromUS:     1_700_000_000_000_000,
		ToUS:       1_700_000_360_000_000,
		LastTsUS:   1_700_000_120_000_000,
		LastID:     "7280000000000001",
		Order:      querydomain.CursorOrderDesc,
		FilterHash: "0123456789abcdef0123456789abcdef",
		ExpUS:      now.Add(querydomain.DefaultCursorTTL).UnixMicro(),
	}
}

func TestCursorRoundTrip(t *testing.T) {
	now := testNow
	c := sampleCursor(now)
	token, err := c.Encode(cursorSecret)
	require.NoError(t, err)
	require.NotContains(t, token, "=")

	got, err := querydomain.DecodeCursor(cursorSecret, token, now)
	require.NoError(t, err)
	require.Equal(t, c, *got)

	// Decoding at exactly the expiry instant still works (the token expires
	// one microsecond later).
	_, err = querydomain.DecodeCursor(cursorSecret, token, time.UnixMicro(c.ExpUS))
	require.NoError(t, err)
	_, err = querydomain.DecodeCursor(cursorSecret, token, time.UnixMicro(c.ExpUS+1))
	require.ErrorIs(t, err, querydomain.ErrInvalidCursor)
}

func TestCursorTampering(t *testing.T) {
	now := testNow
	c := sampleCursor(now)
	token, err := c.Encode(cursorSecret)
	require.NoError(t, err)
	parts := strings.Split(token, ".")

	// Rewrite the payload (e.g. extend the window) but keep the old signature.
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	require.NoError(t, err)
	var raw map[string]any
	require.NoError(t, json.Unmarshal(payload, &raw))
	raw["to_us"] = raw["to_us"].(float64) + 1
	changed, err := json.Marshal(raw)
	require.NoError(t, err)
	forged := base64.RawURLEncoding.EncodeToString(changed) + "." + parts[1]

	_, err = querydomain.DecodeCursor(cursorSecret, forged, now)
	require.ErrorIs(t, err, querydomain.ErrInvalidCursor)

	// Another secret must not verify the token.
	_, err = querydomain.DecodeCursor([]byte("another-secret"), token, now)
	require.ErrorIs(t, err, querydomain.ErrInvalidCursor)

	// Truncated / mangled tokens.
	for _, bad := range []string{
		"",
		"   ",
		"nodot",
		"a.b.c",
		"." + parts[1],
		parts[0] + ".",
		parts[0] + ".!!!",
		"!!!." + parts[1],
	} {
		_, err := querydomain.DecodeCursor(cursorSecret, bad, now)
		require.ErrorIs(t, err, querydomain.ErrInvalidCursor, "token %q", bad)
	}

	// Empty secret is a programming error, reported as an invalid cursor.
	_, err = querydomain.DecodeCursor(nil, token, now)
	require.ErrorIs(t, err, querydomain.ErrInvalidCursor)
	_, err = c.Encode(nil)
	require.Error(t, err)
}

func TestCursorExpiry(t *testing.T) {
	now := testNow
	c := sampleCursor(now)
	c.ExpUS = now.UnixMicro() - 1
	token, err := c.Encode(cursorSecret)
	require.NoError(t, err)
	_, err = querydomain.DecodeCursor(cursorSecret, token, now)
	require.ErrorIs(t, err, querydomain.ErrInvalidCursor)
	require.Contains(t, err.Error(), "expired")
}

func TestCursorPayloadValidation(t *testing.T) {
	now := testNow
	tests := []struct {
		name string
		mod  func(*querydomain.Cursor)
	}{
		{name: "unsupported version", mod: func(c *querydomain.Cursor) { c.Version = 2 }},
		{name: "invalid window", mod: func(c *querydomain.Cursor) { c.ToUS = c.FromUS }},
		{name: "negative from", mod: func(c *querydomain.Cursor) { c.FromUS = -1 }},
		{name: "missing id", mod: func(c *querydomain.Cursor) { c.LastID = "" }},
		{name: "negative last ts", mod: func(c *querydomain.Cursor) { c.LastTsUS = -1 }},
		{name: "bad order", mod: func(c *querydomain.Cursor) { c.Order = "sideways" }},
		{name: "missing filter hash", mod: func(c *querydomain.Cursor) { c.FilterHash = "" }},
		{name: "missing expiry", mod: func(c *querydomain.Cursor) { c.ExpUS = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := sampleCursor(now)
			tc.mod(&c)
			token, err := c.Encode(cursorSecret)
			require.NoError(t, err)
			_, err = querydomain.DecodeCursor(cursorSecret, token, now)
			require.ErrorIs(t, err, querydomain.ErrInvalidCursor)
		})
	}
}

func TestQueryFilterHashStability(t *testing.T) {
	a := querydomain.LogFilter{
		Services: []string{"order-svc", "gateway"},
		Instance: "pod-1",
		LevelMin: kernel.LevelWarn,
		TraceID:  "",
		Keywords: "timeout",
		Order:    "desc",
		Route:    querydomain.RouteHot,
	}
	b := a
	b.Services = []string{"gateway", "order-svc"}
	require.Equal(t, querydomain.HashLogFilter(a), querydomain.HashLogFilter(b), "service order must not matter")
	require.Len(t, querydomain.HashLogFilter(a), 32)

	// Any relevant change must change the fingerprint.
	mods := []func(*querydomain.LogFilter){
		func(f *querydomain.LogFilter) { f.Services = []string{"gateway"} },
		func(f *querydomain.LogFilter) { f.Instance = "pod-2" },
		func(f *querydomain.LogFilter) { f.LevelMin = kernel.LevelError },
		func(f *querydomain.LogFilter) { f.TraceID = "4bf92f3577b34da6a3ce929d0e0e4736" },
		func(f *querydomain.LogFilter) { f.SpanID = "00f067aa0ba902b7" },
		func(f *querydomain.LogFilter) { f.Keywords = "latency" },
		func(f *querydomain.LogFilter) { f.Order = "asc" },
		func(f *querydomain.LogFilter) { f.Route = querydomain.RouteCold },
	}
	base := querydomain.HashLogFilter(a)
	for i, mod := range mods {
		f := a
		f.Services = append([]string(nil), a.Services...)
		mod(&f)
		require.NotEqual(t, base, querydomain.HashLogFilter(f), "modification %d must change the hash", i)
	}

	ta := querydomain.TraceFilter{Services: []string{"a", "b"}, NamePrefix: "POST", Status: "ERROR", MinDurationUS: 1000, Sort: "start_desc", Route: querydomain.RouteHot}
	tb := ta
	tb.Services = []string{"b", "a"}
	require.Equal(t, querydomain.HashTraceFilter(ta), querydomain.HashTraceFilter(tb))
	ta.Status = "OK"
	require.NotEqual(t, querydomain.HashTraceFilter(ta), querydomain.HashTraceFilter(tb))
}
