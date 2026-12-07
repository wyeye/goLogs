package golog

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// failingRoundTripper returns the configured error without doing any I/O.
type failingRoundTripper struct{ err error }

func (rt failingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, rt.err
}

// TestWrapTransportSanitizesURLInRecordedError is a regression test for query
// string leakage through the stdlib transport error: *url.Error.Error() embeds
// the full URL, so recording it verbatim persisted ?token=... in error.message.
func TestWrapTransportSanitizesURLInRecordedError(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	cause := errors.New("dial tcp 10.0.0.1:443: connect: connection refused")
	base := failingRoundTripper{err: &url.Error{
		Op:  "Get",
		URL: "http://user:password@downstream.test/orders/42?access_token=SECRET&x=1#frag",
		Err: cause,
	}}

	req, err := http.NewRequest(http.MethodGet, "http://downstream.test/orders/42?access_token=SECRET&x=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WrapTransport(c, base).RoundTrip(req); err == nil {
		t.Fatal("expected the transport error to be returned unchanged")
	}

	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	attrs, _ := spans[0]["attrs"].(map[string]any)
	msg, _ := attrs["error.message"].(string)
	if strings.Contains(msg, "SECRET") || strings.Contains(msg, "password") || strings.Contains(msg, "frag") {
		t.Fatalf("error.message leaked the URL secret: %q", msg)
	}
	if !strings.Contains(msg, "http://user@downstream.test/orders/42") {
		t.Errorf("error.message lost the useful URL parts: %q", msg)
	}
	if !strings.Contains(msg, cause.Error()) {
		t.Errorf("error.message lost the wrapped cause: %q", msg)
	}
	if got, _ := attrs["error.type"].(string); got != "*url.Error" {
		t.Errorf("error.type = %q, want *url.Error", got)
	}
}

func TestSanitizeURL(t *testing.T) {
	cases := map[string]string{
		"http://h/p?token=SECRET#f":            "http://h/p",
		"http://user:pw@h:8443/p?token=SECRET": "http://user@h:8443/p",
		"/p?token=SECRET":                      "/p",
		"/p#fragment":                          "/p",
		"relative/path?token=SECRET":           "relative/path",
		"http://h/p":                           "http://h/p",
	}
	for in, want := range cases {
		if got := sanitizeURL(in); got != want {
			t.Errorf("sanitizeURL(%q) = %q, want %q", in, got, want)
		}
	}
	// A malformed URL is cut at the query delimiter instead of being dropped.
	if got := sanitizeURL("http://[::1/p?token=SECRET"); got != "http://[::1/p" {
		t.Errorf("sanitizeURL on a malformed URL = %q", got)
	}
}

// TestSanitizeURLErrorKeepsWrappedChain covers errors that wrap the *url.Error
// (fmt.Errorf("...: %w") and errors.Join): the message must not leak the query
// secret, errors.As must still reach a *url.Error whose URL is sanitized, and
// errors.Is must still find the transport cause.
func TestSanitizeURLErrorKeepsWrappedChain(t *testing.T) {
	cause := errors.New("dial tcp 10.0.0.1:443: connect: connection refused")
	const rawURL = "http://user:password@downstream.test/orders/42?access_token=SECRET&x=1#frag"
	const cleanURL = "http://user@downstream.test/orders/42"

	newURL := func() *url.Error {
		return &url.Error{
			Op:  "Get",
			URL: rawURL,
			Err: cause,
		}
	}

	cases := map[string]error{
		"wrapped": fmt.Errorf("request failed: %w", newURL()),
		"joined":  errors.Join(errors.New("batch failed"), newURL()),
	}
	for name, original := range cases {
		t.Run(name, func(t *testing.T) {
			sanitized := sanitizeURLError(original)
			msg := sanitized.Error()
			for _, secret := range []string{"SECRET", "password", "frag", "x=1"} {
				if strings.Contains(msg, secret) {
					t.Errorf("sanitized message leaked %q: %q", secret, msg)
				}
			}
			if !strings.Contains(msg, cleanURL) {
				t.Errorf("sanitized message lost the useful URL: %q", msg)
			}
			if !strings.Contains(msg, cause.Error()) {
				t.Errorf("sanitized message lost the wrapped cause: %q", msg)
			}

			var ue *url.Error
			if !errors.As(sanitized, &ue) {
				t.Fatalf("errors.As(*url.Error) failed for %q", msg)
			}
			if ue.URL != cleanURL {
				t.Errorf("errors.As URL = %q, want %q", ue.URL, cleanURL)
			}
			if !errors.Is(sanitized, cause) {
				t.Errorf("errors.Is(cause) failed for %q", msg)
			}
		})
	}
}

// TestSanitizeURLErrorLeavesUnrelatedErrorsAlone pins the identity of the
// returned error when no *url.Error is involved.
func TestSanitizeURLErrorLeavesUnrelatedErrorsAlone(t *testing.T) {
	plain := errors.New("boom")
	if got := sanitizeURLError(plain); got != plain {
		t.Errorf("sanitizeURLError changed an unrelated error: %v", got)
	}
	if got := sanitizeURLError(nil); got != nil {
		t.Errorf("sanitizeURLError(nil) = %v, want nil", got)
	}
}

// peerSpan flushes the client and returns the attributes of its single span.
func peerSpan(t *testing.T, c *Client, fc *fakeCollector) map[string]any {
	t.Helper()
	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1: %v", len(spans), spans)
	}
	attrs, _ := spans[0]["attrs"].(map[string]any)
	if attrs == nil {
		attrs = map[string]any{}
	}
	return attrs
}

// TestWrapTransportRecordsPeerHostAndPort pins the downstream peer convention:
// net.peer.name is host-only (lowercase, no userinfo/port/path/query, IPv6
// without brackets) and net.peer.port is present only when the URL names it.
func TestWrapTransportRecordsPeerHostAndPort(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	rt := &recordingRoundTripper{}
	req, err := http.NewRequest(http.MethodGet,
		"http://user:password@Downstream.TEST:8443/orders/42?access_token=SECRET", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := WrapTransport(c, rt).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()

	attrs := peerSpan(t, c, fc)
	if got := attrs["net.peer.name"]; got != "downstream.test" {
		t.Errorf("net.peer.name = %v, want host-only lowercase name", got)
	}
	if got := attrs["net.peer.port"]; got != float64(8443) {
		t.Errorf("net.peer.port = %v, want 8443 (int)", got)
	}
	for _, attr := range []string{"net.peer.name", "net.peer.port"} {
		value := fmt.Sprint(attrs[attr])
		for _, leak := range []string{"user", "password", "SECRET", "/orders", "?"} {
			if strings.Contains(value, leak) {
				t.Errorf("%s leaked %q: %q", attr, leak, value)
			}
		}
	}
	if _, has := attrs["peer.service"]; has {
		t.Errorf("peer.service must not be set without an explicit override: %v", attrs)
	}
}

func TestWrapTransportPeerPortOmittedWhenAbsent(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	req, err := http.NewRequest(http.MethodGet, "http://downstream.test/p", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := WrapTransport(c, &recordingRoundTripper{}).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()

	attrs := peerSpan(t, c, fc)
	if got := attrs["net.peer.name"]; got != "downstream.test" {
		t.Errorf("net.peer.name = %v", got)
	}
	if _, has := attrs["net.peer.port"]; has {
		t.Errorf("net.peer.port must be omitted without an explicit port: %v", attrs)
	}
}

func TestWrapTransportPeerIPv6LiteralHasNoBrackets(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	req, err := http.NewRequest(http.MethodGet, "http://[2001:DB8::1]:8080/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := WrapTransport(c, &recordingRoundTripper{}).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()

	attrs := peerSpan(t, c, fc)
	if got := attrs["net.peer.name"]; got != "2001:db8::1" {
		t.Errorf("net.peer.name = %v, want the IPv6 literal without brackets", got)
	}
	if got := attrs["net.peer.port"]; got != float64(8080) {
		t.Errorf("net.peer.port = %v", got)
	}
}

func TestWrapTransportPeerServiceOverride(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	req, err := http.NewRequest(http.MethodGet, "http://downstream.test:8080/p", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := WrapTransport(c, &recordingRoundTripper{}, WithPeerService("orders-api")).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()

	attrs := peerSpan(t, c, fc)
	if got := attrs["peer.service"]; got != "orders-api" {
		t.Errorf("peer.service = %v, want the explicit override", got)
	}
	// The host/port attributes stay available for the console fallback.
	if got := attrs["net.peer.name"]; got != "downstream.test" {
		t.Errorf("net.peer.name = %v", got)
	}
}

func TestWrapTransportReplacesExistingTraceparent(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	rt := &recordingRoundTripper{}
	req, err := http.NewRequest(http.MethodGet, "http://downstream.test/p", nil)
	if err != nil {
		t.Fatal(err)
	}
	const stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
	req.Header.Set(TraceparentHeader, stale)
	req.Header.Set(TracestateHeader, "congo=stale")
	resp, err := WrapTransport(c, rt).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()

	values := rt.lastHeader.Values(TraceparentHeader)
	if len(values) != 1 {
		t.Fatalf("traceparent values = %v, want exactly one", values)
	}
	if values[0] == stale {
		t.Errorf("traceparent was not replaced: %q", values[0])
	}
	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	if !strings.Contains(values[0], spans[0]["span_id"].(string)) {
		t.Errorf("traceparent %q does not carry the CLIENT span id %v", values[0], spans[0]["span_id"])
	}
	if got := rt.lastHeader.Get(TracestateHeader); got != "" {
		t.Errorf("a stale tracestate must be dropped for a trace without state: %q", got)
	}
}
