package golog

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// TransportOption configures the CLIENT instrumentation of WrapTransport.
type TransportOption func(*transportConfig)

type transportConfig struct {
	peerService string
}

// WithPeerService records peer.service on every CLIENT span created by
// WrapTransport (the logical name of the downstream service). It never
// overwrites a peer.service an application set on a span itself. Without the
// option the instrumentation only records net.peer.name/net.peer.port; users
// that create spans manually can set peer.service as an ordinary attribute.
func WithPeerService(name string) TransportOption {
	return func(c *transportConfig) { c.peerService = name }
}

// WrapTransport returns an http.RoundTripper that creates a CLIENT span per
// request and injects the W3C traceparent header, so downstream services join
// the same trace. A nil base uses http.DefaultTransport.
//
// The CLIENT span records which remote host was called as net.peer.name (host
// only: no userinfo, port, path or query; lowercase; an IPv6 literal without
// brackets) and, when the URL carries an explicit port, net.peer.port.
func WrapTransport(c *Client, base http.RoundTripper, opts ...TransportOption) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	cfg := transportConfig{}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return &tracedTransport{c: c, base: base, peerService: cfg.peerService}
}

type tracedTransport struct {
	c           *Client
	base        http.RoundTripper
	peerService string
}

func (t *tracedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.c == nil {
		return t.base.RoundTrip(req)
	}
	ctx, span := t.c.StartSpan(req.Context(), req.Method+" "+req.URL.Host, WithKind(KindClient))
	defer span.End()
	span.SetAttr("http.method", req.Method)
	span.SetAttr("http.target", req.URL.Path)
	if host, port, ok := peerAddress(req.URL); ok {
		span.SetAttr("net.peer.name", host)
		if port > 0 {
			span.SetAttr("net.peer.port", port)
		}
	}
	if t.peerService != "" {
		span.SetAttr("peer.service", t.peerService)
	}

	out := req.Clone(ctx)
	if out.Header == nil {
		out.Header = make(http.Header, 2)
	}
	Inject(ctx, out.Header)

	resp, err := t.base.RoundTrip(out)
	if err != nil {
		// The stdlib wraps transport failures in *url.Error, whose message
		// contains the full URL (including ?token=...). Persisting that message
		// would leak the query string into the span even though http.target is
		// the path only.
		span.RecordError(sanitizeURLError(err))
		return nil, err
	}
	span.SetAttr("http.status_code", resp.StatusCode)
	if resp.StatusCode >= 500 {
		span.SetStatus(StatusError, resp.Status)
	}
	return resp, nil
}

// peerAddress returns the host-only peer name (lowercase, no userinfo, port,
// path or query; IPv6 literals without brackets) and the explicit port of u.
func peerAddress(u *url.URL) (host string, port int, ok bool) {
	if u == nil {
		return "", 0, false
	}
	// URL.Hostname strips the port, userinfo and the brackets of an IPv6
	// literal, so "[2001:DB8::1]:8080" becomes "2001:DB8::1".
	host = strings.ToLower(u.Hostname())
	if host == "" {
		return "", 0, false
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err == nil && n > 0 && n <= 65535 {
			port = n
		}
	}
	return host, port, true
}

// sanitizeURLError returns err unchanged unless it wraps a *url.Error (directly
// or through fmt.Errorf("...: %w", ue) / errors.Join), in which case it returns
// an error whose message has the URL's query, fragment and userinfo password
// removed. The cause chain stays reachable: errors.As finds a sanitized copy of
// the *url.Error and errors.Is finds the wrapped cause.
func sanitizeURLError(err error) error {
	if err == nil {
		return nil
	}
	var ue *url.Error
	if !errors.As(err, &ue) {
		return err
	}
	clean := *ue
	clean.URL = sanitizeURL(ue.URL)
	if err == error(ue) {
		return &clean
	}
	// err wraps the *url.Error: keep the wrapper's message (which may repeat the
	// URL) but with the URL replaced, and expose the sanitized copy as the cause
	// so errors.As/errors.Is consumers never see the unsanitized URL.
	return &sanitizedError{
		msg:   strings.Replace(err.Error(), ue.URL, clean.URL, -1),
		cause: &clean,
	}
}

// sanitizedError is the wrapper returned for an error that wraps a *url.Error.
// Error is the sanitized rendering; Unwrap exposes the sanitized *url.Error so
// the original cause chain (Op/URL/Err) remains inspectable.
type sanitizedError struct {
	msg   string
	cause error
}

func (e *sanitizedError) Error() string { return e.msg }

func (e *sanitizedError) Unwrap() error { return e.cause }

// sanitizeURL strips everything that can carry credentials from a URL string.
// It accepts absolute URLs (scheme://host/path?query#fragment) as well as the
// path-only form returned by some transports (/path?query); parsing failures
// fall back to cutting at the query delimiter.
func sanitizeURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		if i := strings.IndexByte(raw, '?'); i >= 0 {
			raw = raw[:i]
		}
		if i := strings.IndexByte(raw, '#'); i >= 0 {
			raw = raw[:i]
		}
		return raw
	}
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	return u.String()
}
