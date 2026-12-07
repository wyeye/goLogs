package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Cursor pagination (docs/api.md §3.1): the cursor is an opaque
// base64url(JSON) + "." + base64url(HMAC-SHA256) token carrying the window and
// the last row's sort key. Later pages use the window of the cursor, so it does
// not move with wall-clock time.
const (
	// CursorVersion is the only supported payload version.
	CursorVersion = 1
	// DefaultCursorTTL is how long a cursor stays valid (docs/api.md §3.1).
	DefaultCursorTTL = 15 * time.Minute
	// cursorMACLen is the length of the truncated HMAC-SHA256 tag in bytes.
	// 16 bytes (128 bit) is plenty for an opaque paging token and keeps the
	// token short.
	cursorMACLen = 16
)

// ErrInvalidCursor is returned for a malformed, tampered or expired cursor, and
// for a cursor that does not belong to the current filters. The interfaces
// layer maps it to HTTP 400 INVALID_CURSOR.
var ErrInvalidCursor = errors.New("query: invalid cursor")

// Cursor orders constants carried in the cursor payload. Log cursors use
// "desc"/"asc"; trace list cursors use "start_desc"/"duration_desc".
const (
	CursorOrderDesc         = "desc"
	CursorOrderAsc          = "asc"
	CursorOrderStartDesc    = "start_desc"
	CursorOrderDurationDesc = "duration_desc"
)

// Cursor is the payload of an opaque page cursor. LastTsUS/LastID are the sort
// key of the last row of the previous page (logs: ts_us + record id; trace
// list: start_us or duration_us + trace id).
type Cursor struct {
	// Version is CursorVersion.
	Version int `json:"v"`
	// FromUS and ToUS are the window of the first page [from, to).
	FromUS int64 `json:"from_us"`
	ToUS   int64 `json:"to_us"`
	// LastTsUS is the primary sort key of the last returned row: ts_us for
	// logs, start_us for trace lists.
	LastTsUS int64 `json:"last_ts_us"`
	// LastID is the tie-breaker of the last returned row: the decimal record
	// id for logs, the trace id for trace lists.
	LastID string `json:"last_id"`
	// LastDurationUS is the duration of the last returned row; only used by
	// duration-sorted trace lists (cursors are opaque, this is an extension of
	// the documented payload for GET /traces?sort=duration_desc).
	LastDurationUS int64 `json:"last_duration_us,omitempty"`
	// Order is the sort order the cursor was issued for.
	Order string `json:"order"`
	// FilterHash is HashLogFilter/HashTraceFilter of the request filters
	// (docs/api.md §3.1: filters that do not match the cursor are rejected).
	FilterHash string `json:"filter_hash"`
	// ExpUS is the expiry time in epoch microseconds.
	ExpUS int64 `json:"exp_us"`
}

// Encode returns the opaque token of c: base64url(JSON) + "." + base64url(tag).
// secret must be the server's cursor secret (non-empty).
func (c Cursor) Encode(secret []byte) (string, error) {
	if len(secret) == 0 {
		return "", errors.New("query: empty cursor secret")
	}
	if c.Version == 0 {
		c.Version = CursorVersion
	}
	body, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("query: encode cursor: %w", err)
	}
	enc := base64.RawURLEncoding
	tag := cursorMAC(secret, body)
	return enc.EncodeToString(body) + "." + enc.EncodeToString(tag), nil
}

// DecodeCursor verifies and decodes an opaque cursor token. It returns
// ErrInvalidCursor (wrapped with a reason) when the token is malformed, its
// signature does not match, its payload version is unsupported or it expired at
// now.
func DecodeCursor(secret []byte, token string, now time.Time) (*Cursor, error) {
	if len(secret) == 0 {
		return nil, fmt.Errorf("%w: empty cursor secret", ErrInvalidCursor)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, fmt.Errorf("%w: empty token", ErrInvalidCursor)
	}
	enc := base64.RawURLEncoding
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return nil, fmt.Errorf("%w: malformed token", ErrInvalidCursor)
	}
	body, err := enc.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("%w: payload is not base64url", ErrInvalidCursor)
	}
	tag, err := enc.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("%w: signature is not base64url", ErrInvalidCursor)
	}
	if !hmac.Equal(tag, cursorMAC(secret, body)) {
		return nil, fmt.Errorf("%w: signature mismatch", ErrInvalidCursor)
	}
	var c Cursor
	if err := json.Unmarshal(body, &c); err != nil {
		return nil, fmt.Errorf("%w: payload is not valid JSON", ErrInvalidCursor)
	}
	if c.Version != CursorVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidCursor, c.Version)
	}
	if c.ExpUS <= 0 || now.UnixMicro() > c.ExpUS {
		return nil, fmt.Errorf("%w: expired", ErrInvalidCursor)
	}
	if c.FromUS >= c.ToUS || c.FromUS < 0 {
		return nil, fmt.Errorf("%w: invalid window", ErrInvalidCursor)
	}
	if c.LastTsUS < 0 || c.LastID == "" {
		return nil, fmt.Errorf("%w: missing position", ErrInvalidCursor)
	}
	switch c.Order {
	case CursorOrderDesc, CursorOrderAsc, CursorOrderStartDesc, CursorOrderDurationDesc:
	default:
		return nil, fmt.Errorf("%w: invalid order %q", ErrInvalidCursor, c.Order)
	}
	if c.FilterHash == "" {
		return nil, fmt.Errorf("%w: missing filter hash", ErrInvalidCursor)
	}
	return &c, nil
}

// cursorMAC returns the truncated HMAC-SHA256 tag of body.
func cursorMAC(secret, body []byte) []byte {
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return m.Sum(nil)[:cursorMACLen]
}

// LogFilter is the filter set fingerprinted into a log cursor
// (docs/api.md §3.1: "过滤条件与游标不符返回 INVALID_CURSOR"). The window and
// the cursor itself are deliberately excluded.
type LogFilter struct {
	// Services is hashed sorted (order does not change the result set).
	Services []string
	// Instance is the exact instance filter.
	Instance string
	// LevelMin is the minimum level.
	LevelMin kernel.Level
	// TraceID and SpanID are the optional id filters.
	TraceID string
	SpanID  string
	// Keywords is the canonical form of the parsed q (empty means none).
	Keywords string
	// Order is "desc" or "asc".
	Order string
	// Route is the data path the cursor was issued for; it is part of the
	// fingerprint because the same filters on another route are another query.
	Route Route
}

// TraceFilter is the filter set fingerprinted into a trace-list cursor.
type TraceFilter struct {
	// Services is hashed sorted.
	Services []string
	// InvolvedServices is hashed sorted (involved_service, OR semantics;
	// ANDed with Services).
	InvolvedServices []string
	// NamePrefix is the root span name prefix.
	NamePrefix string
	// Status is the root status name ("" means any).
	Status string
	// MinDurationUS filters roots by duration.
	MinDurationUS int64
	// Sort is "start_desc" or "duration_desc".
	Sort string
	// Route is the data path (always hot today).
	Route Route
}

// HashLogFilter returns a stable fingerprint (hex sha256, 32 chars) of f.
// Services are sorted first so the order of `service=` parameters does not
// matter.
func HashLogFilter(f LogFilter) string {
	f.Services = sortedCopy(f.Services)
	return hashFilter(f)
}

// HashTraceFilter returns a stable fingerprint (hex sha256, 32 chars) of f.
func HashTraceFilter(f TraceFilter) string {
	f.Services = sortedCopy(f.Services)
	f.InvolvedServices = sortedCopy(f.InvolvedServices)
	return hashFilter(f)
}

// sortedCopy returns a sorted copy of ss (nil stays nil).
func sortedCopy(ss []string) []string {
	if len(ss) == 0 {
		return nil
	}
	out := make([]string, len(ss))
	copy(out, ss)
	sort.Strings(out)
	return out
}

// hashFilter hashes the canonical JSON form of v. The filter structs contain
// only plain values, so JSON marshaling cannot fail; the error fallback keeps the
// function total instead of panicking.
func hashFilter(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		b = []byte("error:" + err.Error())
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
