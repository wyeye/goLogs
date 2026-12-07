package kernel

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// TraceID is a 32-char lower-case hex string, never all zero. The empty
// string means "no trace".
type TraceID string

// SpanID is a 16-char lower-case hex string, never all zero. The empty
// string means "no span".
type SpanID string

var (
	ErrInvalidTraceID = errors.New("kernel: invalid trace_id (want 32 lower-case hex chars, non-zero)")
	ErrInvalidSpanID  = errors.New("kernel: invalid span_id (want 16 lower-case hex chars, non-zero)")
	ErrInvalidRecord  = errors.New("kernel: invalid record id")
)

func validHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	nonZero := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			if c != '0' {
				nonZero = true
			}
		case c >= 'a' && c <= 'f':
			nonZero = true
		default:
			return false
		}
	}
	return nonZero
}

// ParseTraceID validates s. An empty string yields ("", nil).
func ParseTraceID(s string) (TraceID, error) {
	if s == "" {
		return "", nil
	}
	if !validHex(s, 32) {
		return "", ErrInvalidTraceID
	}
	return TraceID(s), nil
}

// ParseSpanID validates s. An empty string yields ("", nil).
func ParseSpanID(s string) (SpanID, error) {
	if s == "" {
		return "", nil
	}
	if !validHex(s, 16) {
		return "", ErrInvalidSpanID
	}
	return SpanID(s), nil
}

// Valid reports whether t is a well-formed non-empty trace id.
func (t TraceID) Valid() bool { return validHex(string(t), 32) }

// Valid reports whether s is a well-formed non-empty span id.
func (s SpanID) Valid() bool { return validHex(string(s), 16) }

// IsZero reports whether the id is empty (absent).
func (t TraceID) IsZero() bool { return t == "" }

// IsZero reports whether the id is empty (absent).
func (s SpanID) IsZero() bool { return s == "" }

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	for {
		if _, err := rand.Read(b); err != nil {
			panic(fmt.Errorf("kernel: crypto/rand failed: %w", err))
		}
		s := hex.EncodeToString(b)
		if validHex(s, nBytes*2) {
			return s
		}
	}
}

// NewTraceID returns a random valid trace id.
func NewTraceID() TraceID { return TraceID(randHex(16)) }

// NewSpanID returns a random valid span id.
func NewSpanID() SpanID { return SpanID(randHex(8)) }

// NewSegmentID returns a random 32-char lower-case hex id (UUIDv4 without dashes).
func NewSegmentID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Errorf("kernel: crypto/rand failed: %w", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b)
}

// SnowflakeEpochMS is 2025-01-01T00:00:00Z in Unix milliseconds. Record IDs
// embed (receive time - epoch) in milliseconds.
const SnowflakeEpochMS int64 = 1735689600000

// RecordID is a 63-bit snowflake id: 41 bits ms since SnowflakeEpochMS,
// 10 bits node, 12 bits sequence. In JSON it is always a decimal *string*
// (JavaScript cannot represent int64 exactly).
type RecordID int64

// String returns the decimal form.
func (r RecordID) String() string { return strconv.FormatInt(int64(r), 10) }

// ParseRecordID parses the decimal string form.
func ParseRecordID(s string) (RecordID, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0, ErrInvalidRecord
	}
	return RecordID(v), nil
}

// Time returns the (millisecond precision) receive time embedded in the id.
func (r RecordID) Time() time.Time {
	return time.UnixMilli(int64(r)>>22 + SnowflakeEpochMS).UTC()
}

// Node returns the node bits of the id.
func (r RecordID) Node() uint16 { return uint16((int64(r) >> 12) & 0x3ff) }

// MarshalJSON encodes the id as a quoted decimal string.
func (r RecordID) MarshalJSON() ([]byte, error) {
	return []byte(`"` + r.String() + `"`), nil
}

// UnmarshalJSON accepts a quoted decimal string or a bare number.
func (r *RecordID) UnmarshalJSON(b []byte) error {
	s := string(b)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	v, err := ParseRecordID(s)
	if err != nil {
		return err
	}
	*r = v
	return nil
}
