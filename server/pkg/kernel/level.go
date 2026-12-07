// Package kernel is the shared kernel of goLogs: tiny value objects and helpers
// shared by several bounded contexts. It must stay free of business rules,
// repositories and third-party dependencies.
package kernel

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Level is a log severity. Numeric values are part of the storage format
// (hot tables store them as TINYINT) and must not change.
type Level uint8

const (
	LevelDebug Level = 10
	LevelInfo  Level = 20
	LevelWarn  Level = 30
	LevelError Level = 40
	LevelFatal Level = 50
)

// ParseLevel parses a level name case-insensitively. TRACE maps to DEBUG and
// WARNING/CRITICAL are accepted as aliases of WARN/FATAL.
func ParseLevel(s string) (Level, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "TRACE", "DEBUG":
		return LevelDebug, true
	case "INFO":
		return LevelInfo, true
	case "WARN", "WARNING":
		return LevelWarn, true
	case "ERROR":
		return LevelError, true
	case "FATAL", "CRITICAL":
		return LevelFatal, true
	}
	return 0, false
}

// Valid reports whether l is one of the defined levels.
func (l Level) Valid() bool {
	switch l {
	case LevelDebug, LevelInfo, LevelWarn, LevelError, LevelFatal:
		return true
	}
	return false
}

// String returns the canonical upper-case name, or "LEVEL(n)" for unknown values.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	case LevelFatal:
		return "FATAL"
	}
	return fmt.Sprintf("LEVEL(%d)", uint8(l))
}

// MarshalJSON encodes the level as its canonical name.
func (l Level) MarshalJSON() ([]byte, error) { return json.Marshal(l.String()) }

// UnmarshalJSON decodes a level name (case-insensitive).
func (l *Level) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, ok := ParseLevel(s)
	if !ok {
		return fmt.Errorf("kernel: invalid level %q", s)
	}
	*l = v
	return nil
}
