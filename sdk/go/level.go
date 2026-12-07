package golog

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
)

// Canonical wire levels of the goLogs protocol (docs/protocol.md §2.3).
const (
	LevelDebug = "DEBUG"
	LevelInfo  = "INFO"
	LevelWarn  = "WARN"
	LevelError = "ERROR"
	LevelFatal = "FATAL"
)

// levelName maps a slog level onto the canonical protocol level:
//
//	< 0    -> DEBUG   (slog -4 Debug and below)
//	0..3   -> INFO
//	4..7   -> WARN
//	8..11  -> ERROR
//	>= 12  -> FATAL
func levelName(l slog.Level) string {
	switch {
	case l < slog.LevelInfo:
		return LevelDebug
	case l < slog.LevelWarn:
		return LevelInfo
	case l < slog.LevelError:
		return LevelWarn
	case l < slog.LevelError+4:
		return LevelError
	default:
		return LevelFatal
	}
}

// ParseLevel parses a textual level ("debug", "info", "warn"/"warning",
// "error", "fatal") or a numeric slog level ("-4"). It is used for the
// GOLOG_MIN_LEVEL environment variable.
func ParseLevel(s string) (slog.Level, error) {
	t := strings.ToUpper(strings.TrimSpace(s))
	switch t {
	case LevelDebug, "TRACE":
		return slog.LevelDebug, nil
	case LevelInfo, "INFORMATION":
		return slog.LevelInfo, nil
	case LevelWarn, "WARNING":
		return slog.LevelWarn, nil
	case LevelError, "ERR":
		return slog.LevelError, nil
	case LevelFatal, "CRITICAL", "PANIC":
		return slog.LevelError + 4, nil
	}
	if n, err := strconv.Atoi(t); err == nil {
		return slog.Level(n), nil
	}
	return slog.LevelInfo, fmt.Errorf("invalid level %q (want DEBUG, INFO, WARN, ERROR, FATAL or a number)", s)
}
