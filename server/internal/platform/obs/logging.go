package obs

import (
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// LogConfig configures the process logger (docs/architecture.md §7: structured
// stdout logging of the server itself; it never writes back into goLogs).
type LogConfig struct {
	// Level is debug, info, warn or error (case-insensitive; default info).
	Level string
	// JSON selects the JSON handler instead of the human-readable text handler.
	JSON bool
	// Output is the destination (default os.Stdout).
	Output io.Writer
	// AddSource adds the source file/line to every record (development aid).
	AddSource bool
}

// NewLogger builds the slog logger of cfg. It returns an error for an unknown
// level so "config-check" can reject it at startup.
func NewLogger(cfg LogConfig) (*slog.Logger, error) {
	level, ok := kernel.ParseLevel(cfg.Level)
	if !ok {
		return nil, errString("obs: unknown log level \"" + cfg.Level + "\"")
	}
	out := cfg.Output
	if out == nil {
		out = os.Stdout
	}
	opts := &slog.HandlerOptions{
		Level:     toSlogLevel(level),
		AddSource: cfg.AddSource,
	}
	var handler slog.Handler
	if cfg.JSON {
		handler = slog.NewJSONHandler(out, opts)
	} else {
		handler = slog.NewTextHandler(out, opts)
	}
	return slog.New(handler), nil
}

// SetupLogger builds the process logger and installs it as slog's default. The
// composition root calls it before anything else.
func SetupLogger(cfg LogConfig) (*slog.Logger, error) {
	logger, err := NewLogger(cfg)
	if err != nil {
		return nil, err
	}
	slog.SetDefault(logger)
	return logger, nil
}

// toSlogLevel maps a kernel level to slog's level scale.
func toSlogLevel(level kernel.Level) slog.Level {
	switch level {
	case kernel.LevelDebug:
		return slog.LevelDebug
	case kernel.LevelWarn:
		return slog.LevelWarn
	case kernel.LevelError, kernel.LevelFatal:
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// NormalizeLogFormat reports whether raw asks for JSON (accepts "json" and
// "json=true" spellings).
func NormalizeLogFormat(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "json", "json=true", "true", "1":
		return true
	default:
		return false
	}
}
