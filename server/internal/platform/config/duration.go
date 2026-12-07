package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a time.Duration that YAML decodes from a Go duration string
// ("500ms", "5m", "1h30m") or from a bare integer interpreted as seconds.
//
// An explicit "0" or "0s" disables the setting where the consuming subsystem
// documents that (for example http.write_timeout, which must stay 0 to keep
// server-sent events alive).
type Duration time.Duration

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// String returns the Go duration form.
func (d Duration) String() string { return time.Duration(d).String() }

// MarshalYAML encodes the value as a duration string.
func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }

// UnmarshalYAML decodes a duration from a YAML scalar.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if d == nil {
		return fmt.Errorf("config: nil Duration")
	}
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("config: duration at line %d must be a scalar (e.g. \"5m\")", node.Line)
	}
	raw := strings.TrimSpace(node.Value)
	if raw == "" || raw == "null" || raw == "~" {
		*d = 0
		return nil
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs < 0 {
			return fmt.Errorf("config: negative duration %q at line %d", raw, node.Line)
		}
		*d = Duration(time.Duration(secs) * time.Second)
		return nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("config: invalid duration %q at line %d (want e.g. \"500ms\", \"5m\", \"1h\")", raw, node.Line)
	}
	if v < 0 {
		return fmt.Errorf("config: negative duration %q at line %d", raw, node.Line)
	}
	*d = Duration(v)
	return nil
}

// Size is a byte count that YAML decodes from a plain integer (bytes) or from a
// suffixed string: "512", "4KiB", "64MiB", "5GiB", "1MB". Binary suffixes
// (KiB/MiB/GiB/TiB and the short k/m/g/t forms) are powers of 1024, decimal
// suffixes (KB/MB/GB/TB) are powers of 1000.
type Size int64

// SizeDisabled is the documented sentinel that turns off a byte limit (for
// example ingest.max_inflight_bytes). Other negative sizes are invalid.
const SizeDisabled Size = -1

// Bytes returns the value as int64 bytes.
func (s Size) Bytes() int64 { return int64(s) }

// String returns the value as a plain byte count.
func (s Size) String() string { return strconv.FormatInt(int64(s), 10) }

// MarshalYAML encodes the value as a plain integer.
func (s Size) MarshalYAML() (any, error) { return int64(s), nil }

// sizeUnits maps lower-case suffixes to multipliers.
var sizeUnits = []struct {
	suffix string
	mult   int64
}{
	{"tib", 1 << 40}, {"gib", 1 << 30}, {"mib", 1 << 20}, {"kib", 1 << 10},
	{"tb", 1_000_000_000_000}, {"gb", 1_000_000_000}, {"mb", 1_000_000}, {"kb", 1_000},
	{"t", 1 << 40}, {"g", 1 << 30}, {"m", 1 << 20}, {"k", 1 << 10}, {"b", 1},
}

// UnmarshalYAML decodes a byte size from a YAML scalar.
func (s *Size) UnmarshalYAML(node *yaml.Node) error {
	if s == nil {
		return fmt.Errorf("config: nil Size")
	}
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("config: size at line %d must be a scalar (e.g. \"64MiB\")", node.Line)
	}
	raw := strings.TrimSpace(node.Value)
	if raw == "" || raw == "null" || raw == "~" {
		*s = 0
		return nil
	}
	if v, err := ParseSize(raw); err == nil {
		*s = Size(v)
		return nil
	} else {
		return fmt.Errorf("config: invalid size %q at line %d: %v", raw, node.Line, err)
	}
}

// ParseSize parses a byte size literal ("67108864", "64MiB", "1.5GiB"). The
// SizeDisabled sentinel (-1) is accepted for the limits that document "-1 =
// disabled"; every other negative value is rejected.
func ParseSize(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("empty size")
	}
	if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if v < 0 && v != int64(SizeDisabled) {
			return 0, fmt.Errorf("negative size")
		}
		return v, nil
	}
	lower := strings.ToLower(raw)
	for _, u := range sizeUnits {
		if !strings.HasSuffix(lower, u.suffix) {
			continue
		}
		num := strings.TrimSpace(lower[:len(lower)-len(u.suffix)])
		if num == "" {
			return 0, fmt.Errorf("missing number before %q", u.suffix)
		}
		f, err := strconv.ParseFloat(num, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid number %q", num)
		}
		if f < 0 {
			return 0, fmt.Errorf("negative size")
		}
		return int64(f * float64(u.mult)), nil
	}
	return 0, fmt.Errorf("unknown unit")
}
