package golog

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// joinKey joins an attribute key onto a dotted prefix.
func joinKey(prefix, key string) string {
	if prefix == "" {
		return key
	}
	if key == "" {
		return prefix
	}
	return prefix + "." + key
}

// isErrorKey reports whether a (possibly dotted) attribute key names an error.
func isErrorKey(key string) bool {
	if i := strings.LastIndexByte(key, '.'); i >= 0 {
		key = key[i+1:]
	}
	switch strings.ToLower(key) {
	case "err", "error":
		return true
	}
	return false
}

// appendResolvedAttr flattens a slog attribute into field pairs. Groups become
// dotted keys; an error under a key named err/error is marked so that Handle can
// turn it into the record's error object (the stack is captured at emit time).
func appendResolvedAttr(dst []field, prefix string, a slog.Attr) []field {
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return dst
	}
	key := joinKey(prefix, a.Key)
	v := a.Value
	switch v.Kind() {
	case slog.KindGroup:
		// An empty key means the group is inlined into the current prefix.
		p := prefix
		if a.Key != "" {
			p = key
		}
		for _, ga := range v.Group() {
			dst = appendResolvedAttr(dst, p, ga)
		}
		return dst
	case slog.KindAny:
		if err, ok := v.Any().(error); ok && isErrorKey(key) {
			return append(dst, field{key: key, val: err, isErr: true})
		}
	}
	return append(dst, field{key: key, val: attrValue(v)})
}

// attrValue converts a non-group slog value into a canonical field value.
func attrValue(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339Nano)
	case slog.KindAny:
		return canonicalValue(v.Any())
	default:
		return canonicalValue(v.Any())
	}
}

// errorField builds the protocol error object for err. A stack trace is only
// captured for ERROR and above. pc is the slog record's caller PC and is used
// to trim the logging machinery frames off the stack.
func errorField(err error, level slog.Level, pc uintptr) *errorInfo {
	info := &errorInfo{
		typ:     truncateUTF8(fmt.Sprintf("%T", err), MaxErrorTypeBytes),
		message: truncateUTF8(err.Error(), MaxMsgBytes),
	}
	if level >= slog.LevelError {
		info.stack = goroutineStack(pc)
	}
	return info
}

// splitErrorFields separates error markers from regular fields.
func splitErrorFields(fs []field, level slog.Level, pc uintptr) ([]field, *errorInfo) {
	var info *errorInfo
	kept := fs[:0]
	for _, f := range fs {
		if !f.isErr {
			kept = append(kept, f)
			continue
		}
		if err, ok := f.val.(error); ok && err != nil {
			info = errorField(err, level, pc)
		}
	}
	return kept, info
}

// isMasked reports whether key matches one of the mask keys: case-insensitive,
// exact match or dotted-suffix match ("db.password" matches "password").
func isMasked(key string, maskKeys []string) bool {
	if len(maskKeys) == 0 {
		return false
	}
	lower := strings.ToLower(key)
	for _, m := range maskKeys {
		m = strings.ToLower(m)
		if m == "" {
			continue
		}
		if lower == m || strings.HasSuffix(lower, "."+m) {
			return true
		}
	}
	return false
}

var fieldScratchPool = sync.Pool{New: func() any { return new([]byte) }}

// finalizeFields applies masking, de-duplication (last value wins), key/size
// limits and returns the fields that fit into the protocol budget.
func finalizeFields(fs []field, maskKeys []string) []field {
	if len(fs) == 0 {
		return fs
	}
	if len(fs) > 1 {
		seen := make(map[string]struct{}, len(fs))
		out := make([]field, 0, len(fs))
		for i := len(fs) - 1; i >= 0; i-- {
			if _, dup := seen[fs[i].key]; dup {
				continue
			}
			seen[fs[i].key] = struct{}{}
			out = append(out, fs[i])
		}
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
		fs = out
	}
	bufp := fieldScratchPool.Get().(*[]byte)
	defer fieldScratchPool.Put(bufp)

	out := fs[:0]
	// The 16 KiB budget applies to the serialized JSON object, so the two
	// braces and one comma per additional entry count towards it.
	total := len("{}")
	var buf []byte
	for _, f := range fs {
		if len(f.key) > MaxFieldKeyBytes {
			continue
		}
		val := f.val
		if isMasked(f.key, maskKeys) {
			val = MaskedValue
		}
		buf = appendKeyValue((*bufp)[:0], f.key, val)
		size := len(buf)
		if len(out) > 0 {
			size++ // comma between entries
		}
		if len(out) >= MaxFieldsKeys || total+size > MaxFieldsBytes {
			break
		}
		total += size
		out = append(out, field{key: f.key, val: val})
	}
	*bufp = buf
	return out
}

// callerFromPC renders the slog record's program counter as "file.go:line".
func callerFromPC(pc uintptr) string {
	if pc == 0 {
		return ""
	}
	frames := runtime.CallersFrames([]uintptr{pc})
	frame, _ := frames.Next()
	if frame.File == "" {
		return ""
	}
	return truncateUTF8(fmt.Sprintf("%s:%d", filepath.Base(frame.File), frame.Line), MaxCallerBytes)
}

// internalFrame reports whether a runtime.Stack function line belongs to the
// logging machinery rather than the application.
func internalFrame(fn string) bool {
	return strings.Contains(fn, "log/slog.") ||
		strings.Contains(fn, "github.com/wyeye/goLogs/sdk/go.")
}

// goroutineStack captures the current goroutine's stack, dropping the
// goroutine header and the SDK/slog frames on top, capped at MaxStackBytes.
// When pc (the slog caller) is known, the stack is cut at that frame.
func goroutineStack(pc uintptr) string {
	buf := make([]byte, 8*1024)
	for {
		n := runtime.Stack(buf, false)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		if len(buf) >= MaxStackBytes {
			buf = buf[:MaxStackBytes]
			break
		}
		grown := len(buf) * 2
		if grown > MaxStackBytes {
			grown = MaxStackBytes
		}
		buf = make([]byte, grown)
	}
	return trimStack(string(buf), pc)
}

// trimStack removes the leading "goroutine N [...]" line and the frames of the
// logging machinery. Frames are (function, file:line) line pairs.
func trimStack(s string, pc uintptr) string {
	lines := strings.Split(s, "\n")
	if len(lines) > 1 {
		lines = lines[1:]
	}
	start := -1
	if pc != 0 {
		frames := runtime.CallersFrames([]uintptr{pc})
		frame, _ := frames.Next()
		if frame.File != "" {
			marker := fmt.Sprintf("%s:%d", frame.File, frame.Line)
			for i := 0; i+1 < len(lines); i += 2 {
				if strings.Contains(lines[i+1], marker) {
					start = i
					break
				}
			}
		}
	}
	if start < 0 {
		start = 0
		for start+1 < len(lines) && internalFrame(lines[start]) {
			start += 2
		}
	}
	if start >= len(lines) {
		return ""
	}
	return truncateUTF8(strings.Join(lines[start:], "\n"), MaxStackBytes)
}
