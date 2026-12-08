package config

import "strings"

// NormalizeBasePath returns the canonical form of http.base_path: "" (served
// from the root) or one leading slash without a trailing one, e.g. "/gologs".
// A lone "/" means the root and normalizes to "".
func NormalizeBasePath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" || p == "/" {
		return ""
	}
	p = strings.Trim(p, "/")
	if p == "" {
		return ""
	}
	return "/" + p
}

// validBasePath reports whether p (already normalized) is a plain URL path:
// non-empty "name" segments made of unreserved characters, no "."/"..".
func validBasePath(p string) bool {
	if !strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "//") {
		return false
	}
	for _, seg := range strings.Split(p[1:], "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
		for _, r := range seg {
			switch {
			case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			case r == '-', r == '_', r == '.', r == '~':
			default:
				return false
			}
		}
	}
	return true
}
