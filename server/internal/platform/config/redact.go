package config

import (
	"log/slog"
	"strings"

	"gopkg.in/yaml.v3"
)

// RedactedString is what a redacted secret is replaced with.
const RedactedString = "***redacted***"

// Redacted returns a deep copy of c with every secret replaced by
// RedactedString, so it can be logged or printed by "golog-server config-check".
func (c Config) Redacted() Config {
	out := c
	out.MySQL.DSN = maskDSN(c.MySQL.DSN)
	out.Database.DSN = maskDSN(c.Database.DSN)
	out.Database.DDLDSN = maskDSN(c.Database.DDLDSN)
	out.Redis.Password = mask(c.Redis.Password)
	out.S3.AccessKey = mask(c.S3.AccessKey)
	out.S3.SecretKey = mask(c.S3.SecretKey)
	out.Query.CursorSecret = mask(c.Query.CursorSecret)
	out.HTTP.MetricsToken = mask(c.HTTP.MetricsToken)
	if len(c.HTTP.ConsoleTokens) > 0 {
		out.HTTP.ConsoleTokens = make([]string, len(c.HTTP.ConsoleTokens))
		for i := range c.HTTP.ConsoleTokens {
			out.HTTP.ConsoleTokens[i] = RedactedString
		}
	}
	if len(c.HTTP.ReadonlyConsoleTokens) > 0 {
		out.HTTP.ReadonlyConsoleTokens = make([]string, len(c.HTTP.ReadonlyConsoleTokens))
		for i := range c.HTTP.ReadonlyConsoleTokens {
			out.HTTP.ReadonlyConsoleTokens[i] = RedactedString
		}
	}
	if len(c.Query.MCP.Tokens) > 0 {
		out.Query.MCP.Tokens = make([]MCPToken, len(c.Query.MCP.Tokens))
		copy(out.Query.MCP.Tokens, c.Query.MCP.Tokens)
		for i := range out.Query.MCP.Tokens {
			out.Query.MCP.Tokens[i].Token = mask(out.Query.MCP.Tokens[i].Token)
			out.Query.MCP.Tokens[i].TokenFile = mask(out.Query.MCP.Tokens[i].TokenFile)
			out.Query.MCP.Tokens[i].Apps = append([]string(nil), out.Query.MCP.Tokens[i].Apps...)
			out.Query.MCP.Tokens[i].Services = append([]string(nil), out.Query.MCP.Tokens[i].Services...)
		}
	}
	// Copy the slices that the caller may otherwise share with the redacted
	// copy, so nothing can leak a secret by aliasing.
	out.Redis.Addrs = append([]string(nil), c.Redis.Addrs...)
	out.Buffer.Groups = append([]string(nil), c.Buffer.Groups...)
	out.Ingest.SpreadServices = append([]string(nil), c.Ingest.SpreadServices...)
	return out
}

// String implements fmt.Stringer. It never prints a secret: the config is
// marshalled in its redacted form (docs/architecture.md §8).
func (c Config) String() string {
	data, err := yaml.Marshal(c.Redacted())
	if err != nil {
		return "golog-server config: <unprintable: " + err.Error() + ">"
	}
	return string(data)
}

// LogValue implements slog.LogValuer so logging a Config logs the redacted form.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.String()) }

// mask replaces a non-empty secret with RedactedString.
func mask(s string) string {
	if s == "" {
		return ""
	}
	return RedactedString
}

// maskDSN hides the password of a database DSN and every credential-like query
// parameter while keeping host, user and schema readable, e.g.
// "golog:***redacted***@tcp(127.0.0.1:3306)/golog?parseTime=false&password=***redacted***"
// or "postgres://golog:***redacted***@127.0.0.1:5432/golog?sslmode=disable".
//
// Credentials can sit in both places independently: "user@tcp(h)/db?password=x"
// has no user password but a password parameter, and "user:pass@tcp(h)/db" has
// none in the query. Both are masked.
func maskDSN(dsn string) string {
	if dsn == "" {
		return ""
	}
	// user:password@protocol(address)/dbname?params (or scheme://user:password@host/db)
	base, query, hasQuery := strings.Cut(dsn, "?")
	out := maskKeywordParams(maskUserinfo(base))
	if !hasQuery {
		return out
	}
	params := strings.Split(query, "&")
	for i, kv := range params {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if isSecretDSNParam(k) {
			params[i] = k + "=" + RedactedString
		}
	}
	return out + "?" + strings.Join(params, "&")
}

// maskUserinfo replaces the password of the userinfo part of base (the part
// before the query string) with RedactedString. Both DSN spellings are handled:
// the URL form "postgres://user:pass@host/db" and the go-sql-driver form
// "user:pass@tcp(host)/db".
func maskUserinfo(base string) string {
	if i := strings.Index(base, "://"); i >= 0 {
		rest := base[i+3:]
		at := strings.LastIndexByte(rest, '@')
		if at <= 0 {
			return base
		}
		userinfo := rest[:at]
		colon := strings.IndexByte(userinfo, ':')
		if colon < 0 {
			return base
		}
		return base[:i+3] + userinfo[:colon] + ":" + RedactedString + rest[at:]
	}
	at := strings.LastIndexByte(base, '@')
	if at <= 0 {
		// No user:password@ section at all; the host and schema are all there is.
		return base
	}
	user, _, hasPass := strings.Cut(base[:at], ":")
	if !hasPass {
		return base
	}
	return user + ":" + RedactedString + base[at:]
}

// maskKeywordParams masks the credential-like settings of a libpq keyword/value
// DSN ("host=... user=... password=secret dbname=..."). A DSN without such a
// setting is returned unchanged.
func maskKeywordParams(base string) string {
	if !strings.Contains(base, "=") || strings.Contains(base, "://") {
		return base
	}
	fields := strings.Fields(base)
	changed := false
	for i, f := range fields {
		k, _, ok := strings.Cut(f, "=")
		if !ok || !isSecretDSNParam(k) {
			continue
		}
		fields[i] = k + "=" + RedactedString
		changed = true
	}
	if !changed {
		return base
	}
	return strings.Join(fields, " ")
}

// isSecretDSNParam reports whether a DSN query parameter carries a credential.
func isSecretDSNParam(key string) bool {
	switch strings.ToLower(key) {
	case "password", "passwd", "pwd", "secret", "ssl-key", "sslkey", "tls-key", "tlskey":
		return true
	}
	return false
}
