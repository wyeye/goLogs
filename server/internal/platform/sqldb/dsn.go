package sqldb

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Connection parameter defaults applied by Open when the DSN does not set them.
const (
	// defaultCharset is the connection charset (docs/storage.md §2.1).
	defaultCharset = "utf8mb4"
	// defaultDialTimeout bounds dialing a server.
	defaultDialTimeout = 5 * time.Second
	// defaultReadTimeout bounds reading one response from the server.
	defaultReadTimeout = 30 * time.Second
	// defaultWriteTimeout bounds writing one request to the server.
	defaultWriteTimeout = 30 * time.Second
)

// buildDSN parses raw, applies the mandatory connection parameters that the DSN
// does not set explicitly and returns the normalised DSN plus the resulting
// driver configuration.
//
// Deliberately forced/merged (docs/storage.md §2.1):
//   - charset=utf8mb4 (unless set);
//   - parseTime=false, interpolateParams=false, multiStatements=false — these
//     are the driver defaults, so an explicit DSN setting is honoured instead of
//     being overwritten;
//   - timeout=5s, readTimeout=30s, writeTimeout=30s when absent.
func buildDSN(raw string) (*mysql.Config, string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, "", errors.New("sqldb: empty DSN")
	}
	cfg, err := mysql.ParseDSN(raw)
	if err != nil {
		return nil, "", fmt.Errorf("sqldb: parse DSN: %w", err)
	}
	set := dsnParamSet(raw)
	if !set["charset"] {
		if err := cfg.Apply(mysql.Charset(defaultCharset, "")); err != nil {
			return nil, "", fmt.Errorf("sqldb: apply charset: %w", err)
		}
	}
	if !set["parseTime"] {
		cfg.ParseTime = false
	}
	if !set["interpolateParams"] {
		cfg.InterpolateParams = false
	}
	if !set["multiStatements"] {
		cfg.MultiStatements = false
	}
	if !set["timeout"] && cfg.Timeout == 0 {
		cfg.Timeout = defaultDialTimeout
	}
	if !set["readTimeout"] && cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = defaultReadTimeout
	}
	if !set["writeTimeout"] && cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	return cfg, cfg.FormatDSN(), nil
}

// dsnParamSet returns the set of parameter names present in the DSN query part.
// It locates the query part exactly like go-sql-driver/mysql does (first '?'
// after the last '/'), so a '?' inside a password is not mistaken for one.
func dsnParamSet(dsn string) map[string]bool {
	slash := strings.LastIndexByte(dsn, '/')
	if slash < 0 {
		return nil
	}
	rest := dsn[slash:]
	q := strings.IndexByte(rest, '?')
	if q < 0 {
		return nil
	}
	names := make(map[string]bool)
	for _, kv := range strings.Split(rest[q+1:], "&") {
		k, _, ok := strings.Cut(kv, "=")
		if ok && k != "" {
			names[k] = true
		}
	}
	return names
}
