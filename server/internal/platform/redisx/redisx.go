// Package redisx creates Redis clients and builds namespaced keys. Redis is one of
// the three allowed middlewares (docs/decisions.md D-13).
package redisx

import (
	"crypto/tls"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultPrefix is prepended to every key. Tests use "golog:test:<task>:".
const DefaultPrefix = "golog:"

// Config configures a Redis connection.
type Config struct {
	// Addrs: one address => standalone; MasterName set => sentinel (Addrs are sentinels);
	// more than one address and no MasterName => cluster.
	Addrs        []string
	Username     string
	Password     string
	DB           int
	MasterName   string
	UseTLS       bool
	Prefix       string // default DefaultPrefix
	PoolSize     int    // default 32
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// New builds a universal client for the configuration.
func New(cfg Config) (redis.UniversalClient, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("redisx: at least one address is required")
	}
	opts := &redis.UniversalOptions{
		Addrs:        cfg.Addrs,
		Username:     cfg.Username,
		Password:     cfg.Password,
		DB:           cfg.DB,
		MasterName:   cfg.MasterName,
		PoolSize:     orInt(cfg.PoolSize, 32),
		DialTimeout:  orDur(cfg.DialTimeout, 5*time.Second),
		ReadTimeout:  orDur(cfg.ReadTimeout, 5*time.Second),
		WriteTimeout: orDur(cfg.WriteTimeout, 5*time.Second),
		// Without this go-redis ignores context deadlines/cancellation for reads,
		// so blocking commands (XREADGROUP BLOCK) would not stop on shutdown.
		ContextTimeoutEnabled: true,
	}
	if cfg.UseTLS {
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return redis.NewUniversalClient(opts), nil
}

// Keys builds namespaced Redis keys.
type Keys struct{ prefix string }

// NewKeys returns a key builder; an empty prefix means DefaultPrefix.
func NewKeys(prefix string) Keys {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	if !strings.HasSuffix(prefix, ":") {
		prefix += ":"
	}
	return Keys{prefix: prefix}
}

// Prefix returns the prefix (always ending with ':').
func (k Keys) Prefix() string { return k.prefix }

// Join returns prefix + parts joined by ':'.
func (k Keys) Join(parts ...string) string { return k.prefix + strings.Join(parts, ":") }

func orInt(v, d int) int {
	if v > 0 {
		return v
	}
	return d
}

func orDur(v, d time.Duration) time.Duration {
	if v > 0 {
		return v
	}
	return d
}
