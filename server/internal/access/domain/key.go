package domain

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// API key format and display constants. A plaintext key looks like
// "gl_prod_<32 base62 chars>"; only the SHA-256 hash and a 12 character display
// prefix are stored (docs/architecture.md §8).
const (
	// KeyPrefixTag prefixes every plaintext API key.
	KeyPrefixTag = "gl"
	// KeyRandomLen is the number of random base62 characters of a plaintext key.
	KeyRandomLen = 32
	// KeyPrefixLen is the number of leading plaintext characters stored as the
	// display prefix (app_key.key_prefix).
	KeyPrefixLen = 12
	// MaxKeyEnvLen bounds the environment segment so that the display prefix
	// ("gl_" + env + "_") is at most 12 characters and never needs truncation
	// ("gl_" + env + "_" <= KeyPrefixLen). It does not guarantee that random
	// characters are part of the prefix: with an 8 character environment the
	// 12 character prefix is exactly "gl_<env8>_", so all keys of that
	// environment share one display prefix and a prefix is not a key identity —
	// revocation and invalidation are by key id.
	MaxKeyEnvLen = 8
	// DefaultKeyEnv is used when no environment is given.
	DefaultKeyEnv = "prod"
	// KeyHashHexLen is the length of the lower-case hex SHA-256 key hash.
	KeyHashHexLen = 64
	// MaxKeyPrefixLen is the length of app_key.key_prefix.
	MaxKeyPrefixLen = 16
	// MaxAPIKeyLen bounds a presented plaintext key before it is hashed, so a
	// hostile client cannot make the collector hash arbitrarily large strings.
	MaxAPIKeyLen = 256
)

// ValidAPIKeyFormat reports whether s has the shape of a key minted by
// GenerateAPIKey: "gl_" + 1..8 characters of [a-z0-9] + "_" + 32 base62
// characters. It is a cheap pre-check that lets the Collector turn away
// malformed credentials without hashing them or touching MySQL.
func ValidAPIKeyFormat(s string) bool {
	rest, ok := strings.CutPrefix(s, KeyPrefixTag+"_")
	if !ok {
		return false
	}
	env, random, ok := strings.Cut(rest, "_")
	if !ok || ValidateKeyEnv(env) != nil || len(random) != KeyRandomLen {
		return false
	}
	for i := 0; i < len(random); i++ {
		c := random[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

// base62Alphabet is the alphabet of the random part of a plaintext key.
const base62Alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// ValidateKeyEnv reports whether env is usable in an API key: 1..8 characters of
// [a-z0-9]. Anything else is rejected with ErrInvalidKeyEnv.
func ValidateKeyEnv(env string) error {
	if len(env) == 0 || len(env) > MaxKeyEnvLen {
		return ErrInvalidKeyEnv
	}
	for i := 0; i < len(env); i++ {
		c := env[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return ErrInvalidKeyEnv
		}
	}
	return nil
}

// GenerateAPIKey creates a new plaintext API key and returns it together with
// the display prefix and the SHA-256 hash that must be persisted.
//
// env is normalised to lower case; an empty env becomes "prod". Invalid
// characters are dropped (callers that validate user input should call
// ValidateKeyEnv first and reject bad values instead of relying on this
// fallback), and an over-long env is truncated to MaxKeyEnvLen.
//
// It panics only if crypto/rand fails, which is unrecoverable.
func GenerateAPIKey(env string) (plaintext, prefix, hash string) {
	plaintext = KeyPrefixTag + "_" + normalizeKeyEnv(env) + "_" + randomBase62(KeyRandomLen)
	prefix = plaintext[:KeyPrefixLen]
	return plaintext, prefix, HashAPIKey(plaintext)
}

// HashAPIKey returns the lower-case hex SHA-256 hash of a plaintext API key. This
// is the only form of the key that is ever persisted.
func HashAPIKey(plaintext string) string {
	sum := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(sum[:])
}

// normalizeKeyEnv lower-cases env, drops characters outside [a-z0-9], truncates
// it to MaxKeyEnvLen and falls back to DefaultKeyEnv when nothing is left.
func normalizeKeyEnv(env string) string {
	env = strings.ToLower(strings.TrimSpace(env))
	var b strings.Builder
	b.Grow(len(env))
	for i := 0; i < len(env) && b.Len() < MaxKeyEnvLen; i++ {
		c := env[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return DefaultKeyEnv
	}
	return b.String()
}

// randomBase62 returns n uniformly random base62 characters. Bytes >= 248 are
// rejected so that the modulo 62 mapping stays unbiased (248 = 4*62).
func randomBase62(n int) string {
	out := make([]byte, n)
	buf := make([]byte, n)
	for i := 0; i < n; {
		if _, err := rand.Read(buf); err != nil {
			panic(fmt.Errorf("access: crypto/rand failed: %w", err))
		}
		for _, b := range buf {
			if b >= 248 {
				continue
			}
			out[i] = base62Alphabet[int(b)%len(base62Alphabet)]
			i++
			if i == n {
				break
			}
		}
	}
	return string(out)
}

// validateKeyPrefix checks a display prefix against the app_key column.
func validateKeyPrefix(prefix string) error {
	if len(prefix) == 0 || len(prefix) > MaxKeyPrefixLen {
		return ErrInvalidKeyPrefix
	}
	return nil
}

// validKeyHash reports whether h is 64 lower-case hex characters.
func validKeyHash(h string) bool {
	if len(h) != KeyHashHexLen {
		return false
	}
	for i := 0; i < len(h); i++ {
		c := h[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
