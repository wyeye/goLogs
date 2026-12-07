package domain_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/domain"
)

func TestGenerateAPIKey(t *testing.T) {
	keyRe := regexp.MustCompile(`^gl_prod_[0-9A-Za-z]{32}$`)
	seen := make(map[string]struct{}, 200)
	for i := 0; i < 200; i++ {
		plaintext, prefix, hash := domain.GenerateAPIKey("prod")
		require.Regexp(t, keyRe, plaintext)
		require.Equal(t, plaintext[:domain.KeyPrefixLen], prefix)
		require.Equal(t, domain.HashAPIKey(plaintext), hash)
		require.Len(t, hash, domain.KeyHashHexLen)
		_, dup := seen[plaintext]
		require.False(t, dup, "generated duplicate plaintext key")
		seen[plaintext] = struct{}{}
	}
}

func TestGenerateAPIKeyEnvNormalisation(t *testing.T) {
	tests := map[string]string{
		"PROD":            "gl_prod_",
		"":                "gl_prod_",
		"dev":             "gl_dev_",
		"staging":         "gl_staging_",
		"prod-eu":         "gl_prodeu_",
		"verylongenvname": "gl_verylong_",
		"a1_b2":           "gl_a1b2_",
		"   test   ":      "gl_test_",
		"9":               "gl_9_",
		"！invalid——chars": "gl_invalidc_",
	}
	for env, wantPrefix := range tests {
		plaintext, _, _ := domain.GenerateAPIKey(env)
		require.True(t, strings.HasPrefix(plaintext, wantPrefix), "env %q -> %q", env, plaintext)
		// The random part is always 32 chars.
		require.Len(t, plaintext, len(wantPrefix)+domain.KeyRandomLen)
	}
}

func TestHashAPIKey(t *testing.T) {
	// sha256("abc"), a well-known vector, proves the hash is plain SHA-256 hex.
	require.Equal(t, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", domain.HashAPIKey("abc"))
	require.NotEqual(t, domain.HashAPIKey("a"), domain.HashAPIKey("b"))
}

func TestValidateKeyEnv(t *testing.T) {
	for _, ok := range []string{"prod", "dev", "a", "9", "p1", "abcdefgh"} {
		require.NoError(t, domain.ValidateKeyEnv(ok), ok)
	}
	for _, bad := range []string{"", "PROD", "p-1", "p_1", "abcdefghi", "pr od"} {
		require.ErrorIs(t, domain.ValidateKeyEnv(bad), domain.ErrInvalidKeyEnv, bad)
	}
}
