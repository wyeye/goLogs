package config

// Tests of the object store selection (storage.type): the S3 backend stays the
// default, the local file system backend is opt-in (docs/operations.md §2.3).

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// minimalLocal is a valid single-node document using the local store: the
// segment readers/writers run in the same process, so it also proves that the
// s3 section is not required in local mode.
const minimalLocal = `
roles: all
http:
  metrics_token: "0123456789abcdef"
  console_tokens: ["console-token"]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
storage:
  type: local
  local:
    dir: "/var/lib/golog/objects"
query:
  cursor_secret: "0123456789abcdef0123456789abcdef"
`

func TestStorageDefaultsToS3(t *testing.T) {
	cfg, err := Parse([]byte(minimalQuery))
	require.NoError(t, err)
	require.Equal(t, StorageTypeS3, cfg.Storage.Type)
	require.True(t, cfg.Storage.IsS3())
	require.False(t, cfg.Storage.IsLocal())
	require.Empty(t, cfg.Storage.Local.Dir)

	// An explicit empty type is s3 as well (backward compatible).
	cfg, err = Parse([]byte(minimalQuery))
	require.NoError(t, err)
	cfg.Storage.Type = ""
	require.True(t, cfg.Storage.IsS3())
}

func TestStorageLocalFromYAML(t *testing.T) {
	cfg, err := Parse([]byte(minimalLocal))
	require.NoError(t, err)
	require.Equal(t, StorageTypeLocal, cfg.Storage.Type)
	require.True(t, cfg.Storage.IsLocal())
	require.Equal(t, "/var/lib/golog/objects", cfg.Storage.Local.Dir)
	// The s3 section is not required in local mode.
	require.Empty(t, cfg.S3.Endpoint)
	require.Empty(t, cfg.S3.Bucket)
	require.False(t, hasWarning(cfg.InsecureWarnings(), "storage.type is local"),
		"the single-node layout must not be warned about")
}

func TestStorageTypeIsNormalized(t *testing.T) {
	doc := strings.Replace(minimalLocal, "type: local", `type: "  LOCAL "`, 1)
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, StorageTypeLocal, cfg.Storage.Type)
}

func TestStorageEnvOverrides(t *testing.T) {
	t.Setenv(EnvStorageType, "local")
	t.Setenv(EnvStorageLocalDir, "/srv/golog/objects")
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, StorageTypeLocal, cfg.Storage.Type)
	require.Equal(t, "/srv/golog/objects", cfg.Storage.Local.Dir)

	// The environment override wins over the file.
	t.Setenv(EnvStorageType, "s3")
	cfg, err = Parse([]byte(minimalCollector + `
storage:
  type: local
  local:
    dir: "/srv/golog/objects"
`))
	require.NoError(t, err)
	require.Equal(t, StorageTypeS3, cfg.Storage.Type)
}

func TestStorageValidation(t *testing.T) {
	cases := []struct {
		name  string
		doc   string
		wants []string
	}{
		{
			name:  "local without dir",
			doc:   strings.Replace(minimalLocal, `    dir: "/var/lib/golog/objects"`, `    dir: ""`, 1),
			wants: []string{"storage.local.dir"},
		},
		{
			name:  "unknown type",
			doc:   strings.Replace(minimalLocal, "type: local", "type: nfs", 1),
			wants: []string{`storage.type: unknown type "nfs"`},
		},
		{
			// type=s3 still requires the endpoint and the bucket for the roles
			// that read or write segments.
			name:  "s3 still requires endpoint and bucket",
			doc:   strings.Replace(minimalLocal, "type: local", "type: s3", 1),
			wants: []string{"s3.endpoint", "s3.bucket"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.doc))
			require.Error(t, err)
			for _, want := range tc.wants {
				require.Contains(t, err.Error(), want)
			}
		})
	}
}

// TestStorageLocalSplitRolesWarns checks the single-node warning: a factory
// layout with the local store is valid but flagged.
func TestStorageLocalSplitRolesWarns(t *testing.T) {
	doc := strings.Replace(minimalLocal, "roles: all",
		"roles: [chunker, compactor, retention, query]", 1)
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	warnings := cfg.InsecureWarnings()
	found := false
	for _, w := range warnings {
		if strings.Contains(w, "storage.type is local") {
			found = true
			require.Contains(t, w, "single-node")
			require.Contains(t, w, "NFS")
		}
	}
	require.True(t, found, "a split-role local deployment must be warned about: %v", warnings)

	// The s3 secret hint is S3-only.
	cfg.S3.SecretKey = "gologsecret"
	require.False(t, hasWarning(cfg.InsecureWarnings(), "s3.secret_key"))
	cfg.Storage.Type = StorageTypeS3
	require.True(t, hasWarning(cfg.InsecureWarnings(), "s3.secret_key"))
}

// hasWarning reports whether any warning contains substr.
func hasWarning(warnings []string, substr string) bool {
	for _, w := range warnings {
		if strings.Contains(w, substr) {
			return true
		}
	}
	return false
}
