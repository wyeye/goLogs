package main

// Integration test of the local file system object store behind the full server
// (storage.type: local, roles: all): it starts the same Start() path main uses,
// ingests logs, seals a segment into the local directory and reads the cold logs
// back. Unlike the S3 end-to-end test it needs no S3 mock, but it shares the dev
// MySQL and Redis (source deploy/test.env) and isolates itself with the MySQL
// schema golog_test_localstore and the Redis prefix golog:test:localstore:.

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// Isolated names of this test (see the isolation rule of deploy/test.env).
const (
	localStoreTestDB     = "golog_test_localstore"
	localStoreTestPrefix = "golog:test:localstore:"
)

// requireLocalStoreTestEnv skips the test unless MySQL and Redis are available.
func requireLocalStoreTestEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"GOLOG_TEST_MYSQL_ROOT_DSN", "GOLOG_TEST_REDIS_ADDR"} {
		if os.Getenv(name) == "" {
			t.Skipf("%s is not set; source deploy/test.env to run integration tests", name)
		}
	}
}

// newLocalStoreTestEnv creates the isolated schema and Redis keyspace.
func newLocalStoreTestEnv(t *testing.T) *testEnv {
	t.Helper()
	env := &testEnv{
		prefix:    localStoreTestPrefix,
		redisAddr: os.Getenv("GOLOG_TEST_REDIS_ADDR"),
	}
	env.mysqlDSN = createTestDatabase(t, localStoreTestDB)
	rdb, err := redisx.New(redisx.Config{Addrs: []string{env.redisAddr}, Prefix: env.prefix})
	require.NoError(t, err)
	env.redis = rdb
	deleteRedisKeys(t, rdb, env.prefix)
	t.Cleanup(func() {
		deleteRedisKeys(t, rdb, env.prefix)
		_ = rdb.Close()
		dropTestDatabase(t, env.mysqlDSN)
	})
	return env
}

// TestLocalStoreEndToEnd runs the local store in a full single-node server:
// every role in one process, no S3 configuration at all.
func TestLocalStoreEndToEnd(t *testing.T) {
	requireLocalStoreTestEnv(t)
	env := newLocalStoreTestEnv(t)
	objDir := t.TempDir()

	cfg := testConfig(env, config.Roles(config.AllRoles()))
	// storage.type: local and nothing of the s3 section: the local store must
	// not need it (docs/operations.md §2.3).
	cfg.Storage.Type = config.StorageTypeLocal
	cfg.Storage.Local.Dir = objDir
	cfg.S3 = config.S3{}
	require.NoError(t, cfg.Validate())

	app := startApp(t, cfg, Options{AutoMigrate: true, Dev: true})
	api := newAPIClient(t, app)

	// /readyz reports the object store as "store" (whatever the backend is).
	var ready struct {
		Checks []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"checks"`
	}
	api.doJSON(http.MethodGet, "/readyz", "", nil, http.StatusOK, &ready)
	storeStatus := ""
	for _, c := range ready.Checks {
		if c.Name == "store" {
			storeStatus = c.Status
		}
	}
	require.Equal(t, "ok", storeStatus, "the local store readiness probe must pass")

	_, apiKey := prepareData(t, api)

	now := time.Now()
	eventTS := now.Add(-10 * time.Minute)
	const rows = 20
	sendLogs(t, api, apiKey, "local-svc", rows, eventTS)

	// Force the chunker to seal the segment into <dir>/data and read the cold
	// path back: the local store is the only source of truth of a cold query.
	coldQuery := fmt.Sprintf("from=%d&to=%d&service=local-svc&level_min=DEBUG&limit=1000",
		now.Add(-20*time.Minute).UnixMilli(), now.Add(-6*time.Minute).UnixMilli())
	var cold logPage
	waitFor(t, 60*time.Second, "cold logs from the local store", func() error {
		flushChunker(t, api)
		cold = queryLogs(t, api, coldQuery)
		if len(cold.Items) < rows {
			return fmt.Errorf("cold items = %d, want %d (path %s)", len(cold.Items), rows, cold.Stats.Path)
		}
		return nil
	})
	require.Equal(t, "cold", cold.Stats.Path)

	// The manifest stores the relative object key, which maps onto a file of the
	// local store at <dir>/data/<key>.
	keys := localManifestKeys(t, cfg.MySQL.DSN)
	require.NotEmpty(t, keys, "a sealed segment must be recorded in chunk_manifest")
	for _, key := range keys {
		require.False(t, strings.HasPrefix(key, "/"), "the local store key must be relative: %q", key)
		require.FileExists(t, filepath.Join(objDir, "data", filepath.FromSlash(key)))
	}

	// Shutdown must drain the buffer with the local store as well.
	shCtx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	require.NoError(t, app.Shutdown(shCtx))
	require.NoError(t, app.Wait())
	require.Eventually(t, func() bool {
		return pendingEntries(t, env, cfg.Buffer.Partitions, cfg.Buffer.Groups...) == 0
	}, 10*time.Second, 100*time.Millisecond, "buffer must have no pending entries after shutdown")
}

// localManifestKeys returns the s3_key of every committed log segment (kind 1,
// state 1 = COMMITTED, migrations/mysql/001_meta.sql).
func localManifestKeys(t *testing.T, dsn string) []string {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(t.Context(),
		"SELECT s3_key FROM chunk_manifest WHERE kind = 1 AND state = 1")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		require.NoError(t, rows.Scan(&key))
		keys = append(keys, key)
	}
	require.NoError(t, rows.Err())
	return keys
}
