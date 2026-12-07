package sqldb

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// ddlColumnsDBName is this worker's isolated database for the dev-DDL upgrade
// test (PERF-COMMON.md: integration names use the task id). The shared
// integration_test.go database belongs to another task id and must not be
// dropped here.
const ddlColumnsDBName = "golog_test_perfb_ddl"

// TestEnsureStaticColumns proves that a database created from an older revision
// of the static DDL (before chunk_manifest.footer_len existed) is upgraded in
// place by ApplyStaticDDL, without an ALTER migration file.
func TestEnsureStaticColumns(t *testing.T) {
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	adminCfg.DBName = ""
	adminCfg.MultiStatements = true
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+ddlColumnsDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+ddlColumnsDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a2, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr != nil {
			return
		}
		defer func() { _ = a2.Close() }()
		_, _ = a2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+ddlColumnsDBName)
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = ddlColumnsDBName
	db, err := Open(context.Background(), Config{DSN: userCfg.FormatDSN(), Dialect: "mysql", MaxOpenConns: 4, MaxIdleConns: 2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	hasColumn := func() bool {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, columnExistsSQL, "chunk_manifest", "footer_len").Scan(&n))
		return n > 0
	}

	require.NoError(t, ApplyStaticDDL(ctx, db))
	require.True(t, hasColumn(), "the fresh DDL must create chunk_manifest.footer_len")
	require.NoError(t, EnsureStaticColumns(ctx, db), "the upgrade must be idempotent")

	// Simulate a dev database created from the previous DDL revision.
	_, err = db.ExecContext(ctx, "ALTER TABLE chunk_manifest DROP COLUMN footer_len")
	require.NoError(t, err)
	require.False(t, hasColumn())

	require.NoError(t, ApplyStaticDDL(ctx, db), "ApplyStaticDDL must upgrade an existing database in place")
	require.True(t, hasColumn())
	require.NoError(t, ApplyStaticDDL(ctx, db), "the upgrade must stay idempotent")
}
