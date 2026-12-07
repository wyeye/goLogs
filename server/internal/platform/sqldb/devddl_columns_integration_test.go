package sqldb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/dbtest"
)

// TestEnsureStaticColumns proves that a database created from an older revision
// of the static DDL (before chunk_manifest.footer_len existed) is upgraded in
// place by ApplyStaticDDL, without an ALTER migration file. It runs on the
// dialect selected by GOLOG_TEST_DB_DRIVER (MySQL by default, PostgreSQL with
// "postgres").
func TestEnsureStaticColumns(t *testing.T) {
	// The shared integration_test.go database belongs to another fixture and
	// must not be dropped here.
	database := dbtest.New(t, "perfb_ddl")
	db, err := Open(context.Background(), Config{
		DSN: database.DSN, Dialect: database.Driver, MaxOpenConns: 4, MaxIdleConns: 2,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()

	existsSQL := db.Dialect.ColumnExistsSQL()
	hasColumn := func() bool {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, existsSQL, "chunk_manifest", "footer_len").Scan(&n))
		return n > 0
	}

	require.NoError(t, ApplyStaticDDL(ctx, db))
	require.True(t, hasColumn(), "the fresh DDL must create chunk_manifest.footer_len")
	require.NoError(t, EnsureStaticColumns(ctx, db), "the upgrade must be idempotent")

	// Simulate a dev database created from the previous DDL revision.
	_, err = db.ExecContext(ctx, "ALTER TABLE "+db.Dialect.QuoteIdent("chunk_manifest")+
		" DROP COLUMN "+db.Dialect.QuoteIdent("footer_len"))
	require.NoError(t, err)
	require.False(t, hasColumn())

	require.NoError(t, ApplyStaticDDL(ctx, db), "ApplyStaticDDL must upgrade an existing database in place")
	require.True(t, hasColumn())
	require.NoError(t, ApplyStaticDDL(ctx, db), "the upgrade must stay idempotent")
}
