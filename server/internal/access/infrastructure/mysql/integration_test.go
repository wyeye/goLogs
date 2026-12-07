package mysql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	accessmysql "github.com/wyeye/goLogs/server/internal/access/infrastructure/mysql"
	accesshttp "github.com/wyeye/goLogs/server/internal/access/interfaces/http"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testDBName is this worker's isolated database (COMMON.md §3).
const testDBName = "golog_test_ux"

var testClockStart = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

// seqIDs is a deterministic kernel.IDGenerator.
type seqIDs struct {
	mu sync.Mutex
	n  int64
}

func (g *seqIDs) Next(time.Time) kernel.RecordID {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return kernel.RecordID(1_000_000 + g.n)
}

// testEnv is one isolated MySQL database with the Access stack wired together.
type testEnv struct {
	db    *sqldb.DB
	store *accessmysql.Store
	clock *kernel.FakeClock
	ids   *seqIDs
	svc   *application.Service
	auth  *application.Authenticator
	rules *application.RuleSource
}

// newTestEnv creates golog_test_t8a, applies the static DDL and drops the database
// when the test ends. It skips when GOLOG_TEST_MYSQL_ROOT_DSN is not set, so
// "go test ./..." works without infrastructure.
func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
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
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+testDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+testDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)

	// Registered first, so it runs after the pool is closed (cleanup is LIFO).
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+testDBName)
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = testDBName
	db, err := sqldb.Open(context.Background(), sqldb.Config{DSN: userCfg.FormatDSN(), Dialect: "mysql", MaxOpenConns: 8, MaxIdleConns: 4})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, testDBName, db.Schema())
	require.NoError(t, sqldb.ApplyStaticDDL(context.Background(), db))

	store, err := accessmysql.New(db)
	require.NoError(t, err)

	clock := kernel.NewFakeClock(testClockStart)
	ids := &seqIDs{}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{Repository: store, Clock: clock})
	require.NoError(t, err)
	rules, err := application.NewRuleSource(application.RuleSourceConfig{Repository: store, Clock: clock})
	require.NoError(t, err)
	svc, err := application.NewService(application.ServiceConfig{
		Applications: store,
		Rules:        store,
		Clock:        clock,
		IDs:          ids,
		Invalidators: []application.Invalidator{auth, rules},
	})
	require.NoError(t, err)
	require.NotNil(t, store.DB())
	return &testEnv{db: db, store: store, clock: clock, ids: ids, svc: svc, auth: auth, rules: rules}
}

func int64Ptr(v int64) *int64 { return &v }
func intPtr(v int) *int       { return &v }

func (e *testEnv) nowUS() int64 { return e.clock.Now().UnixMicro() }

func closeBody(t *testing.T, rc io.Closer) {
	t.Helper()
	require.NoError(t, rc.Close())
}

func TestRepositoryApplicationContract(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := env.nowUS()

	app, err := domain.NewApplication(5001, "acme-mall", "first", 0, int64Ptr(1<<30), nil, now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, app))

	got, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, app, got)
	require.Empty(t, got.Keys)

	byName, err := env.store.GetByName(ctx, "acme-mall")
	require.NoError(t, err)
	require.Equal(t, app.ID, byName.ID)

	_, err = env.store.GetByID(ctx, 9999)
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = env.store.GetByName(ctx, "nope")
	require.ErrorIs(t, err, domain.ErrNotFound)

	// Duplicate name and duplicate id conflicts.
	dupName, err := domain.NewApplication(5002, "acme-mall", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.ErrorIs(t, env.store.Create(ctx, dupName), domain.ErrConflict)
	dupID, err := domain.NewApplication(5001, "other", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.ErrorIs(t, env.store.Create(ctx, dupID), domain.ErrConflict)

	// List: ordered by id, paginated.
	for i, name := range []string{"app-b", "app-c"} {
		a, err := domain.NewApplication(int64(5002+i), name, "", 0, nil, nil, now)
		require.NoError(t, err)
		require.NoError(t, env.store.Create(ctx, a))
	}
	all, err := env.store.List(ctx, domain.ListOptions{})
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, int64(5001), all[0].ID)
	require.Equal(t, int64(5003), all[2].ID)

	page, err := env.store.List(ctx, domain.ListOptions{Limit: 1, Offset: 1})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, int64(5002), page[0].ID)

	tail, err := env.store.List(ctx, domain.ListOptions{Offset: 2})
	require.NoError(t, err)
	require.Len(t, tail, 1)
	require.Equal(t, int64(5003), tail[0].ID)

	empty, err := env.store.List(ctx, domain.ListOptions{Offset: 99})
	require.NoError(t, err)
	require.Empty(t, empty)

	// Update: status, quotas, description, name.
	env.clock.Advance(2 * time.Second)
	upd, err := env.store.GetByID(ctx, 5001)
	require.NoError(t, err)
	require.NoError(t, upd.ChangeQuota(nil, int64Ptr(4096), env.nowUS()))
	require.NoError(t, upd.SetStatus(domain.StatusDisabled, env.nowUS()))
	require.NoError(t, upd.ChangeDescription("second", env.nowUS()))
	require.NoError(t, upd.Rename("acme-mall-renamed", env.nowUS()))
	require.NoError(t, env.store.Update(ctx, upd))

	reloaded, err := env.store.GetByID(ctx, 5001)
	require.NoError(t, err)
	require.Equal(t, "acme-mall-renamed", reloaded.Name)
	require.Equal(t, "second", reloaded.Description)
	require.Equal(t, domain.StatusDisabled, reloaded.Status)
	require.Nil(t, reloaded.QuotaDailyBytes)
	require.Equal(t, int64(4096), *reloaded.RateLimitBps)
	require.Equal(t, env.nowUS(), reloaded.UpdatedUS)

	// Updating a missing app is not found.
	missing, err := domain.NewApplication(9998, "ghost", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.ErrorIs(t, env.store.Update(ctx, missing), domain.ErrNotFound)

	// Renaming onto an existing name is a conflict.
	toB := "app-b"
	require.NoError(t, reloaded.Rename(toB, env.nowUS()))
	require.ErrorIs(t, env.store.Update(ctx, reloaded), domain.ErrConflict)
}

func TestRepositoryKeyContract(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := env.nowUS()

	app, err := domain.NewApplication(6001, "acme", "", 0, int64Ptr(42), int64Ptr(7), now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, app))

	plaintext, prefix, hash := domain.GenerateAPIKey("prod")
	require.Equal(t, domain.HashAPIKey(plaintext), hash)
	expires := now + 3600*1_000_000
	key, err := app.IssueKey(now, 7001, prefix, hash, &expires)
	require.NoError(t, err)
	require.NoError(t, env.store.AddKey(ctx, app.ID, key))

	loaded, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, loaded.Keys, 1)
	require.Equal(t, key.ID, loaded.Keys[0].ID)
	require.Equal(t, prefix, loaded.Keys[0].Prefix)
	require.Equal(t, hash, loaded.Keys[0].Hash)
	require.Equal(t, domain.KeyActive, loaded.Keys[0].Status)
	require.Equal(t, expires, *loaded.Keys[0].ExpiresUS)
	require.Nil(t, loaded.Keys[0].RevokedUS)

	found, foundApp, err := env.store.FindKeyByHash(ctx, hash)
	require.NoError(t, err)
	require.Equal(t, key.ID, found.ID)
	require.Empty(t, foundApp.Keys)
	require.Equal(t, app.ID, foundApp.ID)
	require.Equal(t, int64(42), *foundApp.QuotaDailyBytes)
	require.Equal(t, int64(7), *foundApp.RateLimitBps)

	_, _, err = env.store.FindKeyByHash(ctx, domain.HashAPIKey("nope"))
	require.ErrorIs(t, err, domain.ErrNotFound)

	// Duplicate hash conflict (across apps).
	other, err := domain.NewApplication(6002, "other", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, other))
	dup := key
	dup.ID = 7002
	require.ErrorIs(t, env.store.AddKey(ctx, other.ID, dup), domain.ErrConflict)

	// Another distinct key of the same app.
	_, prefix2, hash2 := domain.GenerateAPIKey("test")
	key2, err := app.IssueKey(now, 7003, prefix2, hash2, nil)
	require.NoError(t, err)
	require.NoError(t, env.store.AddKey(ctx, app.ID, key2))
	loaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, loaded.Keys, 2)
	require.Equal(t, int64(7001), loaded.Keys[0].ID)
	require.Equal(t, int64(7003), loaded.Keys[1].ID)

	// Revoke: idempotency and ownership.
	revokedAt := now + 5
	require.NoError(t, env.store.RevokeKey(ctx, app.ID, key.ID, revokedAt))
	loaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, domain.KeyRevoked, loaded.Keys[0].Status)
	require.Equal(t, revokedAt, *loaded.Keys[0].RevokedUS)
	require.ErrorIs(t, env.store.RevokeKey(ctx, app.ID, key.ID, revokedAt+1), domain.ErrKeyRevoked)
	require.ErrorIs(t, env.store.RevokeKey(ctx, app.ID, 123456, revokedAt), domain.ErrKeyNotFound)
	require.ErrorIs(t, env.store.RevokeKey(ctx, other.ID, key2.ID, revokedAt), domain.ErrKeyNotFound)

	// Nil context is rejected before touching the database.
	fresh, err := domain.NewApplication(6003, "fresh", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.Error(t, env.store.Create(nil, fresh)) //nolint:staticcheck // deliberately testing the guard
}

// TestRepositoryTouchKeys covers the last_used_us batch update: it raises the
// stored value, never lowers a newer one, ignores unknown key ids and is
// visible through GetByID (the key list of the admin API).
func TestRepositoryTouchKeys(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := env.nowUS()

	app, err := domain.NewApplication(6501, "touch-app", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, app))

	_, prefix, hash := domain.GenerateAPIKey("prod")
	key, err := app.IssueKey(now, 7501, prefix, hash, nil)
	require.NoError(t, err)
	require.NoError(t, env.store.AddKey(ctx, app.ID, key))

	loaded, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Nil(t, loaded.Keys[0].LastUsedUS, "a fresh key has never been used")

	first := now + 10
	require.NoError(t, env.store.TouchKeys(ctx, map[int64]int64{key.ID: first, 999999: first}))
	loaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.NotNil(t, loaded.Keys[0].LastUsedUS)
	require.Equal(t, first, *loaded.Keys[0].LastUsedUS)

	// An older flush (a delayed batch) must not move the timestamp backwards.
	require.NoError(t, env.store.TouchKeys(ctx, map[int64]int64{key.ID: now + 5}))
	loaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, first, *loaded.Keys[0].LastUsedUS)

	// A newer time wins, and an empty batch is a no-op.
	require.NoError(t, env.store.TouchKeys(ctx, map[int64]int64{key.ID: now + 20}))
	require.NoError(t, env.store.TouchKeys(ctx, nil))
	loaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, now+20, *loaded.Keys[0].LastUsedUS)

	// FindKeyByHash carries last_used_us too (the authenticator cache path).
	found, _, err := env.store.FindKeyByHash(ctx, hash)
	require.NoError(t, err)
	require.NotNil(t, found.LastUsedUS)
	require.Equal(t, now+20, *found.LastUsedUS)
}

// TestIssueKeyConcurrentMaxActiveKeys is the TOCTOU regression test for the
// repository: concurrent POST /apps/{id}/keys must still stop at MaxActiveKeys.
func TestIssueKeyConcurrentMaxActiveKeys(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	app, err := env.svc.RegisterApplication(ctx, application.RegisterApplicationInput{Name: "key-race"})
	require.NoError(t, err)

	const attempts = domain.MaxActiveKeys + 10
	start := make(chan struct{})
	errs := make(chan error, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, err := env.svc.IssueKey(ctx, app.ID, "prod", nil)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	issued, tooMany := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			issued++
		case errors.Is(err, domain.ErrTooManyKeys):
			tooMany++
		default:
			t.Fatalf("unexpected concurrent IssueKey error: %v", err)
		}
	}
	require.Equal(t, domain.MaxActiveKeys, issued)
	require.Equal(t, attempts-domain.MaxActiveKeys, tooMany)

	stored, err := env.svc.GetApplication(ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, stored.Keys, domain.MaxActiveKeys)
}

func TestRepositoryRulesContract(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := env.nowUS()

	rulesA := []domain.SamplingRule{
		{ID: 9001, AppID: 8001, Service: "search", Priority: 10, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelWarn,
			Action: domain.SamplingSample, RatioPPM: intPtr(100_000), Enabled: true, CreatedUS: now, UpdatedUS: now},
		{ID: 9002, AppID: 8001, Service: "", Priority: 10, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingDrop, Enabled: false, CreatedUS: now, UpdatedUS: now},
		{ID: 9003, AppID: 8001, Service: "", Priority: 20, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelFatal,
			Action: domain.SamplingKeep, Enabled: true, CreatedUS: now, UpdatedUS: now},
	}
	require.NoError(t, env.store.ReplaceAll(ctx, 8001, rulesA))

	got, err := env.store.ListByApp(ctx, 8001)
	require.NoError(t, err)
	require.Len(t, got, 3)
	// ORDER BY priority, service: (10,""), (10,"search"), (20,"").
	require.Equal(t, int64(9002), got[0].ID)
	require.Equal(t, false, got[0].Enabled)
	require.Equal(t, int64(9001), got[1].ID)
	require.Equal(t, 100_000, *got[1].RatioPPM)
	require.Equal(t, domain.SamplingSample, got[1].Action)
	require.Equal(t, kernel.LevelWarn, got[1].LevelMax)
	require.Equal(t, int64(9003), got[2].ID)

	// Other applications are independent.
	empty, err := env.store.ListByApp(ctx, 8002)
	require.NoError(t, err)
	require.Empty(t, empty)

	rulesB := []domain.SamplingRule{
		{ID: 9101, AppID: 8002, Service: "", Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingKeep, Enabled: true, CreatedUS: now, UpdatedUS: now},
	}
	require.NoError(t, env.store.ReplaceAll(ctx, 8002, rulesB))

	// Replace-all and clearing.
	rulesA2 := []domain.SamplingRule{
		{ID: 9004, AppID: 8001, Service: "", Priority: 5, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingKeep, Enabled: true, CreatedUS: now, UpdatedUS: now},
	}
	require.NoError(t, env.store.ReplaceAll(ctx, 8001, rulesA2))
	got, err = env.store.ListByApp(ctx, 8001)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(9004), got[0].ID)

	// Atomicity: a duplicate (service, priority) aborts the whole replacement and
	// leaves the previous rule set in place.
	bad := []domain.SamplingRule{
		{ID: 9010, AppID: 8001, Service: "", Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingKeep, Enabled: true, CreatedUS: now, UpdatedUS: now},
		{ID: 9011, AppID: 8001, Service: "", Priority: 1, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelWarn,
			Action: domain.SamplingKeep, Enabled: true, CreatedUS: now, UpdatedUS: now},
	}
	require.ErrorIs(t, env.store.ReplaceAll(ctx, 8001, bad), domain.ErrConflict)
	got, err = env.store.ListByApp(ctx, 8001)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(9004), got[0].ID, "failed replacement must roll back the delete")

	require.NoError(t, env.store.ReplaceAll(ctx, 8001, nil))
	got, err = env.store.ListByApp(ctx, 8001)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestAuthenticatorAndRuleSourceWithRealRepository(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	app, err := env.svc.RegisterApplication(ctx, application.RegisterApplicationInput{
		Name:       "acme",
		DailyBytes: int64Ptr(1 << 20),
		RateBps:    int64Ptr(1 << 10),
	})
	require.NoError(t, err)

	key, plaintext, err := env.svc.IssueKey(ctx, app.ID, "prod", nil)
	require.NoError(t, err)

	id, err := env.auth.Authenticate(ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, app.ID, id.AppID)
	require.Equal(t, "acme", id.AppName)
	require.Equal(t, int64(1<<20), *id.QuotaDailyBytes)
	require.Equal(t, int64(1<<10), *id.RateLimitBps)

	// Unknown key.
	_, err = env.auth.Authenticate(ctx, "gl_prod_unknown0000000000000000000000000")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)

	// Revocation is visible immediately (same node invalidation).
	require.NoError(t, env.svc.RevokeKey(ctx, app.ID, key.ID))
	_, err = env.auth.Authenticate(ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)

	// Disabling the application yields ErrAppDisabled; enabling restores access
	// for a fresh key.
	status := domain.StatusDisabled
	_, err = env.svc.UpdateApplication(ctx, app.ID, application.UpdateApplicationInput{Status: &status})
	require.NoError(t, err)
	_, plaintext2, err := env.svc.IssueKey(ctx, app.ID, "dev", nil)
	require.NoError(t, err)
	_, err = env.auth.Authenticate(ctx, plaintext2)
	require.ErrorIs(t, err, ingestiondomain.ErrAppDisabled)

	status = domain.StatusActive
	_, err = env.svc.UpdateApplication(ctx, app.ID, application.UpdateApplicationInput{Status: &status})
	require.NoError(t, err)
	_, err = env.auth.Authenticate(ctx, plaintext2)
	require.NoError(t, err)

	// Expiry: a key that expires stops authenticating although the positive
	// cache entry would still be alive.
	expires := env.nowUS() + 60*1_000_000
	_, plaintext3, err := env.svc.IssueKey(ctx, app.ID, "prod", &expires)
	require.NoError(t, err)
	_, err = env.auth.Authenticate(ctx, plaintext3)
	require.NoError(t, err)
	env.clock.Advance(61 * time.Second)
	_, err = env.auth.Authenticate(ctx, plaintext3)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)

	// Sampling rules: enabled only, priority ascending, mapped to ingestion.
	in := []domain.SamplingRule{
		{Service: "search", Priority: 20, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelWarn,
			Action: domain.SamplingSample, RatioPPM: intPtr(500_000), Enabled: true},
		{Service: "", Priority: 10, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingDrop, Enabled: true},
		{Service: "", Priority: 5, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingKeep, Enabled: false},
	}
	_, err = env.svc.SetSamplingRules(ctx, app.ID, in)
	require.NoError(t, err)
	rules, err := env.rules.Rules(ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	require.Equal(t, 10, rules[0].Priority)
	require.Equal(t, ingestiondomain.SamplingDrop, rules[0].Action)
	require.Equal(t, 20, rules[1].Priority)
	require.Equal(t, ingestiondomain.SamplingSample, rules[1].Action)
	require.Equal(t, 500_000, rules[1].RatioPPM)

	// A later admin mutation is visible immediately.
	_, err = env.svc.SetSamplingRules(ctx, app.ID, nil)
	require.NoError(t, err)
	rules, err = env.rules.Rules(ctx, app.ID)
	require.NoError(t, err)
	require.Empty(t, rules)

	// Repositories enforce name conflicts end to end.
	_, err = env.svc.RegisterApplication(ctx, application.RegisterApplicationInput{Name: "acme"})
	require.ErrorIs(t, err, application.ErrConflict)
}

func TestHTTPServiceMySQLEndToEnd(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	mux := http.NewServeMux()
	accesshttp.Routes(mux, env.svc, accesshttp.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	do := func(t *testing.T, method, path, body string) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, srv.URL+path, rdr)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer closeBody(t, resp.Body)
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, data
	}

	// Create an application, its quota in bytes.
	status, data := do(t, http.MethodPost, "/api/v1/apps",
		`{"name":"acme-e2e","quota":{"daily_bytes":1048576,"rate_bps":2048}}`)
	require.Equal(t, http.StatusCreated, status, string(data))
	var created struct {
		ID    string `json:"id"`
		Quota struct {
			DailyBytes *int64 `json:"daily_bytes"`
			RateBps    *int64 `json:"rate_bps"`
		} `json:"quota"`
	}
	require.NoError(t, json.Unmarshal(data, &created))
	appID, err := strconv.ParseInt(created.ID, 10, 64)
	require.NoError(t, err)
	require.Equal(t, int64(1048576), *created.Quota.DailyBytes)

	// The row is really in MySQL.
	app, err := env.store.GetByID(ctx, appID)
	require.NoError(t, err)
	require.Equal(t, "acme-e2e", app.Name)
	require.Equal(t, int64(1048576), *app.QuotaDailyBytes)

	// Issue a key; the plaintext is returned once and only the hash is stored.
	status, data = do(t, http.MethodPost, "/api/v1/apps/"+created.ID+"/keys", "")
	require.Equal(t, http.StatusCreated, status, string(data))
	var keyResp struct {
		Key struct {
			ID     string `json:"id"`
			Prefix string `json:"prefix"`
		} `json:"key"`
		Plaintext string `json:"plaintext"`
	}
	require.NoError(t, json.Unmarshal(data, &keyResp))
	require.True(t, strings.HasPrefix(keyResp.Plaintext, "gl_prod_"))
	require.Equal(t, keyResp.Plaintext[:12], keyResp.Key.Prefix)

	storedKey, storedApp, err := env.store.FindKeyByHash(ctx, domain.HashAPIKey(keyResp.Plaintext))
	require.NoError(t, err)
	require.Equal(t, storedKey.ID, mustParseID(t, keyResp.Key.ID))
	require.Equal(t, appID, storedApp.ID)

	// The key authenticates against the real repository.
	identity, err := env.auth.Authenticate(ctx, keyResp.Plaintext)
	require.NoError(t, err)
	require.Equal(t, appID, identity.AppID)

	// Put sampling rules and read them back through the API and the DB.
	status, data = do(t, http.MethodPut, "/api/v1/apps/"+created.ID+"/sampling-rules",
		`{"rules":[{"priority":10,"service":"search-svc","level_range":{"min":"DEBUG","max":"WARN"},"action":"SAMPLE","ratio_ppm":100000},{"priority":20,"level_range":{"min":"DEBUG","max":"INFO"},"action":"DROP"}]}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"action":"SAMPLE"`)

	rules, err := env.store.ListByApp(ctx, appID)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	require.Equal(t, 100_000, *rules[0].RatioPPM)
	require.Equal(t, domain.SamplingSample, rules[0].Action)

	// PATCH disables the application; authentication now fails with a 403 reason.
	status, data = do(t, http.MethodPatch, "/api/v1/apps/"+created.ID, `{"status":"DISABLED"}`)
	require.Equal(t, http.StatusOK, status, string(data))
	_, err = env.auth.Authenticate(ctx, keyResp.Plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrAppDisabled)

	// Revoke the key over HTTP.
	status, data = do(t, http.MethodDelete, "/api/v1/apps/"+created.ID+"/keys/"+keyResp.Key.ID, "")
	require.Equal(t, http.StatusNoContent, status, string(data))
	app, err = env.store.GetByID(ctx, appID)
	require.NoError(t, err)
	require.Len(t, app.Keys, 1)
	require.Equal(t, domain.KeyRevoked, app.Keys[0].Status)

	status, data = do(t, http.MethodGet, "/api/v1/apps/"+created.ID, "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"status":"REVOKED"`)
	require.Contains(t, string(data), `"status":"DISABLED"`)

	// Unknown app still maps to the NOT_FOUND envelope.
	status, data = do(t, http.MethodGet, "/api/v1/apps/999999", "")
	require.Equal(t, http.StatusNotFound, status, string(data))
	require.Contains(t, string(data), `"code":"NOT_FOUND"`)
}

func mustParseID(t *testing.T, s string) int64 {
	t.Helper()
	v, err := strconv.ParseInt(s, 10, 64)
	require.NoError(t, err)
	return v
}

// TestRepositoryUpdateIfUnchanged covers the optimistic-concurrency contract of
// the MySQL repository: the guarded UPDATE only lands while updated_us matches,
// a stale expectation is a conflict, a no-op update is not, and a missing row is
// not found.
func TestRepositoryUpdateIfUnchanged(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := env.nowUS()

	app, err := domain.NewApplication(7101, "optimistic", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, app))

	// Matching updated_us: the guarded update lands.
	env.clock.Advance(time.Second)
	upd, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	expected := upd.UpdatedUS
	upd.Disable(env.nowUS())
	require.NoError(t, env.store.UpdateIfUnchanged(ctx, upd, expected))
	reloaded, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusDisabled, reloaded.Status)
	require.Equal(t, env.nowUS(), reloaded.UpdatedUS)

	// An unchanged row with a matching updated_us is a success, not a conflict:
	// MySQL reports 0 affected rows for a row whose values did not change.
	require.NoError(t, env.store.UpdateIfUnchanged(ctx, reloaded, reloaded.UpdatedUS))

	// A concurrent update that committed first makes the stale write a conflict.
	stale, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	staleExpected := stale.UpdatedUS
	env.clock.Advance(time.Second)
	concurrent, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.NoError(t, concurrent.ChangeDescription("other admin", env.nowUS()))
	require.NoError(t, env.store.Update(ctx, concurrent))

	stale.Enable(env.nowUS())
	err = env.store.UpdateIfUnchanged(ctx, stale, staleExpected)
	require.ErrorIs(t, err, domain.ErrConflict)
	require.Contains(t, err.Error(), "concurrently")

	// The concurrent writer's row is untouched.
	current, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, "other admin", current.Description)
	require.Equal(t, domain.StatusDisabled, current.Status)
	require.Equal(t, concurrent.UpdatedUS, current.UpdatedUS)

	// A retry on fresh state succeeds.
	env.clock.Advance(time.Second)
	retry, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	retryExpected := retry.UpdatedUS
	retry.Enable(env.nowUS())
	require.NoError(t, env.store.UpdateIfUnchanged(ctx, retry, retryExpected))
	reloaded, err = env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusActive, reloaded.Status)

	// Missing row -> not found.
	missing, err := domain.NewApplication(7199, "ghost", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.ErrorIs(t, env.store.UpdateIfUnchanged(ctx, missing, now), domain.ErrNotFound)

	// A unique-name violation is still a conflict.
	other, err := domain.NewApplication(7102, "taken", "", 0, nil, nil, now)
	require.NoError(t, err)
	require.NoError(t, env.store.Create(ctx, other))
	env.clock.Advance(time.Second)
	renaming, err := env.store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	renamingExpected := renaming.UpdatedUS
	require.NoError(t, renaming.Rename("taken", env.nowUS()))
	err = env.store.UpdateIfUnchanged(ctx, renaming, renamingExpected)
	require.ErrorIs(t, err, domain.ErrConflict)
	require.Contains(t, err.Error(), "already exists")
}
