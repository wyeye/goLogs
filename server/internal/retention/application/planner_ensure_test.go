package application

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeCreator is a DayTableCreator that "creates" tables in a fakeDayDB.
type fakeCreator struct {
	mu    sync.Mutex
	db    *fakeDayDB
	err   error // returned after (partially) creating, like a failing DDL batch
	only  int   // create only this many days before failing; <0 = all
	calls [][]time.Time
}

func (c *fakeCreator) EnsureDayTables(_ context.Context, days []time.Time, _ *time.Location) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, append([]time.Time(nil), days...))
	for i, d := range days {
		if c.only >= 0 && i >= c.only {
			break
		}
		suffix := d.Format("20060102")
		c.db.mu.Lock()
		c.db.exists["log_hot_"+suffix] = true
		c.db.exists["span_hot_"+suffix] = true
		c.db.mu.Unlock()
	}
	return c.err
}

func (c *fakeCreator) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

func newEnsurePlanner(t *testing.T, db *fakeDayDB, c DayTableCreator) *TablePlanner {
	t.Helper()
	cfg := TablePlannerConfig{
		DB:            db,
		Location:      time.UTC,
		LookaheadDays: 2,
		Clock:         kernel.NewFakeClock(time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC)),
	}
	if c != nil { // keep the interface nil when no creator is wanted
		cfg.Creator = c
	}
	p, err := NewTablePlanner(cfg)
	require.NoError(t, err)
	return p
}

func TestEnsureTablesCreatesOnlyMissingDays(t *testing.T) {
	ctx := context.Background()
	// 01-20 is complete, 01-21 lacks span, 01-22 lacks both.
	db := newFakeDayDB("log_hot_20250120", "span_hot_20250120", "log_hot_20250121")
	cr := &fakeCreator{db: db, only: -1}
	p := newEnsurePlanner(t, db, cr)
	require.True(t, p.HasCreator())

	now := time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC)
	still, err := p.EnsureTables(ctx, now, 2, time.UTC)
	require.NoError(t, err)
	require.Empty(t, still)
	require.Equal(t, 1, cr.callCount())
	require.Equal(t, []time.Time{
		time.Date(2025, 1, 21, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 22, 0, 0, 0, 0, time.UTC),
	}, cr.calls[0], "the complete day must not be sent to the creator")

	// Nothing missing => the creator (a DDL connection) is not even asked.
	still, err = p.EnsureTables(ctx, now, 2, time.UTC)
	require.NoError(t, err)
	require.Empty(t, still)
	require.Equal(t, 1, cr.callCount())
}

func TestEnsureTablesWithoutCreatorIsReadOnly(t *testing.T) {
	db := newFakeDayDB()
	p := newEnsurePlanner(t, db, nil)
	require.False(t, p.HasCreator())
	still, err := p.EnsureTables(context.Background(), time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC), 1, time.UTC)
	require.NoError(t, err)
	require.Len(t, still, 4)
}

func TestEnsureTablesCreatorFailureIsSoft(t *testing.T) {
	db := newFakeDayDB()
	cr := &fakeCreator{db: db, only: 1, err: errors.New("ddl account: access denied")}
	p := newEnsurePlanner(t, db, cr)
	still, err := p.EnsureTables(context.Background(), time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC), 2, time.UTC)
	require.NoError(t, err, "a failing DDL account must not fail the check")
	require.Equal(t, []string{"log_hot_20250121", "span_hot_20250121", "log_hot_20250122", "span_hot_20250122"}, still,
		"the first day was created before the failure; the rest is reported as missing")
}

// TestEnsureTablesRaceWithAnotherNode: the creator fails ("table exists" from a
// concurrent node), but the tables are there on re-check, so nothing is missing.
func TestEnsureTablesRaceWithAnotherNode(t *testing.T) {
	db := newFakeDayDB()
	cr := &fakeCreator{db: db, only: -1, err: errors.New("Error 1050: table already exists")}
	p := newEnsurePlanner(t, db, cr)
	still, err := p.EnsureTables(context.Background(), time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC), 2, time.UTC)
	require.NoError(t, err)
	require.Empty(t, still)
}

func TestEnsureTablesCheckError(t *testing.T) {
	db := newFakeDayDB()
	db.err = errors.New("db down")
	cr := &fakeCreator{db: db, only: -1}
	p := newEnsurePlanner(t, db, cr)
	_, err := p.EnsureTables(context.Background(), time.Now(), 2, time.UTC)
	require.Error(t, err)
	require.Zero(t, cr.callCount(), "without knowing what is missing nothing may be created")
}

// TestCheckOnceNeverCreates: /readyz calls CheckOnce on every probe; it must
// stay read-only even when a creator is configured.
func TestCheckOnceNeverCreates(t *testing.T) {
	db := newFakeDayDB()
	cr := &fakeCreator{db: db, only: -1}
	p := newEnsurePlanner(t, db, cr)
	missing, err := p.CheckOnce(context.Background())
	require.NoError(t, err)
	require.Len(t, missing, 6)
	require.Zero(t, cr.callCount())
}

// TestWatchCreatesThenReports: Watch's first round creates the tables and
// publishes the (now empty) missing set.
func TestWatchCreatesThenReports(t *testing.T) {
	db := newFakeDayDB()
	cr := &fakeCreator{db: db, only: -1}
	var mu sync.Mutex
	var reported []int
	p, err := NewTablePlanner(TablePlannerConfig{
		DB: db, Creator: cr, Location: time.UTC, LookaheadDays: 2, WatchInterval: time.Hour,
		Clock: kernel.NewFakeClock(time.Date(2025, 1, 20, 8, 0, 0, 0, time.UTC)),
		OnMissing: func(n int, _ []string) {
			mu.Lock()
			reported = append(reported, n)
			mu.Unlock()
		},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Watch(ctx); close(done) }()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(reported) > 0
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 0, reported[0], "the gauge must report the state after creation")
	require.Equal(t, 1, cr.callCount())
}
