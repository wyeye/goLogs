package chunker

// Regression tests of FIX 2: a per-process spool directory with an advisory
// lock instead of an age-based sweep of a shared directory.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// waitForSpoolDir waits until Run created the private spool directory of c.
func waitForSpoolDir(t *testing.T, c *Chunker) string {
	t.Helper()
	var dir string
	waitFor(t, "the private spool directory", func() bool {
		dir = c.spoolDirPath()
		return strings.HasPrefix(filepath.Base(dir), spoolDirPrefix)
	})
	return dir
}

// TestSpoolDirsArePrivateAndLiveOwnerSurvivesSweep pins the core of FIX 2: two
// chunkers share the same spool parent, the second one must not remove the live
// spool directory (and its pending file) of the first one.
func TestSpoolDirsArePrivateAndLiveOwnerSurvivesSweep(t *testing.T) {
	if !spoolLockSupported {
		t.Skip("the advisory spool lock is not available on this platform")
	}
	first := newTestEnv(t, 1, testStart)
	c1, stop1 := first.startNew(first.config())
	dir1 := waitForSpoolDir(t, c1)
	marker := filepath.Join(dir1, spoolFilePrefix+"live"+spoolFileSuffix)
	require.NoError(t, os.WriteFile(marker, []byte("live"), 0o600))

	second := newTestEnv(t, 1, testStart)
	cfg2 := second.config()
	cfg2.TempDir = first.dir // shared parent, as /tmp is on a host
	c2, stop2 := second.startNew(cfg2)
	dir2 := waitForSpoolDir(t, c2)

	require.NotEqual(t, dir1, dir2, "every chunker has its own spool directory")
	require.DirExists(t, dir1, "the live directory of the first chunker is kept")
	_, err := os.Stat(marker)
	require.NoError(t, err, "the live spool file of the first chunker is kept")

	require.ErrorIs(t, stop2(), context.Canceled)
	require.NoDirExists(t, dir2, "a clean shutdown removes the own spool directory")
	require.DirExists(t, dir1, "stopping the second chunker does not touch the first")

	require.ErrorIs(t, stop1(), context.Canceled)
	require.NoDirExists(t, dir1, "the first chunker removes its directory on shutdown")
}

// TestSweepRemovesSpoolDirOfDeadOwner pins that a directory whose advisory lock
// is free belongs to a dead owner and is removed (with its files) at Run start.
func TestSweepRemovesSpoolDirOfDeadOwner(t *testing.T) {
	if !spoolLockSupported {
		t.Skip("the advisory spool lock is not available on this platform")
	}
	env := newTestEnv(t, 1, testStart)
	dead, err := os.MkdirTemp(env.dir, spoolDirPrefix)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dead, spoolFilePrefix+"pending"+spoolFileSuffix), []byte("x"), 0o600))

	_, stop := env.startNew(env.config())
	waitFor(t, "the dead owner's spool directory to be swept", func() bool {
		_, err := os.Stat(dead)
		return os.IsNotExist(err)
	})
	require.ErrorIs(t, stop(), context.Canceled)
}

// TestShutdownRemovesPrivateSpoolDir pins that a clean Run removes its own spool
// directory, so a restarted process finds no orphan (the dead-owner sweep is
// only a safety net for crashes).
func TestShutdownRemovesPrivateSpoolDir(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, stop := env.startNew(env.config())
	dir := waitForSpoolDir(t, c)
	require.DirExists(t, dir)

	require.ErrorIs(t, stop(), context.Canceled)
	require.NoDirExists(t, dir)
}

// TestSpoolFilesLiveInPrivateDir pins that segment encode spools into the private
// directory (and not as a loose file in the shared parent).
func TestSpoolFilesLiveInPrivateDir(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	manifest := &flakyManifest{ChunkManifestRepository: env.realMan, failing: true}
	env.man = manifest
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 // seal right away so the commit (and its spool file) happens
	cfg.UploadRetries = 1
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-spool-dir", recv, mkLog(1, "svc-spool-dir", recv, recv))

	c, stop := env.startNew(cfg)
	dir := waitForSpoolDir(t, c)
	waitFor(t, "the pending builder's spool file", func() bool {
		files, err := filepath.Glob(filepath.Join(dir, spoolFilePrefix+"*"+spoolFileSuffix))
		return err == nil && len(files) > 0
	})
	require.Empty(t, spoolFiles(t, env.dir),
		"segment files are not written loosely into the shared parent")

	manifest.setFailing(false)
	env.flushUntilQuiet(c, 10*time.Second)
	require.ErrorIs(t, stop(), context.Canceled)
	require.NoDirExists(t, dir)
}
