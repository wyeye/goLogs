package chunker

import (
	"fmt"
	"os"
	"time"
)

// Spool layout: every Chunker process creates its own private directory below
// cfg.TempDir and holds an advisory lock on <dir>/lock for its lifetime, so a
// second process sharing the same parent (/tmp) can tell a live spool directory
// from the one of a crashed predecessor instead of deleting it by age.
const (
	// spoolDirPrefix is the name prefix of a per-process spool directory;
	// os.MkdirTemp appends the random suffix.
	spoolDirPrefix = "golog-spool-"
	// spoolLockFile is the advisory lock file inside a spool directory.
	spoolLockFile = "lock"
	// staleSpoolDirAge is the age after which the !unix fallback (which has no
	// advisory lock) considers a spool directory abandoned.
	staleSpoolDirAge = 24 * time.Hour
)

// spoolLockSupported reports whether this platform can tell a live spool owner
// from a dead one by an advisory lock (see spool_unix.go / spool_other.go).
const spoolLockSupported = isSpoolLockSupported

// openSpoolDir creates the private spool directory of this process under
// cfg.TempDir and takes its advisory lock. It must be called once at Run start;
// closeSpoolDir removes the directory again.
func (c *Chunker) openSpoolDir() error {
	dir, err := os.MkdirTemp(c.cfg.TempDir, spoolDirPrefix)
	if err != nil {
		return fmt.Errorf("chunker: create spool directory in %q: %w", c.cfg.TempDir, err)
	}
	unlock, err := lockSpoolDir(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return fmt.Errorf("chunker: lock spool directory %q: %w", dir, err)
	}
	c.spoolMu.Lock()
	c.spoolDir = dir
	c.spoolUnlock = unlock
	c.spoolMu.Unlock()
	c.log.Debug("chunker: using private spool directory", "dir", dir, "parent", c.cfg.TempDir)
	return nil
}

// closeSpoolDir removes the private spool directory of this process (clean
// shutdown). It is deliberately called after the final flush and discard, so no
// builder can still spool a file into it. The lock is held until the directory
// is gone, so a concurrent sweep cannot race the removal.
func (c *Chunker) closeSpoolDir() {
	c.spoolMu.Lock()
	dir, unlock := c.spoolDir, c.spoolUnlock
	c.spoolDir, c.spoolUnlock = "", nil
	c.spoolMu.Unlock()
	if dir == "" {
		return
	}
	if err := os.RemoveAll(dir); err != nil {
		c.log.Warn("chunker: remove private spool directory", "dir", dir, "error", err)
	}
	if unlock != nil {
		unlock()
	}
}

// spoolDirPath returns the directory segment files are spooled to: the private
// directory while Run is active, cfg.TempDir otherwise (direct use of the
// commit protocol in tests).
func (c *Chunker) spoolDirPath() string {
	c.spoolMu.Lock()
	defer c.spoolMu.Unlock()
	if c.spoolDir != "" {
		return c.spoolDir
	}
	return c.cfg.TempDir
}
