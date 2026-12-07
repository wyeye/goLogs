//go:build unix

package chunker

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// isSpoolLockSupported reports that the advisory lock is available.
const isSpoolLockSupported = true

// lockSpoolDir takes the exclusive advisory lock of dir for the process
// lifetime. The returned function releases it; it must be called after the
// directory was removed.
func lockSpoolDir(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, spoolLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return spoolUnlockFunc(f), nil
}

// claimStaleSpoolDir tries to take the advisory lock of a spool directory of
// another process without blocking. claimed is true when the lock was free (the
// owner is dead) and the caller may remove the directory after calling unlock;
// a busy lock means a live process still uses it.
func claimStaleSpoolDir(dir string) (unlock func(), claimed bool, err error) {
	f, err := os.OpenFile(filepath.Join(dir, spoolLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return spoolUnlockFunc(f), true, nil
}

// spoolUnlockFunc releases a spool lock.
func spoolUnlockFunc(f *os.File) func() {
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
}
