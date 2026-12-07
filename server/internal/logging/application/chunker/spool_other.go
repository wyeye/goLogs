//go:build !unix

package chunker

import (
	"os"
	"time"
)

// isSpoolLockSupported reports that this platform has no advisory lock; a spool
// directory is only considered abandoned after staleSpoolDirAge.
const isSpoolLockSupported = false

// lockSpoolDir has no lock on this platform. A second chunker sharing the parent
// directory therefore relies on the age rule of claimStaleSpoolDir, which keeps
// its own directory as long as it is younger than staleSpoolDirAge.
func lockSpoolDir(string) (func(), error) { return func() {}, nil }

// claimStaleSpoolDir claims a spool directory only when it is older than
// staleSpoolDirAge: without an advisory lock age is the only liveness hint.
func claimStaleSpoolDir(dir string) (unlock func(), claimed bool, err error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, false, err
	}
	if info.ModTime().After(time.Now().Add(-staleSpoolDirAge)) {
		return nil, false, nil
	}
	return func() {}, true, nil
}
