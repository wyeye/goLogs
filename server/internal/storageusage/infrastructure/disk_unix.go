//go:build unix

package infrastructure

import (
	"fmt"
	"syscall"

	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

// DiskOf returns the capacity probe of the file system holding dir.
func DiskOf(dir string) application.DiskStat {
	return func() (uint64, uint64, error) {
		var st syscall.Statfs_t
		if err := syscall.Statfs(dir, &st); err != nil {
			return 0, 0, fmt.Errorf("statfs %s: %w", dir, err)
		}
		bs := uint64(st.Bsize) //nolint:gosec // block size is positive
		return st.Blocks * bs, st.Bavail * bs, nil
	}
}
