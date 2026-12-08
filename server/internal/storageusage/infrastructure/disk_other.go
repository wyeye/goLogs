//go:build !unix

package infrastructure

import "github.com/wyeye/goLogs/server/internal/storageusage/application"

// DiskOf has no portable implementation here: the capacity is simply omitted.
func DiskOf(string) application.DiskStat { return nil }
