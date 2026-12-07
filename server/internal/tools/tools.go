//go:build tools

// Package tools pins third-party dependencies used across the server so that
// parallel work does not race on go.mod. Remove entries only when unused everywhere.
package tools

import (
	_ "github.com/cespare/xxhash/v2"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/klauspost/compress/zstd"
	_ "github.com/minio/minio-go/v7"
	_ "github.com/prometheus/client_golang/prometheus"
	_ "github.com/redis/go-redis/v9"
	_ "github.com/stretchr/testify/require"
	_ "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	_ "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	_ "google.golang.org/protobuf/proto"
	_ "gopkg.in/yaml.v3"
)
