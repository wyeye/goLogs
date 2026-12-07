package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// openStore builds the object store selected by storage.type: the S3-compatible
// client (the default, also for an empty type) or the local file system store of
// a single-node deployment (docs/operations.md §2.3).
//
// It is shared by the server composition root and by `backfill-hot`, so both
// read the segments from the configured backend. The S3-only startup work
// (bucket creation) stays in the caller and is guarded by
// cfg.Storage.IsS3().
func openStore(ctx context.Context, cfg *config.Config) (objstore.Store, error) {
	if cfg == nil {
		return nil, errors.New("golog-server: nil config")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Storage.IsLocal() {
		store, err := objstore.NewLocal(cfg.Storage.Local.Dir)
		if err != nil {
			return nil, fmt.Errorf("create local store: %w", err)
		}
		return store, nil
	}
	store, err := objstore.NewS3(s3Config(cfg))
	if err != nil {
		return nil, fmt.Errorf("create s3 store: %w", err)
	}
	return store, nil
}

// s3Config maps the s3.* section onto the object store client configuration.
func s3Config(cfg *config.Config) objstore.Config {
	return objstore.Config{
		Endpoint:            cfg.S3.Endpoint,
		AccessKey:           cfg.S3.AccessKey,
		SecretKey:           cfg.S3.SecretKey,
		Region:              cfg.S3.Region,
		UseSSL:              cfg.S3.UseSSL,
		PathStyle:           cfg.S3.PathStyle,
		Bucket:              cfg.S3.Bucket,
		CAFile:              cfg.S3.CAFile,
		InsecureSkipVerify:  cfg.S3.InsecureSkipVerify,
		Timeout:             cfg.S3.Timeout.D(),
		MaxRetries:          cfg.S3.MaxRetries,
		MaxIdleConnsPerHost: s3MaxIdleConnsPerHost(cfg),
		// C1 (perf/c1-compactor): explicit multipart layout for known-size
		// large uploads (docs/perf-design.md §4 item 5).
		UploadPartSize:    cfg.S3.UploadPartSize.Bytes(),
		UploadConcurrency: cfg.S3.UploadConcurrency,
	}
}

// s3MaxIdleConnsPerHost returns the idle connection pool size per S3 host. The
// unset default is max(64, query.global_concurrency): the process-wide cold-read
// gate (docs/perf-design.md §3 Q2) must fit into the pool, otherwise every range
// GET waits for a reconnect and a fresh TLS handshake.
func s3MaxIdleConnsPerHost(cfg *config.Config) int {
	if cfg.S3.MaxIdleConnsPerHost > 0 {
		return cfg.S3.MaxIdleConnsPerHost
	}
	return max(64, cfg.Query.GlobalConcurrency)
}
