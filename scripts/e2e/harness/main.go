// Command harness prepares and cleans the isolated infrastructure of the
// cross-language end-to-end test (scripts/e2e.sh):
//
//	harness db-create  --admin-dsn <dsn> --name golog_test_t15
//	harness db-drop    --admin-dsn <dsn> --name golog_test_t15
//	harness redis-clean --addr 127.0.0.1:16379 --prefix golog:test:t15:
//	harness s3-clean   --endpoint 127.0.0.1:19090 --access golog --secret ... --bucket golog-test-t15
//
// It exists because the shared dev infrastructure is MySQL/Redis/S3 without CLI
// clients on the host, and it keeps the e2e script free of a database driver
// dependency. Every operation is idempotent: creating an existing database,
// dropping a missing one, cleaning an empty prefix or removing a missing bucket
// all succeed.
//
// The database operations need an administrative DSN (the dev infra uses
// root); the application itself only ever uses the per-run database.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	var err error
	switch cmd {
	case "db-create", "db-drop":
		err = runDB(cmd, fs)
	case "redis-clean":
		err = runRedisClean(fs)
	case "s3-clean":
		err = runS3Clean(fs)
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "harness %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: harness <command> [flags]

  db-create    --admin-dsn DSN --name DB    create a database (idempotent)
  db-drop      --admin-dsn DSN --name DB    drop a database (idempotent)
  redis-clean  --addr ADDR --prefix PREFIX  delete every key of the prefix
  s3-clean     --endpoint HOST:PORT --access KEY --secret SECRET --bucket NAME
                                            remove all objects and the bucket
`)
}

// runDB creates or drops the per-run database.
func runDB(cmd string, fs *flag.FlagSet) error {
	adminDSN := fs.String("admin-dsn", "", "administrative MySQL DSN (database part is ignored)")
	name := fs.String("name", "", "database name")
	_ = fs.Parse(os.Args[2:])
	if *adminDSN == "" || *name == "" {
		return errors.New("--admin-dsn and --name are required")
	}
	if !validName(*name) {
		return fmt.Errorf("invalid database name %q", *name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg, err := mysql.ParseDSN(*adminDSN)
	if err != nil {
		return fmt.Errorf("parse admin dsn: %w", err)
	}
	// Talk to the server without a schema: the target database may not exist yet.
	cfg.DBName = ""
	cfg.MultiStatements = false
	admin, err := mysql.NewConnector(cfg)
	if err != nil {
		return fmt.Errorf("connect admin dsn: %w", err)
	}
	db := sql.OpenDB(admin)
	defer func() { _ = db.Close() }()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping mysql: %w", err)
	}

	switch cmd {
	case "db-create":
		_, err = db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS `"+*name+
			"` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
		if err != nil {
			return fmt.Errorf("create database %s: %w", *name, err)
		}
		fmt.Printf("database %s ready\n", *name)
	case "db-drop":
		if _, err := db.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+*name+"`"); err != nil {
			return fmt.Errorf("drop database %s: %w", *name, err)
		}
		fmt.Printf("database %s dropped\n", *name)
	}
	return nil
}

// runRedisClean removes every key with the test prefix. It never flushes the
// database: other workers share the same Redis instance.
func runRedisClean(fs *flag.FlagSet) error {
	addr := fs.String("addr", "127.0.0.1:16379", "redis address")
	prefix := fs.String("prefix", "", "key prefix (required)")
	_ = fs.Parse(os.Args[2:])
	if *prefix == "" {
		return errors.New("--prefix is required (refusing to scan the whole keyspace)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client := redis.NewClient(&redis.Options{Addr: *addr})
	defer func() { _ = client.Close() }()
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}

	var deleted int
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, *prefix+"*", 500).Result()
		if err != nil {
			return fmt.Errorf("scan %q: %w", *prefix, err)
		}
		if len(keys) > 0 {
			n, err := client.Del(ctx, keys...).Result()
			if err != nil {
				return fmt.Errorf("delete keys: %w", err)
			}
			deleted += int(n)
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	fmt.Printf("redis: deleted %d key(s) under %q\n", deleted, *prefix)
	return nil
}

// runS3Clean removes every object of the bucket and the bucket itself.
func runS3Clean(fs *flag.FlagSet) error {
	endpoint := fs.String("endpoint", "127.0.0.1:19090", "S3 endpoint (no scheme)")
	access := fs.String("access", "", "access key")
	secret := fs.String("secret", "", "secret key")
	region := fs.String("region", "us-east-1", "region")
	bucket := fs.String("bucket", "", "bucket name (required)")
	_ = fs.Parse(os.Args[2:])
	if *bucket == "" {
		return errors.New("--bucket is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client, err := minio.New(*endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(*access, *secret, ""),
		Secure: false,
		Region: *region,
	})
	if err != nil {
		return fmt.Errorf("s3 client: %w", err)
	}
	exists, err := client.BucketExists(ctx, *bucket)
	if err != nil {
		return fmt.Errorf("bucket exists %s: %w", *bucket, err)
	}
	if !exists {
		fmt.Printf("s3: bucket %s does not exist\n", *bucket)
		return nil
	}
	// RemoveObjects streams the deletions; drain it to observe errors.
	objects := client.ListObjects(ctx, *bucket, minio.ListObjectsOptions{Recursive: true})
	removed := 0
	for object := range client.RemoveObjects(ctx, *bucket, objects, minio.RemoveObjectsOptions{}) {
		if object.Err != nil {
			return fmt.Errorf("remove object %s: %w", object.ObjectName, object.Err)
		}
		removed++
	}
	if err := client.RemoveBucket(ctx, *bucket); err != nil {
		return fmt.Errorf("remove bucket %s: %w", *bucket, err)
	}
	fmt.Printf("s3: removed %d object(s) and bucket %s\n", removed, *bucket)
	return nil
}

// validName rejects identifiers that must not be interpolated into SQL. The
// generated names are fixed (golog_test_t15), but the harness is also usable by
// hand.
func validName(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
		default:
			return false
		}
	}
	return true
}
