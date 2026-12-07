package objstore

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Defaults applied by NewS3 when a Config field is left at its zero value.
const (
	defaultTimeout    = 60 * time.Second
	defaultMaxRetries = 3
	// defaultMaxIdleConnsPerHost and defaultMaxIdleConns size the HTTP connection
	// pool. MaxIdleConnsPerHost must cover the process-wide cold-read concurrency
	// (docs/perf-design.md §3 Q2): a smaller pool makes every range GET wait for
	// a reconnect and a fresh TLS handshake.
	defaultMaxIdleConnsPerHost = 64
	defaultMaxIdleConns        = 100
	// defaultUploadPartSize and defaultUploadConcurrency are the multipart layout
	// of an upload of known size. 16MiB parts and 4 parallel parts are the
	// minio-go defaults spelled out explicitly, so an object of at most one part
	// is still a single PUT (docs/perf-design.md §4 C1 item 5).
	defaultUploadPartSize    = 16 << 20
	defaultUploadConcurrency = 4
	// minUploadPartSize and maxUploadPartSize are the S3 limits of one part.
	minUploadPartSize = 5 << 20
	maxUploadPartSize = 5 << 30
)

// Config configures the S3-compatible object store client.
type Config struct {
	// Endpoint is host[:port] without a scheme, e.g. "127.0.0.1:19090".
	Endpoint string
	// AccessKey and SecretKey are static credentials.
	AccessKey string
	SecretKey string
	// Region is the S3 region; empty lets the client probe the bucket location.
	Region string
	// UseSSL enables TLS.
	UseSSL bool
	// PathStyle forces path-style bucket addressing (needed by most
	// self-hosted stores such as MinIO, Ceph and s3mock).
	PathStyle bool
	// Bucket is the single bucket all keys live in.
	Bucket string
	// InsecureSkipVerify disables TLS certificate verification (dev only).
	InsecureSkipVerify bool
	// CAFile is an optional PEM bundle trusted in addition to the system CAs.
	CAFile string
	// Timeout is the per-request timeout; default 60s.
	Timeout time.Duration
	// MaxRetries is the number of retries on transient failures; default 3.
	MaxRetries int
	// MaxIdleConnsPerHost sizes the idle connection pool per host; default 64.
	MaxIdleConnsPerHost int
	// MaxIdleConns is the total idle connection pool; default 100. It is raised
	// to MaxIdleConnsPerHost when smaller.
	MaxIdleConns int
	// UploadPartSize is the multipart part size of an upload of known size
	// (default defaultUploadPartSize, 16MiB). An object of at most one part is
	// still uploaded with a single PUT, so small objects are unaffected
	// (docs/perf-design.md §4 C1 item 5).
	UploadPartSize int64
	// UploadConcurrency is the number of parts uploaded in parallel for a
	// known-size object (default defaultUploadConcurrency, 4).
	UploadConcurrency int
}

// withDefaults returns a copy with unset optional fields filled in.
func (c Config) withDefaults() Config {
	if c.Timeout <= 0 {
		c.Timeout = defaultTimeout
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = defaultMaxRetries
	}
	if c.MaxIdleConnsPerHost <= 0 {
		c.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	}
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = defaultMaxIdleConns
	}
	if c.MaxIdleConns < c.MaxIdleConnsPerHost {
		c.MaxIdleConns = c.MaxIdleConnsPerHost
	}
	if c.UploadPartSize <= 0 {
		c.UploadPartSize = defaultUploadPartSize
	}
	if c.UploadConcurrency <= 0 {
		c.UploadConcurrency = defaultUploadConcurrency
	}
	return c
}

// s3Store is the minio-go backed Store.
type s3Store struct {
	client  *minio.Client
	bucket  string
	timeout time.Duration
	// partSize and threads are the explicit multipart layout of an upload of
	// known size (docs/perf-design.md §4 C1 item 5).
	partSize int64
	threads  int
}

// NewS3 builds a Store talking to the S3-compatible endpoint in cfg.
func NewS3(cfg Config) (Store, error) {
	client, cfg, err := newMinioClient(cfg)
	if err != nil {
		return nil, err
	}
	return &s3Store{client: client, bucket: cfg.Bucket, timeout: cfg.Timeout,
		partSize: cfg.UploadPartSize, threads: cfg.UploadConcurrency}, nil
}

// newMinioClient validates cfg and creates a minio client.
func newMinioClient(cfg Config) (*minio.Client, Config, error) {
	cfg = cfg.withDefaults()
	if cfg.Endpoint == "" {
		return nil, cfg, errors.New("objstore: s3 endpoint is required")
	}
	if cfg.Bucket == "" {
		return nil, cfg, errors.New("objstore: s3 bucket is required")
	}
	if cfg.UploadPartSize < minUploadPartSize || cfg.UploadPartSize > maxUploadPartSize {
		return nil, cfg, fmt.Errorf("objstore: upload part size %d is outside [%d,%d]",
			cfg.UploadPartSize, minUploadPartSize, maxUploadPartSize)
	}
	if cfg.UploadConcurrency < 1 {
		return nil, cfg, fmt.Errorf("objstore: upload concurrency %d must be >= 1", cfg.UploadConcurrency)
	}
	transport, err := newTransport(cfg)
	if err != nil {
		return nil, cfg, err
	}
	opts := &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:       cfg.UseSSL,
		Region:       cfg.Region,
		Transport:    transport,
		BucketLookup: minio.BucketLookupAuto,
		// minio-go retries transient failures (5xx, 429, connection resets,
		// timeouts) with exponential backoff and never retries 4xx.
		MaxRetries: cfg.MaxRetries,
	}
	if cfg.PathStyle {
		opts.BucketLookup = minio.BucketLookupPath
	}
	client, err := minio.New(cfg.Endpoint, opts)
	if err != nil {
		return nil, cfg, fmt.Errorf("objstore: create s3 client: %w", err)
	}
	return client, cfg, nil
}

// newTransport builds the HTTP transport; a custom TLS config is only installed
// when the configuration asks for it.
func newTransport(cfg Config) (*http.Transport, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if !cfg.InsecureSkipVerify && cfg.CAFile == "" {
		return transport, nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: cfg.InsecureSkipVerify}
	if cfg.CAFile != "" {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("objstore: read CA file %q: %w", cfg.CAFile, err)
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("objstore: CA file %q contains no certificates", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}
	transport.TLSClientConfig = tlsCfg
	return transport, nil
}

// EnsureBucket creates the bucket in cfg when it does not exist yet. It is a
// development/test helper; production buckets are provisioned by operations.
func EnsureBucket(ctx context.Context, cfg Config) error {
	client, cfg, err := newMinioClient(cfg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	exists, err := client.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return fmt.Errorf("objstore: check bucket %q: %w", cfg.Bucket, err)
	}
	if exists {
		return nil
	}
	err = client.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: cfg.Region})
	if err != nil {
		// A concurrent creator may win the race; that is not an error for us.
		if code := errorCode(err); code == "BucketAlreadyOwnedByYou" || code == "BucketAlreadyExists" {
			return nil
		}
		return fmt.Errorf("objstore: create bucket %q: %w", cfg.Bucket, err)
	}
	return nil
}

// reqCtx applies the configured per-request timeout.
func (s *s3Store) reqCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.timeout)
}

// Put uploads an object of exactly size bytes.
func (s *s3Store) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	if err := validatePutArgs(key, body, size); err != nil {
		return err
	}
	ctx, cancel := s.reqCtx(ctx)
	defer cancel()
	opts := minio.PutObjectOptions{
		ContentType:  "application/octet-stream",
		UserMetadata: normalizeMeta(meta),
		// Explicit multipart layout for a known-size upload: minio-go switches to
		// multipart only above PartSize and then uploads NumThreads parts in
		// parallel, so an object of at most one part keeps the single PUT
		// (docs/perf-design.md §4 C1 item 5).
		PartSize:   uint64(s.partSize),
		NumThreads: uint(s.threads),
	}
	if _, err := s.client.PutObject(ctx, s.bucket, key, body, size, opts); err != nil {
		return fmt.Errorf("objstore: put %q: %w", key, mapError(err))
	}
	return nil
}

// Head returns the object metadata.
func (s *s3Store) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if key == "" {
		return ObjectInfo{}, errors.New("objstore: empty object key")
	}
	ctx, cancel := s.reqCtx(ctx)
	defer cancel()
	oi, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("objstore: head %q: %w", key, mapError(err))
	}
	return ObjectInfo{Key: key, Size: oi.Size, ModTime: oi.LastModified, Meta: normalizeMeta(oi.UserMetadata)}, nil
}

// GetRange returns a reader over the requested byte range. Range requests that
// start inside the object but extend past its end yield the available bytes;
// ranges starting at or past the end yield an empty reader.
func (s *s3Store) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if err := validateRangeArgs(key, off, length); err != nil {
		return nil, err
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	reqCtx, cancel := s.reqCtx(ctx)
	opts := minio.GetObjectOptions{}
	var rangeErr error
	switch {
	case length > 0:
		rangeErr = opts.SetRange(off, off+length-1)
	case off > 0:
		rangeErr = opts.SetRange(off, 0) // open ended: "bytes=<off>-"
	}
	if rangeErr != nil {
		cancel()
		return nil, fmt.Errorf("objstore: get range %q: %w", key, rangeErr)
	}
	obj, err := s.client.GetObject(reqCtx, s.bucket, key, opts)
	if err != nil {
		cancel()
		if isInvalidRange(err) {
			// S3 answers 416 when the range starts beyond the object; expose
			// that as an empty read when the object itself exists.
			if info, herr := s.Head(ctx, key); herr == nil && off >= info.Size {
				return io.NopCloser(bytes.NewReader(nil)), nil
			}
		}
		return nil, fmt.Errorf("objstore: get range %q: %w", key, mapError(err))
	}
	return &rangeReader{key: key, obj: obj, cancel: cancel}, nil
}

// Delete removes an object; a missing key is not an error.
func (s *s3Store) Delete(ctx context.Context, key string) error {
	if key == "" {
		return errors.New("objstore: empty object key")
	}
	ctx, cancel := s.reqCtx(ctx)
	defer cancel()
	if err := s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		if isNotFound(err) {
			return nil
		}
		return fmt.Errorf("objstore: delete %q: %w", key, err)
	}
	return nil
}

// listPageSize is the number of keys requested per ListObjects page. The
// configured request timeout is applied to every page, not to the whole walk:
// a bucket with many pages must not make List fail as a whole (M8).
const listPageSize = 1000

// List walks every object under prefix in lexicographic key order, following
// the store's continuation pages. Each page request gets its own timeout, so
// the callback of a large listing is not bounded by one request timeout.
func (s *s3Store) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if fn == nil {
		return errors.New("objstore: nil list callback")
	}
	opts := minio.ListObjectsOptions{Prefix: prefix, Recursive: true, MaxKeys: listPageSize}
	for {
		pageCtx, cancel := s.reqCtx(ctx)
		// The lister runs in its own goroutine; cancel it as soon as we stop
		// consuming (page complete or an early fn error) so it does not leak.
		listCtx, listCancel := context.WithCancel(pageCtx)
		seen := 0
		lastKey := ""
		var pageErr error
		for oi := range s.client.ListObjects(listCtx, s.bucket, opts) {
			if oi.Err != nil {
				pageErr = oi.Err
				break
			}
			seen++
			lastKey = oi.Key
			info := ObjectInfo{Key: oi.Key, Size: oi.Size, ModTime: oi.LastModified, Meta: normalizeMeta(oi.UserMetadata)}
			if err := fn(info); err != nil {
				listCancel()
				cancel()
				return err
			}
			if seen >= listPageSize {
				break // page complete: resume after lastKey with a fresh timeout
			}
		}
		listCancel()
		cancel()
		if pageErr != nil {
			return fmt.Errorf("objstore: list %q: %w", prefix, mapError(pageErr))
		}
		if seen < listPageSize {
			return nil // final (short) page
		}
		opts.StartAfter = lastKey
	}
}

// rangeReader adapts a minio object to io.ReadCloser, mapping lazy errors and
// releasing the per-request context on Close.
type rangeReader struct {
	key    string
	obj    *minio.Object
	cancel context.CancelFunc
	once   sync.Once
}

// Read reads from the object, mapping lazy errors: a 416 (range starts past the
// end) becomes a clean EOF, and a missing object becomes ErrNotFound.
func (r *rangeReader) Read(p []byte) (int, error) {
	n, err := r.obj.Read(p)
	if err != nil && err != io.EOF {
		if isInvalidRange(err) {
			return n, io.EOF
		}
		if isNotFound(err) {
			return n, fmt.Errorf("objstore: read %q: %w", r.key, ErrNotFound)
		}
		return n, err
	}
	return n, err
}

// Close closes the object and releases the request context.
func (r *rangeReader) Close() error {
	var err error
	r.once.Do(func() {
		err = r.obj.Close()
		r.cancel()
	})
	return err
}

// isNotFound reports whether err is an S3 "missing object" response.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	code, status := errorCode(err), errorStatus(err)
	switch code {
	case "NoSuchKey", "NoSuchObject", "NoSuchVersion", "NotFound":
		return true
	}
	return status == http.StatusNotFound
}

// isInvalidRange reports whether err is an S3 416 response.
func isInvalidRange(err error) bool {
	code, status := errorCode(err), errorStatus(err)
	if status == http.StatusRequestedRangeNotSatisfiable {
		return true
	}
	return code == "InvalidRange"
}

// mapError converts "missing object" errors into ErrNotFound, keeping
// errors.Is(err, ErrNotFound) working for callers. Other errors pass through
// unchanged so that transports errors stay inspectable.
func mapError(err error) error {
	if err == nil || errors.Is(err, ErrNotFound) {
		return err
	}
	if isNotFound(err) {
		return ErrNotFound
	}
	return err
}

// errorResponse extracts the S3 error response, if any.
func errorResponse(err error) (minio.ErrorResponse, bool) {
	var er minio.ErrorResponse
	if errors.As(err, &er) {
		return er, true
	}
	return minio.ErrorResponse{}, false
}

// errorCode returns the S3 error code ("" when not an S3 error).
func errorCode(err error) string {
	if er, ok := errorResponse(err); ok {
		return er.Code
	}
	return ""
}

// errorStatus returns the HTTP status of an S3 error (0 when not an S3 error).
func errorStatus(err error) int {
	if er, ok := errorResponse(err); ok {
		return er.StatusCode
	}
	return 0
}

// IsTransient reports whether err looks like a retryable store failure: a 5xx
// or 429 response, or a transport-level failure (timeout, connection reset).
// It is exported for callers that wrap Store calls in their own retry logic.
func IsTransient(err error) bool {
	if err == nil || errors.Is(err, ErrNotFound) {
		return false
	}
	if er, ok := errorResponse(err); ok {
		switch {
		case er.StatusCode >= 500:
			return true
		case er.StatusCode == http.StatusTooManyRequests:
			return true
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	// Connection resets, refused connections and unexpected EOFs surface as
	// plain errors; treat well-known markers as transient.
	msg := err.Error()
	for _, marker := range []string{"connection reset", "connection refused", "unexpected EOF", "broken pipe", "server closed idle connection"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}
