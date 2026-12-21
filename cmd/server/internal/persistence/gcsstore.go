package persistence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// GCSConfig configures a GCSStore backed by the official Google Cloud Storage
// Go client using Application Default Credentials (ADC).
type GCSConfig struct {
	Bucket string
	Prefix string
	// Endpoint overrides the GCS API endpoint (e.g. "http://fake-gcs-server:4443").
	// Plain HTTP endpoints automatically disable authentication for local emulators.
	Endpoint string
	// HTTPClient overrides the underlying HTTP client (primarily for tests).
	HTTPClient *http.Client
}

// GCSStore implements BlobStore against Google Cloud Storage using
// cloud.google.com/go/storage with Application Default Credentials.
type GCSStore struct {
	client *storage.Client
	bucket *storage.BucketHandle
	prefix string
}

var _ BlobStore = (*GCSStore)(nil)

// NewGCSStore constructs a GCSStore from cfg using Application Default
// Credentials (or unauthenticated access when targeting an HTTP emulator
// endpoint or when STORAGE_EMULATOR_HOST is set).
func NewGCSStore(ctx context.Context, cfg GCSConfig) (*GCSStore, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("gcs bucket is required")
	}

	opts := []option.ClientOption{
		storage.WithJSONReads(),
		storage.WithDisabledClientMetrics(),
	}
	if cfg.Endpoint != "" {
		ep, isHTTP, err := normalizeGCSEndpoint(cfg.Endpoint)
		if err != nil {
			return nil, fmt.Errorf("invalid gcs endpoint %q: %w", cfg.Endpoint, err)
		}
		opts = append(opts, option.WithEndpoint(ep))
		if isHTTP && cfg.HTTPClient == nil {
			// Plain HTTP emulator endpoints (e.g. fake-gcs-server) do not use
			// ADC or mTLS client certificates.
			opts = append(opts, option.WithoutAuthentication(), option.WithHTTPClient(&http.Client{}))
		}
	}
	if cfg.HTTPClient != nil {
		opts = append(opts, option.WithHTTPClient(cfg.HTTPClient))
	}

	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("creating gcs storage client: %w", err)
	}
	return &GCSStore{
		client: client,
		bucket: client.Bucket(cfg.Bucket),
		prefix: normalizePrefix(cfg.Prefix),
	}, nil
}

// Close releases resources held by the underlying GCS client.
func (g *GCSStore) Close() error {
	return g.client.Close()
}

func (g *GCSStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	fullKey := joinPrefix(g.prefix, key)

	r, err := g.bucket.Object(fullKey).NewReader(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("gcs get %q: %w", key, err)
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil {
		return nil, fmt.Errorf("gcs get %q body: %w", key, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("gcs get %q close: %w", key, closeErr)
	}
	return data, nil
}

func (g *GCSStore) Put(ctx context.Context, key string, data []byte) error {
	return g.put(ctx, key, data, false /* createOnly */)
}

func (g *GCSStore) PutIfNotExists(ctx context.Context, key string, data []byte) error {
	return g.put(ctx, key, data, true /* createOnly */)
}

func (g *GCSStore) put(ctx context.Context, key string, data []byte, createOnly bool) error {
	if err := validateKey(key); err != nil {
		return err
	}
	fullKey := joinPrefix(g.prefix, key)

	obj := g.bucket.Object(fullKey)
	if createOnly {
		obj = obj.If(storage.Conditions{DoesNotExist: true})
	}

	// Cancel writeCtx before closing on a Write error so storage.Writer aborts
	// the upload instead of finalizing a partial object.
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	w := obj.NewWriter(writeCtx)
	w.ContentType = "application/octet-stream"
	// Size the per-writer upload buffer to the smallest 256 KiB chunk multiple
	// strictly larger than data (capped at 16 MiB) so concurrent checkpoints do
	// not each allocate a 16 MiB buffer while retaining single-shot uploads and
	// retry buffering.
	w.ChunkSize = min(googleapi.DefaultUploadChunkSize, ((len(data)/googleapi.MinUploadChunkSize)+1)*googleapi.MinUploadChunkSize)
	if _, err := w.Write(data); err != nil {
		cancel()
		_ = w.Close()
		return mapGCSPutError(key, err)
	}
	if err := w.Close(); err != nil {
		return mapGCSPutError(key, err)
	}
	return nil
}

func (g *GCSStore) Delete(ctx context.Context, key string) error {
	if err := validateKey(key); err != nil {
		return err
	}
	fullKey := joinPrefix(g.prefix, key)

	err := g.bucket.Object(fullKey).Delete(ctx)
	if err != nil && !errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("gcs delete %q: %w", key, err)
	}
	return nil
}

func normalizeGCSEndpoint(raw string) (endpoint string, isHTTP bool, err error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", false, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", false, fmt.Errorf("scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return "", false, errors.New("host is required")
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/storage/v1/"
	} else if !strings.HasSuffix(u.Path, "/") {
		u.Path += "/"
	}
	return u.String(), u.Scheme == "http", nil
}

func mapGCSPutError(key string, err error) error {
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusPreconditionFailed {
		return ErrPreconditionFailed
	}
	return fmt.Errorf("gcs put %q: %w", key, err)
}
