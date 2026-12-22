package cache_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/cache"
	"github.com/block/cachew/internal/cache/cachetest"
	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/s3client"
	"github.com/block/cachew/internal/s3client/s3clienttest"
)

func newS3Cache(t *testing.T, bucket string) cache.Cache {
	t.Helper()
	s3clienttest.CleanBucket(t, bucket)
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelDebug})

	clientProvider := s3client.NewClientProvider(ctx, s3client.Config{
		Endpoint: s3clienttest.Addr,
		UseSSL:   false,
	})

	c, err := cache.NewS3(ctx, cache.S3Config{
		Bucket:           bucket,
		MaxTTL:           3 * time.Second,
		UploadPartSizeMB: 16,
	}, clientProvider)
	assert.NoError(t, err)
	return c
}

// TestS3Cache tests the S3 cache implementation using MinIO in Docker.
func TestS3Cache(t *testing.T) {
	bucket := s3clienttest.Start(t)
	cachetest.Suite(t, func(t *testing.T) cache.Cache { return newS3Cache(t, bucket) })
}

func TestS3ConcurrentUploadRoundTrip(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelDebug})
	clientProvider := s3client.NewClientProvider(ctx, s3client.Config{Endpoint: s3clienttest.Addr})
	c, err := cache.NewS3(ctx, cache.S3Config{
		Bucket:            s3clienttest.Start(t),
		MaxTTL:            time.Minute,
		UploadConcurrency: 4,
		UploadPartSizeMB:  5,
	}, clientProvider)
	assert.NoError(t, err)
	defer c.Close()

	data := make([]byte, 32<<20)
	_, _ = rand.Read(data)
	key := cache.NewKey("concurrent-upload")
	w, err := c.Create(ctx, key, nil, time.Minute)
	assert.NoError(t, err)
	_, err = w.Write(data)
	assert.NoError(t, err)
	assert.NoError(t, w.Close())

	r, _, err := c.Open(ctx, key)
	assert.NoError(t, err)
	defer r.Close()
	got, err := io.ReadAll(r)
	assert.NoError(t, err)
	assert.True(t, bytes.Equal(data, got))
}

// TestS3ContextCancellationAbortsUpload verifies cancelling before Close aborts the upload and leaves no object.
//
// snapshot.CreatePaths relies on this to prevent partial or corrupt uploads.
func TestS3ContextCancellationAbortsUpload(t *testing.T) {
	bucket := s3clienttest.Start(t)
	c := newS3Cache(t, bucket)
	defer c.Close()

	key := cache.NewKey("aborted-upload")

	ctx, cancel := context.WithCancelCause(t.Context())

	w, err := c.Create(ctx, key, nil, time.Hour)
	assert.NoError(t, err)

	// Write some data so this isn't just a 0-byte edge case.
	_, err = w.Write([]byte("partial data that should not be persisted"))
	assert.NoError(t, err)

	// Cancel the context before closing, simulating an archive failure.
	cancel(errors.New("archive failed"))
	err = w.Close()
	assert.Error(t, err)

	// The object must not be retrievable.
	_, _, err = c.Open(t.Context(), key)
	assert.IsError(t, err, os.ErrNotExist)
}

func TestS3OversizedHeadersKeepEssentials(t *testing.T) {
	bucket := s3clienttest.Start(t)
	c := newS3Cache(t, bucket)
	defer c.Close()

	ctx := t.Context()
	key := cache.NewKey("oversized-headers")
	headers := http.Header{
		"Content-Type":             {"application/zip"},
		"Last-Modified":            {"Mon, 02 Nov 2026 05:42:00 GMT"},
		"X-Cachew-Snapshot-Commit": {"abc123"},
		"Content-Security-Policy":  {strings.Repeat("default-src 'self'; ", 150)},
	}

	w, err := c.Create(ctx, key, headers, time.Hour)
	assert.NoError(t, err)
	_, err = w.Write([]byte("payload"))
	assert.NoError(t, err)
	assert.NoError(t, w.Close())

	r, got, err := c.Open(ctx, key)
	assert.NoError(t, err)
	data, err := io.ReadAll(r)
	assert.NoError(t, err)
	assert.NoError(t, r.Close())
	assert.Equal(t, "payload", string(data))
	assert.Equal(t, "application/zip", got.Get("Content-Type"))
	assert.Equal(t, "Mon, 02 Nov 2026 05:42:00 GMT", got.Get("Last-Modified"))
	assert.Equal(t, "abc123", got.Get("X-Cachew-Snapshot-Commit"))
	assert.NotEqual(t, "", got.Get(cache.ETagKey))
	assert.Equal(t, "", got.Get("Content-Security-Policy"))

	_, err = c.Create(ctx, cache.NewKey("too-large"), http.Header{"Content-Disposition": {strings.Repeat("x", 3000)}}, time.Hour)
	assert.Error(t, err)
}

func TestS3CacheSoak(t *testing.T) {
	if os.Getenv("SOAK_TEST") == "" {
		t.Skip("Skipping soak test; set SOAK_TEST=1 to run")
	}

	bucket := s3clienttest.Start(t)
	s3clienttest.CleanBucket(t, bucket)
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelDebug})

	clientProvider := s3client.NewClientProvider(ctx, s3client.Config{
		Endpoint: s3clienttest.Addr,
		UseSSL:   false,
	})

	c, err := cache.NewS3(ctx, cache.S3Config{
		Bucket:           bucket,
		MaxTTL:           10 * time.Minute,
		UploadPartSizeMB: 16,
	}, clientProvider)
	assert.NoError(t, err)
	defer c.Close()

	cachetest.Soak(t, c, cachetest.SoakConfig{
		Duration:         30 * time.Second,
		NumObjects:       100,
		MaxObjectSize:    64 * 1024,
		MinObjectSize:    1024,
		OverwritePercent: 30,
		Concurrency:      4,
		TTL:              5 * time.Minute,
	})
}
