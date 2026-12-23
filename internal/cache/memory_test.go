package cache_test

import (
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/block/cachew/internal/cache"
	"github.com/block/cachew/internal/cache/cachetest"
	"github.com/block/cachew/internal/logging"
)

func TestMemoryCache(t *testing.T) {
	cachetest.Suite(t, func(t *testing.T) cache.Cache {
		_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
		c, err := cache.NewMemory(ctx, cache.MemoryConfig{MaxTTL: 3 * time.Second})
		assert.NoError(t, err)
		return c
	})
}

func TestMemoryOverwriteUnderPressure(t *testing.T) {
	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	c, err := cache.NewMemory(ctx, cache.MemoryConfig{LimitMB: 1})
	assert.NoError(t, err)
	defer c.Close()

	write := func(key cache.Key, size int, ttl time.Duration) {
		t.Helper()
		err := cache.WriteFunc(ctx, c, key, nil, ttl, func(w io.Writer) error {
			_, err := w.Write(make([]byte, size))
			return err
		})
		assert.NoError(t, err)
	}

	first, second := cache.NewKey("first"), cache.NewKey("second")
	write(first, 256<<10, time.Hour)
	write(second, 768<<10, 2*time.Hour)
	write(first, 512<<10, time.Hour)

	stats, err := c.Stats(ctx)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), stats.Objects)
	assert.Equal(t, int64(512<<10), stats.Size)
	_, err = c.Stat(ctx, first)
	assert.NoError(t, err)
	_, err = c.Stat(ctx, second)
	assert.IsError(t, err, os.ErrNotExist)
}

func TestMemoryCacheSoak(t *testing.T) {
	if os.Getenv("SOAK_TEST") == "" {
		t.Skip("Skipping soak test; set SOAK_TEST=1 to run")
	}

	_, ctx := logging.Configure(t.Context(), logging.Config{Level: slog.LevelError})
	c, err := cache.NewMemory(ctx, cache.MemoryConfig{
		LimitMB: 50,
		MaxTTL:  10 * time.Minute,
	})
	assert.NoError(t, err)
	defer c.Close()

	cachetest.Soak(t, c, cachetest.SoakConfig{
		Duration:         time.Minute,
		NumObjects:       500,
		MaxObjectSize:    512 * 1024,
		MinObjectSize:    1024,
		OverwritePercent: 30,
		Concurrency:      8,
		TTL:              5 * time.Minute,
	})
}
