package ttl

import (
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func stringHash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

type testClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t}
}

func (c *testClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func withTestOptions[K comparable, V any](shards int, ttl, janitor time.Duration, now func() time.Time) Option[K, V] {
	return func(c *TTLCache[K, V]) {
		if shards != 0 {
			c.shardsCount = shards
		}
		if ttl != 0 {
			c.entryTTL = ttl
		}
		if janitor != 0 {
			c.janitorInterval = janitor
		}
		if now != nil {
			c.now = now
		}
	}
}

func TestNewTTLCache_InvalidShardsCount(t *testing.T) {
	cache, err := NewTTLCache[string, int](stringHash, func(c *TTLCache[string, int]) {
		c.shardsCount = -1
	})

	require.Error(t, err)
	assert.Nil(t, cache, "cache")
}

func TestTTLCache_BasicOperations(t *testing.T) {
	clock := newTestClock(time.Date(2026, 8, 12, 22, 9, 0, 0, time.UTC))
	cache, err := NewTTLCache[string, string](
		stringHash,
		withTestOptions[string, string](8, time.Minute, time.Hour, clock.Now),
	)
	require.NoError(t, err, "create new ttl cache")

	val, ok := cache.Get("missing")
	assert.False(t, ok, "missing entry ok")
	assert.Empty(t, val, "missing entry val")

	cache.Put("k1", "v1")
	val, ok = cache.Get("k1")
	require.True(t, ok, "existing k1 ok")
	assert.Equal(t, "v1", val, "existing k1 val")

	cache.Put("k1", "v2")
	val, ok = cache.Get("k1")
	require.True(t, ok, "existing k2 ok")
	assert.Equal(t, "v2", val, "existing k2 val")

	cache.Delete("k1")
	val, ok = cache.Get("k1")
	assert.False(t, ok, "deleted k1 ok")
	assert.Empty(t, val, "deleted k1 val")
}

func TestTTLCache_Expiration(t *testing.T) {
	clock := newTestClock(time.Date(2026, 8, 12, 22, 9, 0, 0, time.UTC))
	cache, err := NewTTLCache[string, int](
		stringHash,
		withTestOptions[string, int](4, 10*time.Second, time.Hour, clock.Now),
	)
	require.NoError(t, err, "create new ttl cache")

	cache.Put("key", 42)

	clock.Advance(9 * time.Second)
	val, ok := cache.Get("key")
	require.True(t, ok, "existing key ok")
	assert.Equal(t, 42, val, "exising key val")

	clock.Advance(2 * time.Second)
	val, ok = cache.Get("key")
	assert.False(t, ok, "deleted key ok")
	assert.Zero(t, val, "deleted key val")
}

func TestTTLCache_LoadOrStore(t *testing.T) {
	clock := newTestClock(time.Date(2026, 8, 12, 22, 9, 0, 0, time.UTC))
	cache, err := NewTTLCache[string, string](
		stringHash,
		withTestOptions[string, string](4, 10*time.Second, time.Hour, clock.Now),
	)
	require.NoError(t, err, "create new ttl cache")

	actual, loaded := cache.LoadOrStore("k1", "first")
	assert.False(t, loaded, "loaded stored")
	assert.Equal(t, "first", actual, "actual stored")

	actual, loaded = cache.LoadOrStore("k1", "second")
	assert.True(t, loaded, "loaded loaded")
	assert.Equal(t, "first", actual, "actual loaded")

	clock.Advance(11 * time.Second)
	actual, loaded = cache.LoadOrStore("k1", "third")
	assert.False(t, loaded, "expired stored")
	assert.Equal(t, "third", actual, "actual expired")
}

func TestTTLCache_JanitorAndStop(t *testing.T) {
	clock := newTestClock(time.Date(2026, 8, 12, 22, 9, 0, 0, time.UTC))
	cache, err := NewTTLCache[string, int](
		stringHash,
		withTestOptions[string, int](4, 5*time.Second, 20*time.Millisecond, clock.Now),
	)
	require.NoError(t, err, "create new ttl cache")

	cache.Start()
	defer cache.Stop()

	cache.Put("a", 1)
	cache.Put("b", 2)

	clock.Advance(10 * time.Second)

	require.Eventually(t, func() bool {
		total := 0
		cache.shards.RangeShards(func(ts *ttlShard[string, int]) {
			ts.Lock()
			total += len(ts.data)
			ts.Unlock()
		})
		return total == 0
	}, time.Second, 20*time.Millisecond, "janitor should remove expired entries")

	assert.NotPanics(t, func() {
		cache.Stop()
		cache.Stop()
	})
}

func TestTTLCache_Concurrent(t *testing.T) {
	cache, err := NewTTLCache[string, int](
		stringHash,
		withTestOptions[string, int](16, 50*time.Millisecond, 10*time.Millisecond, time.Now),
	)
	require.NoError(t, err)

	cache.Start()
	defer cache.Stop()

	const (
		goroutines = 32
		iterations = 500
		keySpace   = 20
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := range goroutines {
		go func(id int) {
			defer wg.Done()
			for i := range iterations {
				key := fmt.Sprintf("key-%d", i%keySpace)

				switch i % 4 {
				case 0:
					cache.Put(key, id*iterations+i)
				case 1:
					_, _ = cache.Get(key)
				case 2:
					_, _ = cache.LoadOrStore(key, id)
				case 3:
					cache.Delete(key)
				}
			}
		}(g)
	}

	wg.Wait()
}
