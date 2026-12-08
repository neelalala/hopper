package ttl

import (
	"fmt"
	"sync"
	"time"

	"github.com/neelalala/hopper/internal/cache/internal/sharded"
)

const (
	DefaultEntryTTL        = time.Minute
	DefaultJanitorInterval = time.Minute
	DefaultShardsCount     = 64
)

type Option[K comparable, V any] func(*TTLCache[K, V])

type TTLCache[K comparable, V any] struct {
	shardsCount int
	now         func() time.Time

	entryTTL        time.Duration
	janitorInterval time.Duration

	shards *sharded.Sharded[K, *ttlShard[K, V]]
	done   chan struct{}
	once   sync.Once
}

func NewTTLCache[K comparable, V any](hash func(K) uint64, opts ...Option[K, V]) (*TTLCache[K, V], error) {
	ttlCache := &TTLCache[K, V]{
		shardsCount:     DefaultShardsCount,
		entryTTL:        DefaultEntryTTL,
		janitorInterval: DefaultJanitorInterval,
		now:             time.Now,
		done:            make(chan struct{}),
	}

	for _, opt := range opts {
		opt(ttlCache)
	}

	shardedCache, err := sharded.NewSharded(ttlCache.shardsCount, hash, func() *ttlShard[K, V] {
		return &ttlShard[K, V]{
			data:       make(map[K]ttlEntry[V]),
			defaultTTL: ttlCache.entryTTL,
			now:        ttlCache.now,
		}
	})
	if err != nil {
		return nil, fmt.Errorf("create ttl cache: %w", err)
	}

	ttlCache.shards = shardedCache

	return ttlCache, nil
}

func (c *TTLCache[K, V]) Get(key K) (V, bool) {
	return c.shards.GetShard(key).get(key)
}

func (c *TTLCache[K, V]) Put(key K, val V) {
	c.shards.GetShard(key).put(key, val)
}

func (c *TTLCache[K, V]) Delete(key K) {
	c.shards.GetShard(key).delete(key)
}

func (c *TTLCache[K, V]) LoadOrStore(key K, val V) (actual V, loaded bool) {
	shard := c.shards.GetShard(key)

	shard.Lock()
	defer shard.Unlock()

	if actual, loaded = shard.unsafeGet(key); loaded {
		return
	}

	shard.unsafePut(key, val)
	return val, false
}

func (c *TTLCache[K, V]) Start() {
	go c.startJanotor()
}

func (c *TTLCache[K, V]) Stop() {
	c.once.Do(func() {
		close(c.done)
	})
}

func (c *TTLCache[K, V]) startJanotor() {
	ticker := time.NewTicker(c.janitorInterval)

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			c.shards.RangeShards(func(ts *ttlShard[K, V]) {
				ts.deleteExpired()
			})
		}
	}
}
