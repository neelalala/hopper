package cache

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/neelalala/hopper/internal/cache/internal/sharded"
)

type ttlEntry[V any] struct {
	value      V
	expiration time.Time
}

type ttlShard[K comparable, V any] struct {
	sync.Mutex
	data map[K]ttlEntry[V]

	defaultTTL time.Duration
	now        func() time.Time
}

func (s *ttlShard[K, V]) get(key K) (V, bool) {
	s.Lock()
	defer s.Unlock()

	return s.unsafeGet(key)
}

func (s *ttlShard[K, V]) unsafeGet(key K) (V, bool) {
	var zero V

	entry, ok := s.data[key]
	if !ok {
		return zero, false
	}

	if !entry.expiration.After(s.now()) {
		delete(s.data, key)
		return zero, false
	}
	return entry.value, true
}

func (s *ttlShard[K, V]) put(key K, val V) {
	s.Lock()
	defer s.Unlock()

	s.unsafePut(key, val)
}

func (s *ttlShard[K, V]) unsafePut(key K, val V) {
	s.data[key] = ttlEntry[V]{
		value:      val,
		expiration: s.now().Add(s.defaultTTL),
	}
}

func (s *ttlShard[K, V]) delete(key K) {
	s.Lock()
	defer s.Unlock()

	delete(s.data, key)
}

type TTLCache[K comparable, V any] struct {
	defaultTTL time.Duration

	shards *sharded.Sharded[K, *ttlShard[K, V]]
	done   chan struct{}
	once   sync.Once
}

func NewTTLCache[K comparable, V any](hash func(K) uint64, defaultTTL time.Duration, shardsCount int) (*TTLCache[K, V], error) {
	if defaultTTL <= 0 {
		return nil, errors.New("default ttl must be positive")
	}

	shardedCache, err := sharded.NewSharded(shardsCount, hash, func() *ttlShard[K, V] {
		return &ttlShard[K, V]{
			data:       make(map[K]ttlEntry[V]),
			defaultTTL: defaultTTL,
			now:        time.Now,
		}
	})
	if err != nil {
		return nil, fmt.Errorf("create ttl cache: %w", err)
	}

	return &TTLCache[K, V]{
		defaultTTL: defaultTTL,
		shards:     shardedCache,
		done:       make(chan struct{}),
	}, nil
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
	return val, true
}
