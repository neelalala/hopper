package ttl

import "time"

func WithEntryTTL[K comparable, V any](ttl time.Duration) Option[K, V] {
	if ttl <= 0 {
		panic("cache entry ttl must be positive")
	}
	return func(c *TTLCache[K, V]) {
		c.entryTTL = ttl
	}
}

func WithShardsCount[K comparable, V any](count int) Option[K, V] {
	if count <= 0 {
		panic("shards count must be positive")
	}
	return func(c *TTLCache[K, V]) {
		c.shardsCount = count
	}
}

func WithTimeFunc[K comparable, V any](now func() time.Time) Option[K, V] {
	if now == nil {
		now = time.Now
	}
	return func(c *TTLCache[K, V]) {
		c.now = now
	}
}

func WithJanitorInterval[K comparable, V any](interval time.Duration) Option[K, V] {
	if interval <= 0 {
		panic("janitor interval must be positive")
	}
	return func(c *TTLCache[K, V]) {
		c.janitorInterval = interval
	}
}
