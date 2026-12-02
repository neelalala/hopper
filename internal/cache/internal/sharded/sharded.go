package sharded

import (
	"errors"
)

type Sharded[K comparable, S any] struct {
	shards []S
	hash   func(K) uint64
}

func NewSharded[K comparable, S any](
	shardCount int,
	hash func(K) uint64,
	newShard func() S,
) (*Sharded[K, S], error) {
	if shardCount <= 0 {
		return nil, errors.New("shard count must be positive")
	}

	if hash == nil {
		return nil, errors.New("hash function must be not nil")
	}

	if newShard == nil {
		return nil, errors.New("newShard function must be not nil")
	}

	shards := make([]S, shardCount)
	for i := range shardCount {
		shards[i] = newShard()
	}

	return &Sharded[K, S]{
		shards: shards,
		hash:   hash,
	}, nil
}

func (c *Sharded[K, S]) GetShard(key K) S {
	hash := c.hash(key)

	return c.shards[hash%uint64(len(c.shards))]
}

func (c *Sharded[K, S]) RangeShards(fn func(S)) {
	for _, shard := range c.shards {
		fn(shard)
	}
}
