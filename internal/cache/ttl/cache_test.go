package cache

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestTTLShard(t *testing.T) {
	const (
		key        = "key"
		expiredKey = "expired"
		defaultTTL = time.Minute
	)
	timeChan := make(chan time.Time, 1)
	now := func() time.Time {
		var zero time.Time
		select {
		case t := <-timeChan:
			return t
		default:
			t.Fatal("no time provided in timeChan: deadlock")
			return zero
		}
	}
	currTime := time.Now()
	expidation := currTime.Add(defaultTTL)

	shard := &ttlShard[string, int]{
		data:       make(map[string]ttlEntry[int]),
		defaultTTL: defaultTTL,
		now:        now,
	}

	t.Run("get: no value", func(t *testing.T) {
		val, ok := shard.get(key)
		assert.False(t, ok, "no value yet")
		assert.Zero(t, val, "zero value")
	})

	t.Run("put", func(t *testing.T) {
		timeChan <- currTime
		shard.put(key, 1)
	})

	t.Run("get: have value", func(t *testing.T) {
		timeChan <- currTime
		val, ok := shard.get(key)
		assert.True(t, ok, "have value")
		assert.Equal(t, 1, val)
	})

	t.Run("put: other value", func(t *testing.T) {
		timeChan <- currTime
		shard.put(key, 2)
	})

	t.Run("get: other value", func(t *testing.T) {
		timeChan <- currTime
		val, ok := shard.get(key)
		assert.True(t, ok, "have other value")
		assert.Equal(t, 2, val)
	})

	t.Run("put: expired", func(t *testing.T) {
		timeChan <- currTime
		shard.put(expiredKey, -1)
	})

	t.Run("get: expired value", func(t *testing.T) {
		timeChan <- expidation
		val, ok := shard.get(expiredKey)
		assert.False(t, ok, "value expired")
		assert.Zero(t, val, "expired value")
	})

	t.Run("delete: have value", func(t *testing.T) {
		shard.delete(key)
	})

	t.Run("get: deleted value", func(t *testing.T) {
		timeChan <- currTime
		val, ok := shard.get(key)
		assert.False(t, ok, "value deleted")
		assert.Zero(t, val, "deleted value")
	})

	t.Run("delete: no value", func(t *testing.T) {
		shard.delete(key)
	})
}

func TestTTLCache_NewTTLCache(t *testing.T) {
	tests := []struct {
		name        string
		hash        func(string) uint64
		defaultTTL  time.Duration
		shardsCount int
		wantErr     bool
	}{
		{
			name:        "success",
			hash:        func(string) uint64 { return 0 },
			defaultTTL:  time.Minute,
			shardsCount: 10,
			wantErr:     false,
		},
		{
			name:        "nil hash",
			hash:        nil,
			defaultTTL:  time.Minute,
			shardsCount: 10,
			wantErr:     true,
		},
		{
			name:        "negative ttl",
			hash:        func(string) uint64 { return 0 },
			defaultTTL:  -time.Minute,
			shardsCount: 10,
			wantErr:     true,
		},
		{
			name:        "zero ttl",
			hash:        func(string) uint64 { return 0 },
			defaultTTL:  0,
			shardsCount: 10,
			wantErr:     true,
		},
		{
			name:        "negative shards count",
			hash:        func(string) uint64 { return 0 },
			defaultTTL:  time.Minute,
			shardsCount: -10,
			wantErr:     true,
		},
		{
			name:        "zero shards count",
			hash:        func(string) uint64 { return 0 },
			defaultTTL:  time.Minute,
			shardsCount: 0,
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache, err := NewTTLCache[string, int](tt.hash, tt.defaultTTL, tt.shardsCount)
			if tt.wantErr {
				assert.Error(t, err)
				assert.Nil(t, cache, "cache")
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, cache, "cache")
			}
		})
	}
}
