package ttl

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOptions(t *testing.T) {
	hash := func(string) uint64 { return 0 }
	currTime := time.Now()
	now := func() time.Time { return currTime }

	cache, err := NewTTLCache(
		hash,
		WithEntryTTL[string, int](time.Second),
		WithShardsCount[string, int](32),
		WithTimeFunc[string, int](now),
	)
	assert.NoError(t, err, "create cache with valid options")
	assert.NotNil(t, cache, "cache")

	assert.Equal(t, time.Second, cache.entryTTL, "default entry ttl")
	assert.Equal(t, 32, cache.shardsCount, "shards count")
	assert.Equal(t, now(), cache.now(), "now function")
	invalidOpts := []struct {
		name string
		fn   func()
	}{
		{name: "negative entry ttl", fn: func() { WithEntryTTL[string, int](-time.Minute) }},
		{name: "zero entry ttl", fn: func() { WithEntryTTL[string, int](0) }},
		{name: "negative shards count", fn: func() { WithShardsCount[string, int](-10) }},
		{name: "zero shards count", fn: func() { WithShardsCount[string, int](0) }},
		{name: "negative janitor interval", fn: func() { WithJanitorInterval[string, int](-time.Minute) }},
		{name: "zero janitor interval", fn: func() { WithJanitorInterval[string, int](0) }},
	}

	for _, tt := range invalidOpts {
		t.Run(tt.name, func(t *testing.T) {
			require.Panics(t, tt.fn)
		})
	}
}
