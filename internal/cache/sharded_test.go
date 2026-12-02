package cache

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockShard struct {
	val int
}

func TestSharded_NewSharded(t *testing.T) {
	tests := []struct {
		name       string
		shardCount int
		hash       func(string) uint64
		newShard   func() mockShard
		wantErr    bool
	}{
		{
			name:       "success",
			shardCount: 10,
			hash: func(key string) uint64 {
				r, _ := strconv.ParseUint(key, 10, 64)
				return r
			},
			newShard: func() mockShard {
				return mockShard{}
			},
			wantErr: false,
		},
		{
			name:       "negative shard count",
			shardCount: -10,
			hash: func(key string) uint64 {
				r, _ := strconv.ParseUint(key, 10, 64)
				return r
			},
			newShard: func() mockShard {
				return mockShard{}
			},
			wantErr: true,
		},
		{
			name:       "zero shard count",
			shardCount: 0,
			hash: func(key string) uint64 {
				r, _ := strconv.ParseUint(key, 10, 64)
				return r
			},
			newShard: func() mockShard {
				return mockShard{}
			},
			wantErr: true,
		},
		{
			name:       "nil hash",
			shardCount: 10,
			hash:       nil,
			newShard: func() mockShard {
				return mockShard{}
			},
			wantErr: true,
		},
		{
			name:       "nil new shard",
			shardCount: 10,
			hash: func(key string) uint64 {
				r, _ := strconv.ParseUint(key, 10, 64)
				return r
			},
			newShard: nil,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sharded, err := NewSharded(tt.shardCount, tt.hash, tt.newShard)
			if tt.wantErr {
				assert.Error(t, err, "wanted error")
				assert.Nil(t, sharded, "sharded must be nil")
			} else {
				assert.NoError(t, err, "wanted no error")
				assert.NotNil(t, sharded, "sharded must be not nil")
			}
		})
	}
}

func TestSharded_GetShard(t *testing.T) {
	mockHash := func(s string) uint64 {
		hash, err := strconv.ParseUint(s, 10, 64)
		require.NoError(t, err, "mock hash")
		return hash
	}

	mockNewShard := func() *mockShard {
		return &mockShard{}
	}

	sharded, err := NewSharded(3, mockHash, mockNewShard)
	require.NoError(t, err, "create new sharded")
	require.NotNil(t, sharded, "sharded")

	tests := []struct {
		name        string
		key         string
		expectedVal int
	}{
		{
			name:        "first shard",
			key:         "0",
			expectedVal: 0,
		},

		{
			name:        "second shard",
			key:         "1",
			expectedVal: 0,
		},

		{
			name:        "third shard",
			key:         "2",
			expectedVal: 0,
		},

		{
			name:        "first shard again",
			key:         "0",
			expectedVal: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shard := sharded.GetShard(tt.key)
			assert.Equal(t, tt.expectedVal, shard.val, "shard value")
			shard.val++
		})
	}
}
