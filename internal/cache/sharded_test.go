package cache

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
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
