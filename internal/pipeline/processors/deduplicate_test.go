package processors

import (
	"context"
	"testing"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockTTLCache struct {
	loadOrStoreFn func(id uuid.UUID, val struct{}) (struct{}, bool)
	calledWithID  uuid.UUID
	calls         int
}

func (m *mockTTLCache) LoadOrStore(id uuid.UUID, val struct{}) (struct{}, bool) {
	m.calls++
	m.calledWithID = id
	return m.loadOrStoreFn(id, val)
}

func TestDeduplicate_Process(t *testing.T) {
	eventID := uuid.New()

	tests := []struct {
		name     string
		loaded   bool
		wantDrop bool
	}{
		{
			name:     "new event",
			loaded:   false,
			wantDrop: false,
		},
		{
			name:     "duplicate event",
			loaded:   true,
			wantDrop: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := &mockTTLCache{
				loadOrStoreFn: func(id uuid.UUID, val struct{}) (struct{}, bool) {
					return struct{}{}, tt.loaded
				},
			}

			proc := NewDeduplicate(cache)
			ev := &event.Event{ID: eventID}

			drop, err := proc.Process(context.Background(), ev)

			require.NoError(t, err, "process")
			assert.Equal(t, tt.wantDrop, drop, "drop")
			assert.Equal(t, 1, cache.calls, "call count")
			assert.Equal(t, eventID, cache.calledWithID, "called event id")
		})
	}
}

func TestDeduplicate_Process_TTLExpiration(t *testing.T) {
	eventID := uuid.New()
	inCache := false

	cache := &mockTTLCache{
		loadOrStoreFn: func(id uuid.UUID, val struct{}) (struct{}, bool) {
			if inCache {
				return struct{}{}, true
			}
			inCache = true
			return struct{}{}, false
		},
	}

	proc := NewDeduplicate(cache)
	ev := &event.Event{ID: eventID}
	ctx := context.Background()

	drop, err := proc.Process(ctx, ev)
	require.NoError(t, err, "process")
	assert.False(t, drop, "drop")

	drop, err = proc.Process(ctx, ev)
	require.NoError(t, err, "process duplicate")
	assert.True(t, drop, "drop duplicate")

	inCache = false

	drop, err = proc.Process(ctx, ev)
	require.NoError(t, err, "ttl expired process event")
	assert.False(t, drop, "tt expired drop event")
}
