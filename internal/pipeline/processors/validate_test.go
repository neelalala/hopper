package processors

import (
	"context"
	"encoding/json"
	"testing"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
	"github.com/stretchr/testify/assert"
)

func TestValidate_Process(t *testing.T) {
	p := NewValidate()

	tests := []struct {
		name     string
		ev       event.Event
		wantDrop bool
	}{
		{
			name: "valid",
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage([]byte(`{"status": "valid", "test_num": 1}`)),
			},
			wantDrop: false,
		},
		{
			name: "nil id",
			ev: event.Event{
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage([]byte(`{"status": "valid", "test_num": 2}`)),
			},
			wantDrop: true,
		},
		{
			name: "empty name",
			ev: event.Event{
				ID:         uuid.New(),
				UserID:     "valid user",
				Properties: json.RawMessage([]byte(`{"status": "valid", "test_num": 3}`)),
			},
			wantDrop: true,
		},
		{
			name: "empty user id",
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				Properties: json.RawMessage([]byte(`{"status": "valid", "test_num": 4}`)),
			},
			wantDrop: true,
		},
		{
			name: "invalid properties json",
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage([]byte(`{"status: "va–-..`)),
			},
			wantDrop: true,
		},
		{
			name: "empty properties json",
			ev: event.Event{
				ID:     uuid.New(),
				Name:   "valid name",
				UserID: "valid user",
			},
			wantDrop: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cpy := tt.ev
			drop, err := p.Process(context.Background(), &cpy)

			assert.Equal(t, tt.wantDrop, drop, "drop")
			assert.NoError(t, err)

			assert.Equal(t, tt.ev, cpy, "event")
		})
	}
}
