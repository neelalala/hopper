package processors

import (
	"context"
	"encoding/json"
	"testing"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func boolPtr(b bool) *bool {
	return &b
}

func TestValidate_Process(t *testing.T) {
	tests := []struct {
		name     string
		cfg      ValidateConfig
		ev       event.Event
		wantDrop bool
	}{
		{
			name: "default config: valid event",
			cfg:  ValidateConfig{},
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid", "test_num": 1}`),
			},
			wantDrop: false,
		},
		{
			name: "default config: nil id",
			cfg:  ValidateConfig{},
			ev: event.Event{
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid", "test_num": 2}`),
			},
			wantDrop: true,
		},
		{
			name: "default config: empty name",
			cfg:  ValidateConfig{},
			ev: event.Event{
				ID:         uuid.New(),
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid", "test_num": 3}`),
			},
			wantDrop: true,
		},
		{
			name: "default config: empty user id",
			cfg:  ValidateConfig{},
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				Properties: json.RawMessage(`{"status": "valid", "test_num": 4}`),
			},
			wantDrop: true,
		},
		{
			name: "default config: invalid properties json",
			cfg:  ValidateConfig{},
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status: "va–-..`),
			},
			wantDrop: true,
		},
		{
			name: "default config: empty properties json",
			cfg:  ValidateConfig{},
			ev: event.Event{
				ID:     uuid.New(),
				Name:   "valid name",
				UserID: "valid user",
			},
			wantDrop: true,
		},
		{
			name: "allow nil id",
			cfg: ValidateConfig{
				DropNilID: boolPtr(false),
			},
			ev: event.Event{
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid"}`),
			},
			wantDrop: false,
		},
		{
			name: "allow empty name",
			cfg: ValidateConfig{
				DropEmptyName: boolPtr(false),
			},
			ev: event.Event{
				ID:         uuid.New(),
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid"}`),
			},
			wantDrop: false,
		},
		{
			name: "allow empty user id",
			cfg: ValidateConfig{
				DropEmptyUserID: boolPtr(false),
			},
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				Properties: json.RawMessage(`{"status": "valid"}`),
			},
			wantDrop: false,
		},
		{
			name: "allow invalid properties json",
			cfg: ValidateConfig{
				DropInalidProperties: boolPtr(false),
			},
			ev: event.Event{
				ID:         uuid.New(),
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status: "va–-..`),
			},
			wantDrop: false,
		},
		{
			name: "allow empty properties json",
			cfg: ValidateConfig{
				DropInalidProperties: boolPtr(false),
			},
			ev: event.Event{
				ID:     uuid.New(),
				Name:   "valid name",
				UserID: "valid user",
			},
			wantDrop: false,
		},
		{
			name: "all checks disabled: completely empty event",
			cfg: ValidateConfig{
				DropNilID:            boolPtr(false),
				DropEmptyName:        boolPtr(false),
				DropEmptyUserID:      boolPtr(false),
				DropInalidProperties: boolPtr(false),
			},
			ev:       event.Event{},
			wantDrop: false,
		},
		{
			name: "explicit true drops invalid event",
			cfg: ValidateConfig{
				DropNilID:            boolPtr(true),
				DropEmptyName:        boolPtr(true),
				DropEmptyUserID:      boolPtr(true),
				DropInalidProperties: boolPtr(true),
			},
			ev: event.Event{
				Name:       "valid name",
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid"}`),
			},
			wantDrop: true,
		},
		{
			name: "one check disabled, another still drops",
			cfg: ValidateConfig{
				DropNilID:     boolPtr(false),
				DropEmptyName: boolPtr(true),
			},
			ev: event.Event{
				UserID:     "valid user",
				Properties: json.RawMessage(`{"status": "valid"}`),
			},
			wantDrop: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewValidate(tt.cfg)
			require.NoError(t, err)

			cpy := tt.ev
			drop, err := p.Process(context.Background(), &cpy)

			assert.Equal(t, tt.wantDrop, drop, "drop")
			assert.NoError(t, err)
			assert.Equal(t, tt.ev, cpy, "event")
		})
	}
}
