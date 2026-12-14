package processors

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUserAgent_Process(t *testing.T) {
	id := uuid.New()
	name := "test event"
	clientTime := time.Now()
	serverTime := clientTime.Add(time.Second)
	ip := "127.0.0.1"
	properties := json.RawMessage([]byte("{}"))

	ev := event.Event{
		ID:         id,
		Name:       name,
		ClientTime: clientTime,
		ServerTime: serverTime,
		IP:         ip,
		Properties: properties,
	}

	tests := []struct {
		name      string
		userAgent string
		device    string
		os        string
		dropEmpty bool
	}{
		{
			name:      "Chrome on Windows",
			userAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36",
			device:    "Desktop",
			os:        "Windows",
		},
		{
			name:      "Chrome on macOS",
			userAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36",
			device:    "Desktop",
			os:        "MacOS",
		},
		{
			name:      "Chrome on Android",
			userAgent: "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Mobile Safari/537.36",
			device:    "Mobile",
			os:        "Android",
		},

		{
			name:      "Safari on iPhone (iOS 27)",
			userAgent: "Mozilla/5.0 (iPhone; CPU iPhone OS 18_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.0.1 Mobile/15E148 Safari/604.1",
			device:    "Mobile",
			os:        "iOS",
		},

		{
			name:      "Chrome on iPhone",
			userAgent: "Mozilla/5.0 (iPhone; CPU iPhone OS 27_0_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/156.0.8078.54 Mobile/15E148 Safari/604.1",
			device:    "Mobile",
			os:        "iOS",
		},

		{
			name:      "Safari on macOS",
			userAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.0.1 Safari/605.1.15",
			device:    "Desktop",
			os:        "MacOS",
		},

		{
			name:      "Edge on Windows",
			userAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36 Edg/156.0.0.0",
			device:    "Desktop",
			os:        "Windows",
		},

		{
			name:      "Firefox on Windows",
			userAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:159.0) Gecko/20100101 Firefox/159.0",
			device:    "Desktop",
			os:        "Windows",
		},
		{
			name:      "Empty, drop=false",
			userAgent: "",
			dropEmpty: false,
		},
		{
			name:      "Empty, drop=true",
			userAgent: "",
			dropEmpty: true,
		},
		{
			name:      "Not empty, drop=true",
			userAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:159.0) Gecko/20100101 Firefox/159.0",
			device:    "Desktop",
			os:        "Windows",
			dropEmpty: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewUserAgent(UserAgentConfig{DropEmpty: tt.dropEmpty})
			require.NoError(t, err, "create processor")
			require.NotNil(t, p, "processot")

			ev := ev
			ev.Name = tt.name
			ev.UserAgent = tt.userAgent
			drop, err := p.Process(context.Background(), &ev)

			assert.NoError(t, err, "error")

			switch tt.dropEmpty {
			case true:
				assert.Equal(t, tt.userAgent == "", drop, "drop empty user agent")
			case false:
				assert.False(t, drop, "drop")
			}

			assert.Equal(t, tt.device, ev.UserDevice, "device")
			assert.Equal(t, tt.os, ev.UserOS, "os")

			assert.Equal(t, id, ev.ID, "id")
			assert.Equal(t, tt.name, ev.Name, "name")
			assert.Equal(t, clientTime, ev.ClientTime, "client time")
			assert.Equal(t, serverTime, ev.ServerTime, "server time")
			assert.Equal(t, ip, ev.IP, "IP")
			assert.Equal(t, properties, ev.Properties, "properties")
		})
	}
}
