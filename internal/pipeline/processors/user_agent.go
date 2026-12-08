package processors

import (
	"context"

	"github.com/medama-io/go-useragent"
	"github.com/neelalala/hopper/internal/event"
)

type UserAgent struct {
	parser *useragent.Parser
}

func NewUserAgent() *UserAgent {
	return &UserAgent{
		parser: useragent.NewParser(),
	}
}

func (ua *UserAgent) Process(_ context.Context, ev *event.Event) (drop bool, err error) {
	if ev.UserAgent == "" {
		return
	}
	agent := ua.parser.Parse(ev.UserAgent)

	ev.UserDevice = agent.Device().String()
	ev.UserOS = agent.OS().String()

	return
}
