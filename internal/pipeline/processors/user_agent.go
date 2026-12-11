package processors

import (
	"context"

	"github.com/medama-io/go-useragent"
	"github.com/neelalala/hopper/internal/event"
)

type UserAgentConfig struct {
	DropEmpty bool `yaml:"drop_empty"`
}

type UserAgent struct {
	parser    *useragent.Parser
	dropEmpty bool
}

func NewUserAgent(cfg UserAgentConfig) (*UserAgent, error) {
	return &UserAgent{
		parser:    useragent.NewParser(),
		dropEmpty: cfg.DropEmpty,
	}, nil
}

func (ua *UserAgent) Process(_ context.Context, ev *event.Event) (drop bool, err error) {
	if ua.dropEmpty && ev.UserAgent == "" {
		return true, nil
	}
	agent := ua.parser.Parse(ev.UserAgent)

	ev.UserDevice = agent.Device().String()
	ev.UserOS = agent.OS().String()

	return false, nil
}
