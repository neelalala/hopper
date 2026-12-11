package processors

import (
	"context"
	"fmt"

	"github.com/neelalala/hopper/internal/config"
	"github.com/neelalala/hopper/internal/event"
	"gopkg.in/yaml.v3"
)

type Processor interface {
	Process(context.Context, *event.Event) (drop bool, err error)
}

type constructor func(raw yaml.Node) (Processor, error)

type Factory struct {
	constructors map[string]constructor
}

func NewFactory() *Factory {
	return &Factory{
		constructors: make(map[string]constructor),
	}
}

func Register[Config any](f *Factory, name string, fn func(Config) (Processor, error)) {
	f.constructors[name] = func(raw yaml.Node) (Processor, error) {
		var cfg Config

		if raw.Kind != 0 {
			if err := raw.Decode(&cfg); err != nil {
				return nil, fmt.Errorf("decode config: %w", err)
			}
		}
		return fn(cfg)
	}
}

func (f *Factory) Build(configs []config.ProcessorConfig) ([]Processor, error) {
	res := make([]Processor, 0, len(configs))
	for i, cfg := range configs {
		cons, ok := f.constructors[cfg.Type]
		if !ok {
			return nil, fmt.Errorf("build pipeline: [%d] processor constructor not registered", i)
		}
		p, err := cons(cfg.Config)
		if err != nil {
			return nil, fmt.Errorf("build pipeline: [%d] processor creating error: %w", i, err)
		}
		res = append(res, p)
	}

	return res, nil
}
