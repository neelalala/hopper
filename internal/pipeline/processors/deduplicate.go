package processors

import (
	"context"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
)

type Cache interface {
	LoadOrStore(id uuid.UUID, val struct{}) (actual struct{}, loaded bool)
}

type Deduplicate struct {
	cache Cache
}

func NewDeduplicate(cache Cache) *Deduplicate {
	return &Deduplicate{
		cache: cache,
	}
}

func (d *Deduplicate) Process(_ context.Context, ev *event.Event) (drop bool, err error) {
	_, loaded := d.cache.LoadOrStore(ev.ID, struct{}{})
	return loaded, nil
}
