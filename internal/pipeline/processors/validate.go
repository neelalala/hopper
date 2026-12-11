package processors

import (
	"context"
	"uuid"

	"github.com/neelalala/hopper/internal/event"
)

type ValidateConfig struct {
	DropNilID            *bool `yaml:"drop_nil_id"`
	DropEmptyName        *bool `yaml:"drop_empty_name"`
	DropEmptyUserID      *bool `yaml:"drop_empty_user_id"`
	DropInalidProperties *bool `yaml:"drop_invalid_properties"`
}

type Validate struct {
	dropNilID             bool
	dropEmptyName         bool
	dropEmptyUserID       bool
	dropInvalidProperties bool
}

func NewValidate(cfg ValidateConfig) (*Validate, error) {
	validate := &Validate{}

	if cfg.DropNilID == nil {
		validate.dropNilID = true
	} else {
		validate.dropNilID = *cfg.DropNilID
	}

	if cfg.DropEmptyName == nil {
		validate.dropEmptyName = true
	} else {
		validate.dropEmptyName = *cfg.DropEmptyName
	}

	if cfg.DropEmptyUserID == nil {
		validate.dropEmptyUserID = true
	} else {
		validate.dropEmptyUserID = *cfg.DropEmptyUserID
	}

	if cfg.DropInalidProperties == nil {
		validate.dropInvalidProperties = true
	} else {
		validate.dropInvalidProperties = *cfg.DropInalidProperties
	}

	return validate, nil
}

func (v *Validate) Process(_ context.Context, ev *event.Event) (drop bool, err error) {
	if v.dropNilID && ev.ID == uuid.Nil() {
		return true, nil
	}

	if v.dropEmptyName && ev.Name == "" {
		return true, nil
	}

	if v.dropEmptyUserID && ev.UserID == "" {
		return true, nil
	}

	if v.dropInvalidProperties && !ev.Properties.IsValid(nil) {
		return true, nil
	}

	return false, nil
}
