package control

import (
	"context"
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

type deliverySetting struct {
	Name     string `json:"name,omitempty"`
	Delivery string `json:"delivery"`
}

func (s *Service) deliverySettings(ctx context.Context, caller string, body []byte) (any, error) {
	var request struct {
		Action   string  `json:"action,omitempty"`
		Name     string  `json:"name,omitempty"`
		Delivery *string `json:"delivery,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	name := request.Name
	if caller == "owner" {
		if request.Action != "delivery" || name == "" {
			return nil, invalid("a target agent is required")
		}
	} else {
		if request.Action != "" {
			return nil, invalid("unexpected settings action")
		}
		if name == "" {
			if request.Delivery == nil {
				return nil, invalid("a delivery value or target agent is required")
			}
			name = caller
		}
	}
	if !isRegisteredName(name) {
		return nil, invalid("invalid target agent")
	}
	key := "agent." + name
	target, revision, err := readState[Agent](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) ||
		(err == nil && caller != "owner" && caller != name && !slices.Contains(target.Coordinators, caller)) {
		return nil, missing("agent settings unavailable")
	}
	if err != nil {
		return nil, err
	}
	if err := s.activeAgent(ctx, name); err != nil {
		return nil, err
	}
	if request.Delivery != nil {
		if _, err := deliveryInterval(*request.Delivery); err != nil {
			return nil, invalid(err.Error())
		}
		if target.Delivery != *request.Delivery {
			target.Delivery = *request.Delivery
			if err := writeState(ctx, s.state, key, target, revision); err != nil {
				return nil, err
			}
			target, _, err = readState[Agent](ctx, s.state, key)
			if err != nil {
				return nil, err
			}
			if target.Delivery != *request.Delivery {
				return nil, errors.New("delivery setting readback did not match")
			}
		}
	}
	return deliverySetting{Name: request.Name, Delivery: target.Delivery}, nil
}
