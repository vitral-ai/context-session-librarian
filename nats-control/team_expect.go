package control

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type teamExpectation struct {
	Reason string    `json:"reason,omitempty"`
	Until  time.Time `json:"until,omitzero"`
	SetAt  time.Time `json:"set_at,omitzero"`
}

func teamExpectationKey(coordinator, worker string) string {
	return "team-expect." + coordinator + "." + worker
}

func (e teamExpectation) active(agent Agent, now time.Time) bool {
	return !e.SetAt.IsZero() && !agent.TeamLastSent.After(e.SetAt) && (e.Until.IsZero() || now.Before(e.Until))
}

func (s *Service) expectWorker(ctx context.Context, caller string, body []byte, coordinator Agent) (any, error) {
	var request struct {
		Agent  string    `json:"agent"`
		Reason string    `json:"reason,omitempty"`
		Until  time.Time `json:"until,omitempty"`
		Clear  bool      `json:"clear,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if coordinator.Role != "orchestrator" {
		return nil, forbidden("expect requires a coordinator")
	}
	if !isRegisteredName(request.Agent) {
		return nil, invalid("expect requires a registered worker name")
	}
	if err := s.activeAgent(ctx, request.Agent); err != nil {
		return nil, err
	}
	worker, _, err := readState[Agent](ctx, s.state, "agent."+request.Agent)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && (worker.Role != "worker" || !slices.Contains(worker.Coordinators, caller))) {
		return nil, forbidden("expect requires a worker you coordinate")
	}
	if err != nil {
		return nil, err
	}
	now := s.acceptanceTime()
	wasCleared := request.Clear
	if (wasCleared && (request.Reason != "" || !request.Until.IsZero())) ||
		(!wasCleared && (strings.TrimSpace(request.Reason) == "" || len(request.Reason) > 512 ||
			(!request.Until.IsZero() && !request.Until.After(now)))) {
		return nil, invalid("use clear alone or a reason of up to 512 bytes and an optional future until")
	}
	key := teamExpectationKey(caller, request.Agent)
	_, revision, err := readState[teamExpectation](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	value := teamExpectation{}
	if !wasCleared {
		value = teamExpectation{strings.TrimSpace(request.Reason), request.Until.UTC(), now}
	}
	if err := writeState(ctx, s.state, key, value, revision); err != nil {
		return nil, err
	}
	return struct {
		Agent   string    `json:"agent"`
		Reason  string    `json:"reason,omitempty"`
		Until   time.Time `json:"until,omitzero"`
		Cleared bool      `json:"cleared,omitempty"`
	}{request.Agent, value.Reason, value.Until, wasCleared}, nil
}
