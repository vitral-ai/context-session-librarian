package control

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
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

var expectationDeadline = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func teamExpectationKey(coordinator, worker string) string {
	return "team-expect." + coordinator + "." + worker
}

func (e teamExpectation) active(agent Agent, now time.Time) bool {
	return !e.SetAt.IsZero() && !agent.TeamLastSent.After(e.SetAt) && (e.Until.IsZero() || now.Before(e.Until))
}

func (s *Service) expectWorker(ctx context.Context, caller string, body []byte, coordinator Agent) (any, error) {
	var request struct {
		Agent  string          `json:"agent"`
		Reason string          `json:"reason,omitempty"`
		Until  json.RawMessage `json:"until,omitempty"`
		Clear  bool            `json:"clear,omitempty"`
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
	wasCleared := request.Clear
	reason := strings.TrimSpace(request.Reason)
	if (wasCleared && (request.Reason != "" || request.Until != nil)) ||
		(!wasCleared && (reason == "" || len(request.Reason) > 512)) {
		return nil, invalid("use clear alone or a reason of up to 512 bytes and an optional future until")
	}
	var until time.Time
	if request.Until != nil {
		var timestamp string
		if err := json.Unmarshal(request.Until, &timestamp); err != nil || !expectationDeadline.MatchString(timestamp) {
			return nil, invalid("until must be a future RFC3339 timestamp")
		}
		until, err = time.Parse(time.RFC3339, timestamp)
		if err != nil || !until.After(s.clock()) {
			return nil, invalid("until must be a future RFC3339 timestamp")
		}
	}
	key := teamExpectationKey(caller, request.Agent)
	_, revision, err := readState[teamExpectation](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	value := teamExpectation{}
	if !wasCleared {
		value = teamExpectation{reason, until.UTC(), s.acceptanceTime()}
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
