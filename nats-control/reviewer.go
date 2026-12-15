package control

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/nats-io/nats.go/jetstream"
)

func (s *Service) setReviewer(ctx context.Context, name string, caller Agent, body []byte) (any, error) {
	if caller.Role != "orchestrator" {
		return nil, forbidden("set-reviewer requires an orchestrator")
	}
	var request struct{ Name string }
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return nil, err
	}
	key := "agent." + request.Name
	reviewer, revision, err := readState[Agent](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("reviewer agent is unavailable")
	}
	if err != nil {
		return nil, err
	}
	if !slices.Contains(reviewer.ReviewerBy, name) {
		reviewer.Reviewer = true
		reviewer.ReviewerBy = append(reviewer.ReviewerBy, name)
		s.invalidateHierarchy("roster_write", key)
		if err := writeState(ctx, s.state, key, reviewer, revision); err != nil {
			return nil, err
		}
	}
	return struct {
		Name     string `json:"name"`
		Reviewer bool   `json:"reviewer"`
	}{request.Name, true}, nil
}

func (s *Service) copyReviewSummary(ctx context.Context, env Envelope) error {
	if (env.Kind != "message" && env.Kind != "reply") || env.MessageKind == "dialog" {
		return nil
	}
	line := strings.TrimSpace(env.Body)
	if pos := strings.IndexAny(line, "\r\n\u0085\u2028\u2029"); pos != -1 {
		line = line[:pos]
	}
	words := strings.Fields(line)
	if len(words) == 0 || (words[0] != "READY" && words[0] != "APPROVE" && words[0] != "CHANGES") {
		return nil
	}
	from, _, err := readState[Agent](ctx, s.state, "agent."+env.From)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	to, _, err := readState[Agent](ctx, s.state, "agent."+env.To)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	recipients := make(map[string]bool)
	for _, pair := range [][2]Agent{{from, to}, {to, from}} {
		worker, reviewer := pair[0], pair[1]
		if worker.Role == "worker" && reviewer.Reviewer {
			for _, coordinator := range worker.Coordinators {
				if slices.Contains(reviewer.ReviewerBy, coordinator) {
					recipients[coordinator] = true
				}
			}
		}
	}
	prefix := fmt.Sprintf("%s → %s (%s) ", env.From, env.To, env.ID[:8])
	limit := maxBody - len(prefix)
	if len(line) > limit {
		for !utf8.RuneStart(line[limit]) {
			limit--
		}
		line = line[:limit]
	}
	for coordinator := range recipients {
		if coordinator == env.From || coordinator == env.To {
			continue
		}
		active, err := s.deliveryAgent(ctx, coordinator)
		if err != nil {
			return err
		}
		if !active {
			continue
		}
		id := stableID("review-summary." + env.ID + "." + coordinator)
		notice := serviceEnvelope(id, coordinator, "system", prefix+line, s.clock().UTC())
		if err := s.recordServiceMessage(ctx, notice); err != nil {
			return err
		}
	}
	return nil
}
