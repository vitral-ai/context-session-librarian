package control

import (
	"context"
	"time"
)

func (s *Service) recordTurn(ctx context.Context, caller string, body []byte, agent Agent, revision uint64) (any, error) {
	var event struct {
		State string    `json:"state"`
		ID    string    `json:"id"`
		At    time.Time `json:"at"`
	}
	if err := decode(body, &event); err != nil {
		return nil, err
	}
	now := s.clock().UTC()
	if (event.State != "running" && event.State != "idle") || !messageID.MatchString(event.ID) ||
		event.At.IsZero() || event.At.After(now.Add(time.Minute)) {
		return nil, invalid("invalid turn state event")
	}
	result := sendResult{ID: event.ID, State: event.State}
	// The adapter persists a strictly increasing event timestamp in its
	// FIFO. Replays keep their timestamp and cannot replace a newer event.
	if event.ID == agent.TurnID || !event.At.After(agent.TurnAt) {
		return result, nil
	}
	agent.TurnID, agent.TurnAt = event.ID, event.At.UTC()
	if agent.TurnState != event.State {
		agent.TurnState, agent.TurnRecorded, agent.TurnSince = event.State, now, agent.TurnAt
	}
	agent.LastSeen = now
	agent.AdapterSeen = now
	if event.State == "running" {
		agent.Status, agent.TaskComplete, agent.TeamFreeAt = "working", false, time.Time{}
	} else {
		agent.Status = "idle"
	}
	if err := writeState(ctx, s.state, "agent."+caller, agent, revision); err != nil {
		return nil, err
	}
	return result, nil
}
