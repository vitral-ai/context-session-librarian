package control

import (
	"context"
	"encoding/json"
	"time"
)

func (s *Service) recordTurn(ctx context.Context, caller string, body []byte, agent Agent, revision uint64) (any, error) {
	var event struct {
		State      string          `json:"state"`
		ID         string          `json:"id"`
		At         time.Time       `json:"at"`
		Completion json.RawMessage `json:"completion"`
	}
	if err := decode(body, &event); err != nil {
		return nil, err
	}
	now := s.clock().UTC()
	if (event.State != "running" && event.State != "idle") || !messageID.MatchString(event.ID) ||
		event.At.IsZero() {
		return nil, invalid("invalid turn state event")
	}
	result := sendResult{ID: event.ID, State: event.State}
	// The adapter persists a strictly increasing event timestamp in its
	// FIFO. Replays keep their timestamp and cannot replace a newer event.
	if event.ID == agent.TurnID || !event.At.After(agent.TurnAt) {
		return result, nil
	}
	if event.State == "idle" {
		if err := s.recordTeamTurn(ctx, caller, agent, event.Completion, event.At, now); err != nil {
			return nil, err
		}
	}
	agent.TurnID, agent.TurnAt = event.ID, event.At.UTC()
	if agent.TurnState != event.State {
		agent.TurnState, agent.TurnRecorded = event.State, now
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
	if agent.Role == "worker" && event.State == "idle" && agent.TeamFreeAt.IsZero() {
		s.notifyIndexedTeamWaiting(ctx, caller, agent, now)
	}
	return result, nil
}

func (s *Service) complete(ctx context.Context, caller string, body []byte, agent Agent, revision uint64) (any, error) {
	var request struct {
		Task string    `json:"task,omitempty"`
		With string    `json:"with,omitempty"`
		ID   string    `json:"id,omitempty"`
		At   time.Time `json:"at,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	ordered := request.ID != "" || !request.At.IsZero()
	result := sendResult{ID: request.ID, State: "complete"}
	if ordered {
		if !messageID.MatchString(request.ID) || request.At.IsZero() {
			return nil, invalid("ordered complete requires an event ID and time")
		}
		if request.ID == agent.TurnID || !request.At.After(agent.TurnAt) {
			return result, nil
		}
		agent.TurnID, agent.TurnAt = request.ID, request.At.UTC()
	}
	if err := s.completePairs(ctx, caller, request.With); err != nil {
		return nil, err
	}
	agent.TaskComplete, agent.Status, agent.LastSeen = true, "idle", s.clock().UTC()
	if agent.Role == "worker" {
		agent.TeamFreeAt = agent.LastSeen
	}
	if err := writeState(ctx, s.state, "agent."+caller, agent, revision); err != nil {
		return nil, err
	}
	if ordered {
		return result, nil
	}
	return agent, nil
}
