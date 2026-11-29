package control

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type teamMessage struct {
	ID   string    `json:"id"`
	At   time.Time `json:"at"`
	Body string    `json:"body"`
}

func teamMessageKey(worker, coordinator string) string {
	return "team-last." + worker + "." + coordinator
}

func (s *Service) trackTeamMessage(ctx context.Context, worker, coordinator string, agent Agent, message messageRecord, now time.Time) {
	if err := s.saveAndNotifyTeamWaiting(ctx, worker, coordinator, agent, message, now); err != nil {
		s.config.Logger.Warn("team waiting evaluation deferred", "agent", worker, "coordinator", coordinator, "error", err)
	}
}

func (s *Service) saveAndNotifyTeamWaiting(ctx context.Context, worker, coordinator string, agent Agent, message messageRecord, now time.Time) error {
	key := teamMessageKey(worker, coordinator)
	last, revision, err := readState[teamMessage](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if message.AcceptedAt.After(last.At) {
		last = teamMessage{message.Envelope.ID, message.AcceptedAt, teamPreview(message.Envelope.Body)}
		ttl := max(time.Second, last.At.Add(messageAge).Sub(now))
		if _, err := s.writeExpiring(ctx, key, last, revision, ttl); err != nil {
			return err
		}
	}
	return s.notifyTeamWaiting(ctx, worker, coordinator, agent, last, now)
}

func (s *Service) notifyIndexedTeamWaiting(ctx context.Context, worker string, agent Agent, now time.Time) {
	for _, coordinator := range agent.Coordinators {
		last, _, err := readState[teamMessage](ctx, s.state, teamMessageKey(worker, coordinator))
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err == nil {
			err = s.notifyTeamWaiting(ctx, worker, coordinator, agent, last, now)
		}
		if err != nil {
			s.config.Logger.Warn("team waiting evaluation deferred", "agent", worker, "coordinator", coordinator, "error", err)
		}
	}
}

func (s *Service) notifyTeamWaiting(ctx context.Context, worker, coordinator string, agent Agent, last teamMessage, now time.Time) error {
	if last.ID == "" || agent.TurnState != "idle" || !agent.TeamFreeAt.IsZero() ||
		!now.Before(agent.AdapterSeen.Add(teamOfflineAfter)) {
		return nil
	}
	status, _, err := readState[messageState](ctx, s.state, "msg."+last.ID)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if status.State == "dropped" || status.State == "refused" || status.State == "pending_pair" ||
		status.State == "replied" || !status.Times["replied"].IsZero() {
		return nil
	}
	expectation, _, err := readState[teamExpectation](ctx, s.state, teamExpectationKey(coordinator, worker))
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if expectation.active(agent, now) {
		return nil
	}
	peer, _, err := readState[Agent](ctx, s.state, "agent."+coordinator)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && peer.Role != "orchestrator") {
		return nil
	}
	if err != nil {
		return err
	}
	active, err := s.deliveryAgent(ctx, coordinator)
	if !active || err != nil {
		return err
	}
	body := fmt.Sprintf("waiting on you  %s  %s  %s", worker, teamTime(last.At), teamQuote(last.Body, last.ID))
	id := stableID("team.waiting." + coordinator + "." + worker + "." + last.ID)
	env := serviceEnvelope(id, coordinator, "system", body, now)
	key := "message." + id
	_, _, err = readState[messageRecord](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		record := messageRecord{Envelope: env, AcceptedAt: now, ReadyAt: now, TeamWait: true}
		_, err = s.writeExpiring(ctx, key, record, 0, messageAge)
	}
	if err != nil {
		return err
	}
	return s.recordServiceMessage(ctx, env)
}
