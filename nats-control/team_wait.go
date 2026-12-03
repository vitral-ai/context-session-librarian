package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type teamMessage struct {
	ID          string    `json:"id"`
	At          time.Time `json:"at"`
	Body        string    `json:"body"`
	NeedsAnswer *bool     `json:"needs_answer,omitempty"`
}

func acknowledgementOnly(body string) bool {
	parts := strings.FieldsFunc(strings.ToLower(body), func(r rune) bool {
		return strings.ContainsRune(",.!;:\n", r)
	})
	acknowledged := false
	for _, part := range parts {
		switch strings.Join(strings.Fields(part), " ") {
		case "":
			continue
		case "ok", "okay", "ack", "acknowledged", "noted", "thanks", "thank you", "done", "closed", "received",
			"no reply needed", "no response needed", "no action needed", "need no reply":
			acknowledged = true
		default:
			return false
		}
	}
	return acknowledged
}

func teamNeedsAnswer(body string) bool {
	body = strings.TrimSpace(body)
	if acknowledgementOnly(body) {
		return false
	}
	if strings.HasSuffix(body, "?") {
		return true
	}
	if fields := strings.Fields(body); len(fields) != 0 {
		switch strings.ToUpper(strings.TrimSuffix(fields[0], ":")) {
		case "QUESTION", "DECIDE", "NEED":
			return true
		}
	}
	return false
}

func newTeamMessage(record messageRecord) teamMessage {
	needsAnswer := teamNeedsAnswer(record.Envelope.Body)
	return teamMessage{record.Envelope.ID, record.AcceptedAt, teamPreview(record.Envelope.Body), &needsAnswer}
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
		last = newTeamMessage(message)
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
	if last.NeedsAnswer == nil || (*last.NeedsAnswer && acknowledgementOnly(last.Body)) {
		// Reclassify legacy entries using the full body because the preview
		// can omit substantive content or trailing question punctuation.
		original, _, err := readState[messageRecord](ctx, s.state, "message."+last.ID)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		last = newTeamMessage(original)
	}
	if !*last.NeedsAnswer {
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
