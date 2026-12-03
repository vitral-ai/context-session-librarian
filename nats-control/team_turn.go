package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type turnCompletion struct {
	Provider     string    `json:"provider"`
	TurnID       string    `json:"turn_id"`
	HandoffID    string    `json:"handoff_id"`
	IncomingIDs  []string  `json:"incoming_ids"`
	StartedAt    time.Time `json:"started_at"`
	DurationMS   *int64    `json:"duration_ms"`
	ToolActivity *bool     `json:"tool_activity"`
	FinalText    string    `json:"final_text"`
}

type teamTurnEvidence struct {
	ObservedAt time.Time `json:"observed_at"`
	TurnID     string    `json:"turn_id"`
	HandoffID  string    `json:"handoff_id"`
	Preview    string    `json:"preview,omitempty"`
	Short      bool      `json:"short,omitempty"`
	Refused    bool      `json:"refused,omitempty"`
}

func refusedTurn(text string) bool {
	text = strings.ToLower(strings.TrimSpace(text))
	if strings.HasPrefix(text, "blocked") {
		return true
	}
	for _, phrase := range []string{"not named", "delegation does not", "cannot act"} {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	return false
}

// An unsupported or ambiguous completion is ordinary idle. Only storage
// failures are retryable, so malformed optional evidence cannot stall the FIFO.
func (s *Service) recordTeamTurn(ctx context.Context, caller string, agent Agent, body json.RawMessage, ended, observed time.Time) error {
	if len(body) == 0 || agent.Role != "worker" || agent.CLI != "codex" {
		return nil
	}
	var completion turnCompletion
	if json.Unmarshal(body, &completion) != nil || completion.Provider != agent.CLI ||
		!messageID.MatchString(completion.TurnID) || !messageID.MatchString(completion.HandoffID) ||
		len(completion.IncomingIDs) != 1 || !messageID.MatchString(completion.IncomingIDs[0]) ||
		completion.StartedAt.IsZero() || completion.StartedAt.After(ended) || len(completion.FinalText) > 1024 {
		return nil
	}
	key := "message." + completion.IncomingIDs[0]
	original, revision, err := readState[messageRecord](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	env := original.Envelope
	purpose := env.messagePurpose()
	if env.To != caller || (purpose != "task" && purpose != "dialog") ||
		!slices.Contains(agent.Coordinators, env.From) || original.Sequence == 0 || original.TeamTurn != nil {
		return nil
	}
	if completion.HandoffID != env.ID {
		batch, _, err := readState[messageRecord](ctx, s.state, "message."+completion.HandoffID)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if batch.Sequence != original.Sequence || batch.Envelope.Kind != "digest" || batch.Envelope.To != caller ||
			!slices.ContainsFunc(batch.Envelope.Items, func(item Envelope) bool { return item.ID == env.ID }) {
			return nil
		}
	}
	short := completion.DurationMS != nil && *completion.DurationMS >= 0 && *completion.DurationMS <= 15_000 &&
		completion.ToolActivity != nil && !*completion.ToolActivity
	original.TeamTurn = &teamTurnEvidence{
		ObservedAt: later(observed, s.lastAccepted), TurnID: completion.TurnID, HandoffID: completion.HandoffID,
		Preview: teamPreview(completion.FinalText), Short: short, Refused: refusedTurn(completion.FinalText),
	}
	ttl := max(time.Second, original.AcceptedAt.Add(messageAge).Sub(observed))
	_, err = s.writeExpiring(ctx, key, original, revision, ttl)
	return err
}

type teamNotActing struct {
	id   string
	line string
}

func (s *Service) teamNotActing(ctx context.Context, entries []messageEntry, member map[[2]string]bool) (map[string][]teamNotActing, error) {
	reported := make(map[string]bool)
	outgoing := make(map[string][]time.Time)
	for _, entry := range entries {
		record := entry.record
		for _, id := range record.TeamNotActing {
			reported[id] = true
		}
		if record.Envelope.messagePurpose() != "" {
			name := record.Envelope.From
			outgoing[name] = append(outgoing[name], record.AcceptedAt)
		}
	}
	ready := make(map[string][]teamNotActing)
	for _, entry := range entries {
		record := entry.record
		env, completion := record.Envelope, record.TeamTurn
		if completion == nil || reported[env.ID] || !member[[2]string{env.To, env.From}] {
			continue
		}
		if !completion.Refused {
			// Use the acceptance and completion observations from control's
			// clock. This deliberately includes any outbound work before the
			// native start, rather than guessing across provider clock skew.
			sends := outgoing[env.To]
			position := sort.Search(len(sends), func(i int) bool { return !sends[i].Before(record.AcceptedAt) })
			if !completion.Short || position < len(sends) && !sends[position].After(completion.ObservedAt) {
				continue
			}
		}
		state, _, err := readState[messageState](ctx, s.state, "msg."+env.ID)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if state.Times["delivered"].IsZero() || state.Times["acked"].IsZero() ||
			!state.Times["expired"].IsZero() {
			continue
		}
		quote := "last: " + teamQuote(completion.Preview, env.ID)
		ready[env.From] = append(ready[env.From], teamNotActing{env.ID, teamLine("not acting", env.To, completion.ObservedAt, quote)})
	}
	return ready, nil
}
