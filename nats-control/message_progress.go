package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func progressRank(stage string) int {
	switch stage {
	case "queued":
		return 1
	case "delivered":
		return 2
	case "woken":
		return 3
	case "acked":
		return 4
	case "replied":
		return 5
	}
	return 0
}

// ackedOrLater reports whether the message was ACKed, even if it has since
// progressed (replied) or was dropped after an ACK.
func (state messageState) ackedOrLater() bool {
	return progressRank(state.State) >= progressRank("acked") || !state.Times["acked"].IsZero()
}

func (state messageState) timestamps(acceptedAt time.Time) map[string]time.Time {
	times := make(map[string]time.Time, len(state.Times)+2)
	for stage, at := range state.Times {
		times[stage] = at
	}
	if progressRank(state.State) > 0 {
		if times["queued"].IsZero() && !acceptedAt.IsZero() {
			times["queued"] = acceptedAt
		}
		if times[state.State].IsZero() && !state.At.IsZero() {
			times[state.State] = state.At
		}
	}
	return times
}

type deliveryReceipt struct {
	sendResult
	Times map[string]time.Time `json:"times,omitempty"`
	Kind  string               `json:"kind,omitempty"`
}

func (r messageRecord) receipt(state string, times map[string]time.Time) deliveryReceipt {
	return deliveryReceipt{sendResult{r.Envelope.ID, state}, times, r.Envelope.messagePurpose()}
}

func (s *Service) recordMessageProgress(ctx context.Context, entry messageRecord, stage string, now time.Time) (deliveryReceipt, error) {
	id := entry.Envelope.ID
	key := "msg." + id
	state, revision, err := readState[messageState](ctx, s.state, key)
	if err != nil {
		return deliveryReceipt{}, err
	}
	times := state.timestamps(entry.AcceptedAt)
	if entry.CheckCaller != "" {
		if stage == "woken" {
			return deliveryReceipt{}, invalid("delivery checks do not wake an agent")
		}
		if stage == "acked" && times["delivered"].IsZero() {
			return deliveryReceipt{}, invalid("check must be delivered before acknowledgement")
		}
	}
	if progressRank(state.State) > 0 && times[stage].IsZero() {
		if progressRank(stage) > progressRank(state.State) {
			if !now.After(state.At) {
				now = state.At.Add(time.Nanosecond)
			}
			state.State, state.At = stage, now
		}
		times[stage] = now
		state.Times = times
		state.Handoff = ""
		ttl := max(time.Second, later(entry.AcceptedAt, entry.SettleReleasedAt).Add(messageAge).Sub(now))
		if _, err := s.writeExpiring(ctx, key, state, revision, ttl); err != nil {
			return deliveryReceipt{}, err
		}
	}
	return entry.receipt(state.State, times), nil
}

func (s *Service) markReplyReceived(ctx context.Context, reply Envelope) error {
	if reply.Kind != "reply" || reply.ReplyTo == nil {
		return nil
	}
	parent, _, err := readState[messageRecord](ctx, s.state, "message."+*reply.ReplyTo)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil // Retained archive parents have no mutable receipt record.
	}
	if err != nil {
		return err
	}
	if parent.Envelope.To != reply.From || parent.Envelope.From != reply.To || !parent.HeldUntil.IsZero() {
		return nil
	}
	_, err = s.recordMessageProgress(ctx, parent, "replied", s.clock().UTC())
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil // The parent receipt can age out before its envelope.
	}
	return err
}

func (s *Service) noticeQueued(ctx context.Context, entries []messageEntry, now time.Time, snapshot *deliverySnapshot) error {
	const delay = 10 * time.Minute
	candidates := make(map[string]messageRecord)
	existing := make(map[string]bool)
	for _, entry := range entries {
		env := entry.record.Envelope
		if env.Kind == "system" && entry.record.Sequence != 0 {
			existing[env.ID] = true
		}
		if pendingConversationMessage(entry.record) {
			candidates[env.ID] = entry.record
		}
	}
	for id := range candidates {
		if existing[expiredNoticeID(id)] {
			delete(candidates, id)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	enabled := make(map[string]bool)
	published := make(map[uint64]time.Time)
	sessions := make(map[string]PairSession)
	visit := func(entry jetstream.KeyValueEntry) error {
		id := strings.TrimPrefix(entry.Key(), "msg.")
		record, found := candidates[id]
		if !found {
			return nil
		}
		var state messageState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			return err
		}
		env := record.Envelope
		if expiredAt := state.Times["expired"]; !expiredAt.IsZero() {
			if s.config.DisableDeliveryExpiry {
				return nil
			}
			return s.noticeExpiredDelivery(ctx, env, expiredAt)
		}
		if state.State != "queued" {
			return nil
		}
		if !s.config.DisableDeliveryExpiry && state.Handoff == "" {
			expired, err := s.deliveryExpired(ctx, record, sessions, now)
			if err != nil {
				return err
			}
			if expired {
				expiredAt, err := s.expireDelivery(ctx, record, state, entry.Revision(), now)
				if err != nil {
					return err
				}
				return s.noticeExpiredDelivery(ctx, env, expiredAt)
			}
		}
		if existing[stableID("queued-notice."+id)] || now.Before(record.ReadyAt.Add(delay)) || now.Before(state.At.Add(delay)) {
			return nil
		}
		// Grouped items share the digest sequence. Its broker timestamp
		// measures when the adapter could first take the actual delivery.
		at, checked := published[record.Sequence]
		if !checked {
			msg, err := s.stream.GetMsg(ctx, record.Sequence)
			if err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
				return err
			}
			if err == nil {
				at = msg.Time
			}
			published[record.Sequence] = at
		}
		if at.IsZero() || now.Before(at.Add(delay)) {
			return nil
		}
		for _, agent := range []string{env.From, env.To} {
			active, checked := enabled[agent]
			if !checked {
				var err error
				active, err = s.deliveryAgent(ctx, agent)
				if err != nil {
					return err
				}
				enabled[agent] = active
			}
			if !active {
				return nil
			}
		}
		body := fmt.Sprintf("Message %s not delivered to %s for 10 min; its adapter may be down.", id, env.To)
		notice := serviceEnvelope(stableID("queued-notice."+id), env.From, "system", body, now)
		return s.recordServiceMessage(ctx, notice)
	}
	if snapshot != nil {
		return s.visitQueuedReceipts(ctx, snapshot, candidates, visit)
	}
	return s.visitQueuedReceipts(ctx, nil, candidates, func(entry jetstream.KeyValueEntry) error {
		id := strings.TrimPrefix(entry.Key(), "msg.")
		return s.withDeliveryLock(ctx, "delivery_notice_commit", func() error {
			if !s.messageIndex.noticeCurrent(id, candidates[id], entry.Revision()) {
				return nil
			}
			// Session state and active identity can change between commits.
			clear(sessions)
			clear(enabled)
			return visit(entry)
		})
	})
}
