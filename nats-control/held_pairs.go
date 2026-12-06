package control

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const pairHold = 24 * time.Hour

type approvalRequest struct {
	At         time.Time `json:"at"`
	From       string    `json:"from"`
	To         string    `json:"to"`
	Recipients []string  `json:"recipients"`
}

type pendingPair struct {
	From      string    `json:"from"`
	To        string    `json:"to"`
	Count     int       `json:"count"`
	ExpiresAt time.Time `json:"expires_at"`
}

func pairDenialKey(a, b string) string {
	return "pair-denial." + min(a, b) + "." + max(a, b)
}

func (s *Service) requestPairApproval(ctx context.Context, entry messageEntry, now time.Time) error {
	record := entry.record
	if !now.Before(record.HeldUntil) {
		return nil
	}
	env := record.Envelope
	key := "pair-request." + min(env.From, env.To) + "." + max(env.From, env.To)
	if record.HeldApproval != nil {
		return s.publishPairApproval(ctx, key, *record.HeldApproval)
	}
	request, revision, err := readState[approvalRequest](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && !now.Before(request.At.Add(pairHold))) {
		request = approvalRequest{At: now, From: env.From, To: env.To}
		for _, name := range []string{env.From, env.To} {
			agent, _, err := readState[Agent](ctx, s.state, "agent."+name)
			if err != nil {
				return err
			}
			if agent.Role == "orchestrator" {
				request.Recipients = append(request.Recipients, name)
			}
			request.Recipients = append(request.Recipients, agent.Coordinators...)
		}
		owner, _, lookupErr := readState[string](ctx, s.state, noticeRecipientKey)
		if lookupErr != nil && !errors.Is(lookupErr, jetstream.ErrKeyNotFound) {
			return lookupErr
		}
		if owner != "" {
			request.Recipients = append(request.Recipients, owner)
		}
		slices.Sort(request.Recipients)
		request.Recipients = slices.Compact(request.Recipients)
		_, err = s.writeExpiring(ctx, key, request, revision, messageAge)
	}
	if err != nil {
		return err
	}
	record.HeldApproval = &request
	if _, err := s.writeExpiring(ctx, "message."+env.ID, record, entry.revision, messageAge); err != nil {
		return err
	}
	return s.publishPairApproval(ctx, key, request)
}

func pairApprovalNoticeID(key string, request approvalRequest, recipient string) string {
	return stableID(key + "." + request.At.Format(time.RFC3339Nano) + "." + recipient)
}

func (s *Service) publishPairApproval(ctx context.Context, key string, request approvalRequest) error {
	body := fmt.Sprintf("Pair %s -> %s is awaiting approval. Approve with: csl agents allow %s %s", request.From, request.To, request.From, request.To)
	for _, recipient := range request.Recipients {
		active, err := s.deliveryAgent(ctx, recipient)
		if err != nil {
			return err
		}
		if !active {
			continue
		}
		id := pairApprovalNoticeID(key, request, recipient)
		notice := serviceEnvelope(id, recipient, "system", body, request.At)
		notice.Urgency = "urgent"
		if err := s.recordServiceMessage(ctx, notice); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) listHeldPairs(ctx context.Context, caller string) ([]pendingPair, error) {
	entries, err := s.heldMessages(ctx, "", "")
	if err != nil {
		return nil, err
	}
	now := s.clock()
	pending := make([]pendingPair, 0)
	index := make(map[[2]string]int)
	unmanaged := make(map[[2]string]bool)
	for _, entry := range entries {
		if !now.Before(entry.record.HeldUntil) {
			continue
		}
		env := entry.record.Envelope
		key := [2]string{env.From, env.To}
		if unmanaged[key] {
			continue
		}
		if position, ok := index[key]; ok {
			pending[position].Count++
			continue
		}
		managed, err := s.managesPair(ctx, caller, env.From, env.To)
		if err != nil {
			return nil, err
		}
		if !managed {
			unmanaged[key] = true
			continue
		}
		index[key] = len(pending)
		pending = append(pending, pendingPair{env.From, env.To, 1, entry.record.HeldUntil})
	}
	return pending, nil
}

func (s *Service) advanceHeldPairs(ctx context.Context, entries []messageEntry, now time.Time, a, b string) error {
	if s.config.VerifyPairs == nil {
		return nil
	}
	held := make([]messageEntry, 0)
	for _, entry := range entries {
		env := entry.record.Envelope
		if !entry.record.HeldUntil.IsZero() && (a == "" || (env.From == a && env.To == b) || (env.From == b && env.To == a)) {
			held = append(held, entry)
		}
	}
	// Entries already have an acceptance/ID tie break. Approval order uses
	// the envelope timestamp, including sends submitted out of order.
	slices.SortStableFunc(held, func(a, b messageEntry) int {
		return a.record.Envelope.CreatedAt.Compare(b.record.Envelope.CreatedAt)
	})
	confirmed := make(map[string]bool)
	for _, entry := range held {
		if err := s.advanceHeldPair(ctx, entry, now, confirmed, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) advanceHeldPair(ctx context.Context, entry messageEntry, now time.Time, confirmed map[string]bool, verified map[string]uint64) error {
	record := entry.record
	env := record.Envelope
	if sequence, err := s.recoverPublication(ctx, entry); err != nil || sequence != 0 {
		return err
	}
	deniedAt, _, err := readState[time.Time](ctx, s.state, pairDenialKey(env.From, env.To))
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	stateKey := "msg." + env.ID
	state, rev, err := readState[messageState](ctx, s.state, stateKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	eligible, err := s.managesPair(ctx, "owner", env.From, env.To)
	if err != nil {
		return err
	}
	if state.State == "dropped" || !eligible || !now.Before(record.HeldUntil) || !deniedAt.Before(record.AcceptedAt) {
		if state.State != "dropped" {
			state = messageState{State: "dropped", At: now, DropCause: "pair_ineligible"}
			switch {
			case !deniedAt.Before(record.AcceptedAt) && deniedAt.Before(record.HeldUntil):
				state.DropCause = "pair_denied"
			case !now.Before(record.HeldUntil):
				state.DropCause = "pair_expired"
			}
			if _, err := s.writeExpiring(ctx, stateKey, state, rev, messageAge); err != nil {
				return err
			}
		}
		active, err := s.deliveryAgent(ctx, env.From)
		if err != nil {
			return err
		}
		if active {
			if err := s.notifyHeldDrop(ctx, record, state); err != nil {
				return err
			}
		}
		record.HeldUntil = time.Time{}
		record.HeldApproval = nil
		_, err = s.writeExpiring(ctx, "message."+env.ID, record, entry.revision, messageAge)
		return err
	}
	pairKey := "pair." + env.From + "." + env.To
	allowed, pairRev, pending, err := s.pairAllowed(ctx, env.From, env.To)
	if err != nil {
		return err
	}
	if pending {
		return nil
	}
	if !allowed {
		if err := s.ensureMessageState(ctx, record); err != nil {
			return err
		}
		return s.requestPairApproval(ctx, entry, now)
	}
	if verified != nil && verified[pairKey] != pairRev {
		// A newly allowed or revised grant needs its own mirror readback.
		return nil
	}
	if verified == nil && !confirmed[pairKey] {
		if err := s.config.VerifyPairs(ctx, []PairReadback{{pairKey, pairRev, true}}); err != nil {
			return err
		}
		confirmed[pairKey] = true
	}
	hold, err := s.holdForEnvelope(ctx, env)
	if err != nil {
		return err
	}
	if hold.Creator != "" {
		if err := s.pinSettledFiles(ctx, env); err != nil {
			return err
		}
		state.State, state.At = "queued", now
		if _, err := s.writeExpiring(ctx, stateKey, state, rev, 0); err != nil {
			return err
		}
		record.SettleCreator, record.SettleSince, record.ReadyAt = hold.Creator, hold.SettledAt, settledReadyAt
		record.HeldUntil, record.HeldApproval = time.Time{}, nil
		_, err = s.writeExpiring(ctx, "message."+env.ID, record, entry.revision, 0)
		return err
	}
	if state.State != "queued" {
		if _, err := s.writeExpiring(ctx, stateKey, messageState{State: "queued", At: now, Times: map[string]time.Time{"queued": now}}, rev, messageAge); err != nil {
			return err
		}
	}
	if err := s.mentionPair(ctx, record); err != nil {
		return err
	}
	return s.publishRecord(ctx, record, entry.revision)
}

func (s *Service) notifyHeldDrop(ctx context.Context, record messageRecord, state messageState) error {
	env := record.Envelope
	key := "pair-request." + min(env.From, env.To) + "." + max(env.From, env.To)
	request := record.HeldApproval
	if request == nil {
		legacy, _, err := readState[approvalRequest](ctx, s.state, key)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if err == nil && legacy.At.Before(record.HeldUntil) && legacy.At.After(record.AcceptedAt.Add(-pairHold)) {
			request = &legacy
		}
	}
	var asked []string
	if request != nil {
		for _, recipient := range request.Recipients {
			notified, _, err := readState[messageRecord](ctx, s.state, "message."+pairApprovalNoticeID(key, *request, recipient))
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if notified.Sequence != 0 {
				asked = append(asked, recipient)
			}
		}
	}
	reason := "approval did not complete"
	switch state.DropCause {
	case "pair_denied":
		reason = "approval was denied"
	case "pair_expired":
		reason = "approval expired"
	case "pair_ineligible":
		reason = "the pair is no longer eligible"
	}
	coordinators := strings.Join(asked, ", ")
	if coordinators == "" {
		coordinators = "none recorded"
	}
	body := fmt.Sprintf("Held message %s for %s -> %s was dropped: %s. Coordinators asked: %s.", env.ID, env.From, env.To, reason, coordinators)
	notice := serviceEnvelope(stableID("held.dropped."+env.ID), env.From, "system", body, state.At)
	notice.Urgency = "urgent"
	return s.recordServiceMessage(ctx, notice)
}

// Scheduled releases read the mirror before taking the delivery lock, then
// check the exact same grant revision when committing each original.
func (s *Service) advanceIndexedPairHolds(ctx context.Context, entries []messageEntry, now time.Time) error {
	if s.config.VerifyPairs == nil {
		return nil
	}
	var held []messageEntry
	for _, entry := range entries {
		if !entry.record.HeldUntil.IsZero() {
			held = append(held, entry)
		}
	}
	slices.SortStableFunc(held, func(a, b messageEntry) int {
		return a.record.Envelope.CreatedAt.Compare(b.record.Envelope.CreatedAt)
	})
	verified := make(map[string]uint64)
	checked := make(map[string]bool)
	for _, entry := range held {
		env := entry.record.Envelope
		key := "pair." + env.From + "." + env.To
		if !checked[key] && now.Before(entry.record.HeldUntil) {
			checked[key] = true
			allowed, revision, pending, err := s.pairAllowed(ctx, env.From, env.To)
			if err != nil {
				return err
			}
			if allowed && !pending {
				if err := s.config.VerifyPairs(ctx, []PairReadback{{key, revision, true}}); err != nil {
					return err
				}
				verified[key] = revision
			}
		}
		if err := s.withDeliveryLock(ctx, "delivery_pair_hold_commit", func() error {
			if !s.messageIndex.deliveryRowCurrent(entry) {
				return nil
			}
			return s.advanceHeldPair(ctx, entry, now, nil, verified)
		}); err != nil {
			return err
		}
	}
	return nil
}
