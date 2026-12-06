package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func pendingConversationMessage(record messageRecord) bool {
	kind := record.Envelope.Kind
	return (kind == "message" || kind == "reply") && record.HeldUntil.IsZero() && record.Sequence != 0
}

func (s *Service) deliveryExpired(ctx context.Context, record messageRecord, sessions map[string]PairSession, now time.Time) (bool, error) {
	if !record.SettleReleasedAt.IsZero() {
		return !now.Before(record.SettleReleasedAt.Add(pairIdleLimit)), nil
	}
	if record.Envelope.MessageKind == "dialog" {
		return !now.Before(record.AcceptedAt.Add(pairIdleLimit)), nil
	}
	session, err := s.deliverySession(ctx, record, sessions)
	if err != nil {
		return false, err
	}
	return conversationExpired(record, session, now), nil
}

func (s *Service) deliverySession(ctx context.Context, record messageRecord, sessions map[string]PairSession) (PairSession, error) {
	key, err := pairKey(record.Envelope.From, record.Envelope.To)
	if err != nil {
		return PairSession{}, err
	}
	if session, found := sessions[key]; found {
		return session, nil
	}
	session, _, err := readState[PairSession](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return PairSession{}, err
	}
	sessions[key] = session
	return session, nil
}

func conversationExpired(record messageRecord, session PairSession, now time.Time) bool {
	if session.OpenedAt.IsZero() {
		return !now.Before(record.AcceptedAt.Add(pairIdleLimit))
	}
	if !session.isOpen(now) {
		return true
	}
	id := record.Envelope.SessionID
	if id == "" {
		return record.AcceptedAt.Before(session.OpenedAt)
	}
	key, _ := pairKey(record.Envelope.From, record.Envelope.To)
	return id != stableID(key+"."+session.OpenedAt.Format(time.RFC3339Nano))
}

func (s *Service) expireDelivery(ctx context.Context, record messageRecord, state messageState, revision uint64, now time.Time) (time.Time, error) {
	state.Times = state.timestamps(record.AcceptedAt)
	if !now.After(state.At) {
		now = state.At.Add(time.Nanosecond)
	}
	state.State, state.At = "dropped", now
	state.Times["expired"] = now
	ttl := max(time.Second, record.AcceptedAt.Add(messageAge).Sub(now))
	_, err := s.writeExpiring(ctx, "msg."+record.Envelope.ID, state, revision, ttl)
	return now, err
}

func expiredNoticeID(id string) string {
	return stableID("expired-undelivered." + id)
}

// Pending system publications can be recovered independently of the expiry scan.
// Recognize the control's deterministic notice ID, including notices from older builds.
func isExpiredDeliveryNotice(env Envelope) bool {
	if env.Kind != "system" {
		return false
	}
	body, ok := strings.CutPrefix(env.Body, "Message ")
	id, _, found := strings.Cut(body, " to ")
	return ok && found && messageID.MatchString(id) && env.ID == expiredNoticeID(id)
}

func (s *Service) noticeExpiredDelivery(ctx context.Context, env Envelope, expiredAt time.Time) error {
	active, err := s.deliveryAgent(ctx, env.From)
	if err != nil || !active {
		return err
	}
	body := fmt.Sprintf("Message %s to %s expired undelivered.", env.ID, env.To)
	return s.recordServiceMessage(ctx, serviceEnvelope(expiredNoticeID(env.ID), env.From, "system", body, expiredAt))
}

type deliveryStatusRequest struct {
	IDs     []string `json:"ids"`
	Action  string   `json:"action,omitempty"`
	Handoff string   `json:"handoff,omitempty"`
}

type handoffEntry struct {
	record   messageRecord
	state    messageState
	revision uint64
}

func (s *Service) deliveryStatus(ctx context.Context, caller string, body []byte) (any, error) {
	var request deliveryStatusRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	status := request.Action == "" || request.Action == "status"
	if status && request.Handoff != "" ||
		!status && ((request.Action != "admit" && request.Action != "release") || !messageID.MatchString(request.Handoff)) {
		return nil, invalid("delivery admission and release require a handoff UUID")
	}
	if len(request.IDs) == 0 || len(request.IDs) > 128 {
		return nil, invalid("delivery status requires one to 128 exact message IDs")
	}
	seen := make(map[string]bool, len(request.IDs))
	expired, busy := []string{}, []string{}
	var pending []handoffEntry
	for _, id := range request.IDs {
		if !messageID.MatchString(id) || seen[id] {
			return nil, invalid("delivery status requires distinct message UUIDs")
		}
		seen[id] = true
		record, _, err := readState[messageRecord](ctx, s.state, "message."+id)
		if errors.Is(err, jetstream.ErrKeyNotFound) || err == nil && record.Envelope.To != caller {
			return nil, missing("message unavailable")
		}
		if err != nil {
			return nil, err
		}
		if !pendingConversationMessage(record) {
			continue
		}
		state, revision, err := readState[messageState](ctx, s.state, "msg."+id)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, missing("message receipt unavailable")
		}
		if err != nil {
			return nil, err
		}
		switch {
		case !state.Times["expired"].IsZero():
			expired = append(expired, id)
		case status || state.State != "queued":
			continue
		case state.Handoff != "" && state.Handoff != request.Handoff:
			busy = append(busy, id)
		default:
			pending = append(pending, handoffEntry{record, state, revision})
		}
	}
	if status {
		return struct {
			Expired []string `json:"expired"`
		}{expired}, nil
	}
	// The entire batch is validated under the same lock as close, expiry,
	// and receipts. A competing token leaves every member unchanged.
	if len(busy) == 0 {
		added, err := s.applyDeliveryHandoff(ctx, request, pending)
		if err != nil {
			return nil, err
		}
		expired = append(expired, added...)
	}
	return struct {
		Expired []string `json:"expired"`
		Busy    []string `json:"busy"`
	}{expired, busy}, nil
}

func (s *Service) applyDeliveryHandoff(ctx context.Context, request deliveryStatusRequest, entries []handoffEntry) ([]string, error) {
	handoff := request.Handoff
	if request.Action == "release" {
		handoff = ""
	}
	now := s.clock().UTC()
	sessions := make(map[string]PairSession)
	var expired []string
	for _, entry := range entries {
		// An exact admit retry recovers the original authorization even
		// when the pair has closed in the meantime.
		if handoff != "" && entry.state.Handoff == handoff {
			continue
		}
		id := entry.record.Envelope.ID
		if !s.config.DisableDeliveryExpiry {
			due, err := s.deliveryExpired(ctx, entry.record, sessions, now)
			if err != nil {
				return nil, err
			}
			if due {
				entry.state.Handoff = ""
				if _, err := s.expireDelivery(ctx, entry.record, entry.state, entry.revision, now); err != nil {
					return nil, err
				}
				expired = append(expired, id)
				continue
			}
		}
		if entry.state.Handoff != handoff {
			entry.state.Handoff = handoff
			ttl := max(time.Second, entry.record.AcceptedAt.Add(messageAge).Sub(now))
			if _, err := s.writeExpiring(ctx, "msg."+id, entry.state, entry.revision, ttl); err != nil {
				return nil, err
			}
		}
	}
	return expired, nil
}
