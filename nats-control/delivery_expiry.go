package control

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func pendingConversationMessage(record messageRecord) bool {
	kind := record.Envelope.Kind
	return (kind == "message" || kind == "reply") && record.HeldUntil.IsZero() && record.Sequence != 0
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

func (s *Service) noticeExpiredDelivery(ctx context.Context, env Envelope, expiredAt time.Time) error {
	active, err := s.deliveryAgent(ctx, env.From)
	if err != nil || !active {
		return err
	}
	body := fmt.Sprintf("Message %s to %s expired undelivered.", env.ID, env.To)
	return s.recordServiceMessage(ctx, serviceEnvelope(expiredNoticeID(env.ID), env.From, "system", body, expiredAt))
}

func (s *Service) deliveryStatus(ctx context.Context, caller string, body []byte) (any, error) {
	var request struct {
		IDs []string `json:"ids"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if len(request.IDs) == 0 || len(request.IDs) > 128 {
		return nil, invalid("delivery status requires one to 128 exact message IDs")
	}
	seen := make(map[string]bool, len(request.IDs))
	for _, id := range request.IDs {
		if !messageID.MatchString(id) || seen[id] {
			return nil, invalid("delivery status requires distinct message UUIDs")
		}
		seen[id] = true
	}

	// This RPC shares the delivery lock. Persist expiry before the
	// receiver settles the original envelope without a native handoff.
	now := s.clock().UTC()
	sessions := make(map[string]PairSession)
	expired := []string{}
	for _, id := range request.IDs {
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
		if !state.Times["expired"].IsZero() {
			expired = append(expired, id)
		} else if state.State == "queued" {
			session, err := s.deliverySession(ctx, record, sessions)
			if err != nil {
				return nil, err
			}
			if conversationExpired(record, session, now) {
				if _, err := s.expireDelivery(ctx, record, state, revision, now); err != nil {
					return nil, err
				}
				expired = append(expired, id)
			}
		}
	}
	return struct {
		Expired []string `json:"expired"`
	}{expired}, nil
}
