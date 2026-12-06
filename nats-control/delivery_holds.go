package control

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func dueChannelHold(hold channelHold, now time.Time) bool {
	return hold.Resuming || !hold.ExpiresAt.IsZero() && !hold.ExpiresAt.After(now)
}

// Capture before draining, then release originals in acceptance order. Each
// release checks the current hold and message independently under the writer
// lock. A hold is removed only after the current projection has no work for it.
func (s *Service) advanceIndexedChannelHolds(ctx context.Context, entries []messageEntry, now time.Time) error {
	holds, err := s.channelHolds(ctx, "")
	if err != nil || len(holds) == 0 {
		return err
	}
	if err := s.captureIndexedChannelBacklog(ctx, entries, holds); err != nil {
		return err
	}
	blocked := make(map[string]bool)
	var failures []error
	for i := range entries {
		entry := &entries[i]
		env := entry.record.Envelope
		key := holdKey(env.From, env.To)
		if !heldBy(entry.record, holds) || blocked[key] || !dueChannelHold(holds[key], now) {
			continue
		}
		err := s.withDeliveryLock(ctx, "delivery_settle_release", func() error {
			hold, err := s.holdForEnvelope(ctx, env)
			if err != nil || !belongsToHold(entry.record, hold) || !dueChannelHold(hold, now) ||
				!s.messageIndex.deliveryRowCurrent(*entry) {
				return err
			}
			return s.releaseChannelMessage(ctx, entry, now)
		})
		if err != nil {
			blocked[key] = true
			failures = append(failures, err)
		}
	}
	for key, planned := range holds {
		if blocked[key] || !dueChannelHold(planned, now) {
			continue
		}
		if err := s.withDeliveryLock(ctx, "delivery_settle_finish", func() error {
			hold, revision, err := readState[channelHold](ctx, s.state, key)
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				return nil
			}
			if err != nil || hold.Creator != planned.Creator || !hold.SettledAt.Equal(planned.SettledAt) ||
				!dueChannelHold(hold, now) || s.messageIndex.channelWorkRemaining(hold) {
				return err
			}
			return s.state.Delete(ctx, key, jetstream.LastRevision(revision))
		}); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Service) captureIndexedChannelBacklog(ctx context.Context, entries []messageEntry, holds map[string]channelHold) error {
	published := make(map[string]bool)
	for _, entry := range entries {
		env := entry.record.Envelope
		if env.Kind != "digest" || !slices.ContainsFunc(env.Items, func(item Envelope) bool { return heldByChannel(item, holds) }) {
			continue
		}
		err := s.withDeliveryLock(ctx, "delivery_settle_digest", func() error {
			if !s.messageIndex.deliveryRowCurrent(entry) {
				return nil
			}
			for _, item := range env.Items {
				hold, err := s.holdForEnvelope(ctx, item)
				if err != nil {
					return err
				}
				if hold.Creator != "" {
					return s.captureSettledDigest(ctx, entry, published)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for i := range entries {
		entry := &entries[i]
		record, env := entry.record, entry.record.Envelope
		if !heldByChannel(env, holds) || record.Sequence != 0 || record.SettleCreator != "" || !record.HeldUntil.IsZero() || published[env.ID] {
			continue
		}
		err := s.withDeliveryLock(ctx, "delivery_settle_capture", func() error {
			if !s.messageIndex.deliveryRowCurrent(*entry) {
				return nil
			}
			hold, err := s.holdForEnvelope(ctx, env)
			if err != nil {
				return err
			}
			return s.captureSettledOriginal(ctx, entry, hold, published)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (index *messagePairIndex) channelWorkRemaining(hold channelHold) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready {
		return true
	}
	for _, direction := range []messageDirection{{hold.A, hold.B}, {hold.B, hold.A}} {
		for id := range index.backlog[direction] {
			record := index.delivery.records[id].record
			if record.Envelope.Kind == "digest" || record.Sequence != 0 || record.SettleDropped || !record.HeldUntil.IsZero() {
				continue
			}
			receipt := index.records[id].receipt
			if receipt != "dropped" && receipt != "refused" {
				return true
			}
		}
	}
	return false
}
