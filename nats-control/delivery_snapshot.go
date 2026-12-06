package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type deliverySnapshot struct {
	firstRevision uint64
	started       time.Time
	markerTTL     time.Duration
	messages      map[string]messageEntry
	receipts      map[string]jetstream.KeyValueEntry
}

// Collect the retained keys without holding Service.mu. The bucket sequence
// before the scan gives us a lower bound for changes that must be replayed
// under the mutex before making any scheduling decisions.
func (s *Service) collectDeliverySnapshot(ctx context.Context) (*deliverySnapshot, error) {
	// Erasure can purge the entire bucket. Keep its original serialization.
	if s.config.EraseTenant != "" {
		return nil, nil
	}
	started := time.Now()
	status, err := s.state.Status(ctx)
	if err != nil {
		return nil, err
	}
	bucket, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return nil, nil
	}
	info := bucket.StreamInfo()
	// A discarded old key without a retained marker cannot be reconciled.
	if info.Config.Discard != jetstream.DiscardNew || info.Config.SubjectDeleteMarkerTTL <= 0 {
		return nil, nil
	}
	snapshot := &deliverySnapshot{
		firstRevision: info.State.LastSeq + 1, started: started, markerTTL: info.Config.SubjectDeleteMarkerTTL,
		messages: make(map[string]messageEntry), receipts: make(map[string]jetstream.KeyValueEntry),
	}
	err = s.visitStateSnapshot(ctx, []string{"message.*", "msg.*"}, snapshot.add, jetstream.IgnoreDeletes())
	if err == nil && s.messageIndex != nil {
		s.messageIndex.prune(snapshot)
	}
	return snapshot, err
}

func (snapshot *deliverySnapshot) add(entry jetstream.KeyValueEntry) error {
	if id, ok := strings.CutPrefix(entry.Key(), "message."); ok {
		if entry.Operation() != jetstream.KeyValuePut {
			delete(snapshot.messages, id)
			return nil
		}
		var record messageRecord
		if err := json.Unmarshal(entry.Value(), &record); err != nil {
			return fmt.Errorf("decode message state %s: %w", entry.Key(), err)
		}
		snapshot.messages[id] = messageEntry{record, entry.Revision()}
	} else if id, ok := strings.CutPrefix(entry.Key(), "msg."); ok {
		if entry.Operation() == jetstream.KeyValuePut {
			snapshot.receipts[id] = entry
		} else {
			delete(snapshot.receipts, id)
		}
	}
	return nil
}

func (s *Service) refreshDeliverySnapshot(ctx context.Context, snapshot *deliverySnapshot, filter string) error {
	if time.Since(snapshot.started) >= snapshot.markerTTL {
		return errors.New("delivery snapshot exceeded delete-marker retention")
	}
	if err := s.visitStateSnapshot(ctx, []string{filter}, snapshot.add,
		jetstream.IncludeHistory(), jetstream.ResumeFromRevision(snapshot.firstRevision)); err != nil {
		return err
	}
	if time.Since(snapshot.started) >= snapshot.markerTTL {
		return errors.New("delivery snapshot exceeded delete-marker retention")
	}
	return nil
}

func (s *Service) deliveryEntries(ctx context.Context, snapshot *deliverySnapshot) ([]messageEntry, error) {
	if snapshot == nil {
		return s.messages(ctx)
	}
	if err := s.refreshDeliverySnapshot(ctx, snapshot, "message.*"); err != nil {
		return nil, err
	}
	entries := make([]messageEntry, 0, len(snapshot.messages))
	for _, entry := range snapshot.messages {
		entries = append(entries, entry)
	}
	sortMessageEntries(entries)
	return entries, nil
}

func (s *Service) visitQueuedReceipts(ctx context.Context, snapshot *deliverySnapshot, candidates map[string]messageRecord, visit func(jetstream.KeyValueEntry) error) error {
	entries := make([]jetstream.KeyValueEntry, 0, len(candidates))
	if snapshot == nil {
		for id := range candidates {
			entry, err := s.state.Get(ctx, "msg."+id)
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			entries = append(entries, entry)
		}
	} else {
		// The reference snapshot is used by the integration tests.
		if err := s.refreshDeliverySnapshot(ctx, snapshot, "msg.*"); err != nil {
			return err
		}
		for id := range candidates {
			if entry, ok := snapshot.receipts[id]; ok {
				entries = append(entries, entry)
			}
		}
	}
	slices.SortFunc(entries, func(a, b jetstream.KeyValueEntry) int {
		return cmp.Compare(a.Revision(), b.Revision())
	})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(entry); err != nil {
			return err
		}
	}
	return nil
}
