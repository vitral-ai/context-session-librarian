package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type messageDirection struct{ from, to string }

type indexedMessage struct {
	backlog                          []messageDirection
	direction                        messageDirection
	messageRevision, receiptRevision uint64
	held, settled, urgent            bool
	expiredReceipt                   bool
	receipt                          string
}

// The index is derived from the retained KV records, and never changes them.
// Exact lookups verify candidate revisions against KV, including natural TTL
// expiry. Only this writer updates message and receipt keys. A new writer
// rebuilds before it uses the index, including after a rollback.
type messagePairIndex struct {
	mu                    sync.Mutex
	ready, building       bool
	generation, cursor    uint64
	version               uint64
	snapshotStarted       time.Time
	reconciledAt          time.Time
	records               map[string]indexedMessage
	deleted               map[string]struct{}
	unread, held, backlog map[messageDirection]map[string]struct{}
	urgent                map[string]struct{}
	history               messageHistoryIndex
	delivery              *deliveryIndex
}

func newMessagePairIndex() *messagePairIndex {
	return &messagePairIndex{
		records:  make(map[string]indexedMessage),
		deleted:  make(map[string]struct{}),
		unread:   make(map[messageDirection]map[string]struct{}),
		held:     make(map[messageDirection]map[string]struct{}),
		backlog:  make(map[messageDirection]map[string]struct{}),
		urgent:   make(map[string]struct{}),
		history:  newMessageHistoryIndex(),
		delivery: newDeliveryIndex(),
	}
}

func unreadState(state string) bool {
	return state == "queued" || state == "delivered" || state == "woken"
}

func setPairMember(index map[messageDirection]map[string]struct{}, direction messageDirection, id string, member bool) {
	if member {
		if index[direction] == nil {
			index[direction] = make(map[string]struct{})
		}
		index[direction][id] = struct{}{}
		return
	}
	delete(index[direction], id)
	if len(index[direction]) == 0 {
		delete(index, direction)
	}
}

func (index *messagePairIndex) observe(key string, value any, revision uint64) {
	index.mu.Lock()
	defer index.mu.Unlock()
	index.apply(key, value, revision)
}

func (index *messagePairIndex) apply(key string, value any, revision uint64) {
	kind, id, _ := strings.Cut(key, ".")
	row := index.records[id]
	previous := row.direction
	switch kind {
	case "message":
		if revision <= row.messageRevision {
			return
		}
		for _, direction := range row.backlog {
			setPairMember(index.backlog, direction, id, false)
		}
		row.messageRevision = revision
		record, present := value.(messageRecord)
		old := index.delivery.records[id].record
		index.delivery.set(id, record, revision, present)
		// Digest changes can make a previously terminal or not-yet-due
		// original eligible for recovery.
		for _, env := range []Envelope{old.Envelope, record.Envelope} {
			if env.Kind == "digest" {
				for _, item := range env.Items {
					index.delivery.classify(item.ID, index.records[item.ID])
				}
			}
		}
		row.backlog = settleBacklogDirections(record)
		for _, direction := range row.backlog {
			setPairMember(index.backlog, direction, id, true)
		}
		row.direction = messageDirection{record.Envelope.From, record.Envelope.To}
		if previous != row.direction {
			index.history.set(id, previous, false)
			index.history.set(id, row.direction, true)
		}
		row.held = present && !record.HeldUntil.IsZero()
		row.settled = present && record.SettleCreator != "" && record.Sequence == 0
		row.urgent = present && record.Envelope.Urgency == "urgent"
	case "msg":
		if revision <= row.receiptRevision {
			return
		}
		row.receiptRevision = revision
		state, _ := value.(messageState)
		row.receipt = state.State
		row.expiredReceipt = !state.Times["expired"].IsZero()
	default:
		return
	}
	if previous != row.direction {
		setPairMember(index.unread, previous, id, false)
		setPairMember(index.held, previous, id, false)
	}
	unread := row.direction.to != "" && unreadState(row.receipt)
	setPairMember(index.unread, row.direction, id, unread && !row.settled)
	setPairMember(index.held, row.direction, id, row.held)
	if unread && row.urgent {
		index.urgent[id] = struct{}{}
	} else {
		delete(index.urgent, id)
	}
	index.records[id] = row
	index.version++
	index.delivery.classify(id, row)
	_, messagePresent := index.delivery.records[id]
	setDeliveryMember(index.deleted, id, !messagePresent && row.receipt == "")
}

func (s *Service) invalidateMessageIndex(cause, key string, err error) {
	s.messageIndex.invalidate()
	s.config.Logger.Warn("control message index invalidated", "tenant", s.config.Tenant,
		"cause", cause, "key", key, "error", err)
}

// Invalidate on ambiguous writes. The bounded fallback stays authoritative
// until the next snapshot completes.
func (index *messagePairIndex) invalidate() {
	index.mu.Lock()
	defer index.mu.Unlock()
	index.ready = false
	index.cursor = 0
	index.snapshotStarted = time.Time{}
	index.reconciledAt = time.Time{}
	index.generation++
	index.version++
	clear(index.records)
	clear(index.deleted)
	clear(index.unread)
	clear(index.held)
	clear(index.backlog)
	clear(index.urgent)
	index.history = newMessageHistoryIndex()
	index.delivery = newDeliveryIndex()
}

func (index *messagePairIndex) snapshotEntry(entry jetstream.KeyValueEntry, generation uint64) error {
	var value any
	if entry.Operation() == jetstream.KeyValuePut {
		if strings.HasPrefix(entry.Key(), "message.") {
			var record messageRecord
			if err := json.Unmarshal(entry.Value(), &record); err != nil {
				return err
			}
			value = record
		} else {
			var receipt messageState
			if err := json.Unmarshal(entry.Value(), &receipt); err != nil {
				return err
			}
			value = receipt
		}
	}
	index.mu.Lock()
	defer index.mu.Unlock()
	if index.generation != generation {
		return errors.New("message index changed during backfill")
	}
	index.apply(entry.Key(), value, entry.Revision())
	index.cursor = max(index.cursor, entry.Revision())
	return nil
}

// BackfillMessageIndexes is driven by the existing scheduler. If the bounded
// scan stops halfway through, the next pass resumes at the last received
// revision. Concurrent local writes are applied by revision even during
// backfill, including writes that race with the snapshot completion marker.
func (s *Service) BackfillMessageIndexes(ctx context.Context) error {
	index := s.messageIndex
	if index == nil {
		return nil
	}
	index.mu.Lock()
	if index.ready || index.building {
		index.mu.Unlock()
		return nil
	}
	index.building = true
	if index.snapshotStarted.IsZero() {
		index.snapshotStarted = time.Now()
	}
	generation, cursor := index.generation, index.cursor
	index.mu.Unlock()
	var options []jetstream.WatchOpt
	if cursor != 0 {
		options = append(options, jetstream.IncludeHistory(), jetstream.ResumeFromRevision(cursor+1))
	}
	err := s.visitStateSnapshot(ctx, []string{"message.*", "msg.*"}, func(entry jetstream.KeyValueEntry) error {
		return index.snapshotEntry(entry, generation)
	}, options...)
	index.mu.Lock()
	index.building = false
	ready := err == nil && index.generation == generation
	index.ready = ready
	if ready {
		index.reconciledAt = index.snapshotStarted
	}
	index.mu.Unlock()
	if ready {
		s.config.Logger.Info("control message indexes ready", "tenant", s.config.Tenant)
	}
	return err
}

type messageIndexKind uint8

const (
	unreadMessages messageIndexKind = iota
	pairHeldMessages
	urgentMessages
	settleBacklogMessages
)

func (index *messagePairIndex) candidates(kind messageIndexKind, directions ...messageDirection) (map[string]indexedMessage, bool) {
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready {
		return nil, false
	}
	result := make(map[string]indexedMessage)
	add := func(ids map[string]struct{}) {
		for id := range ids {
			result[id] = index.records[id]
		}
	}
	switch kind {
	case unreadMessages:
		for _, direction := range directions {
			add(index.unread[direction])
		}
	case pairHeldMessages:
		if len(directions) == 0 {
			for _, ids := range index.held {
				add(ids)
			}
		}
		for _, direction := range directions {
			add(index.held[direction])
		}
	case settleBacklogMessages:
		for _, direction := range directions {
			add(index.backlog[direction])
		}
	case urgentMessages:
		add(index.urgent)
	}
	return result, true
}

func (index *messagePairIndex) forgetMissing(id string, observed indexedMessage, message bool) {
	index.mu.Lock()
	defer index.mu.Unlock()
	current := index.records[id]
	if message && current.messageRevision == observed.messageRevision {
		index.remove(id, current)
	} else if !message && current.receiptRevision == observed.receiptRevision {
		setPairMember(index.unread, current.direction, id, false)
		delete(index.urgent, id)
		current.receipt = ""
		current.expiredReceipt = false
		index.delivery.classify(id, current)
		index.records[id] = current
	}
}

// Check only IDs selected by the index. KV remains authoritative for expiry
// and for records that changed during a concurrent conversation read.
func (s *Service) indexedMessages(ctx context.Context, kind messageIndexKind, directions ...messageDirection) ([]messageEntry, bool, error) {
	if s.messageIndex == nil {
		return nil, false, nil
	}
	candidates, ready := s.messageIndex.candidates(kind, directions...)
	var entries []messageEntry
	for id, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, ready, err
		}
		record, revision, err := readState[messageRecord](ctx, s.state, "message."+id)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			s.messageIndex.forgetMissing(id, candidate, true)
			continue
		}
		if err != nil {
			return nil, ready, err
		}
		if kind != settleBacklogMessages && len(directions) != 0 &&
			!slices.Contains(directions, messageDirection{record.Envelope.From, record.Envelope.To}) {
			continue
		}
		switch kind {
		case pairHeldMessages:
			if record.HeldUntil.IsZero() {
				continue
			}
		case unreadMessages, urgentMessages:
			if kind == unreadMessages && record.SettleCreator != "" && record.Sequence == 0 {
				continue
			}
			if kind == urgentMessages && record.Envelope.Urgency != "urgent" {
				continue
			}
			receipt, _, err := readState[messageState](ctx, s.state, "msg."+id)
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				s.messageIndex.forgetMissing(id, candidate, false)
				continue
			}
			if err != nil {
				return nil, ready, err
			}
			if !unreadState(receipt.State) {
				continue
			}
		}
		entries = append(entries, messageEntry{record, revision})
	}
	if kind == pairHeldMessages || kind == settleBacklogMessages {
		sortMessageEntries(entries)
	}
	return entries, ready, ctx.Err()
}

func (s *Service) heldMessages(ctx context.Context, a, b string) ([]messageEntry, error) {
	var directions []messageDirection
	if a != "" {
		directions = []messageDirection{{a, b}, {b, a}}
	}
	entries, ready, err := s.indexedMessages(ctx, pairHeldMessages, directions...)
	if err != nil || ready {
		return entries, err
	}
	return s.messages(ctx)
}

func settleBacklogDirections(record messageRecord) []messageDirection {
	if record.Envelope.Kind == "digest" {
		var directions []messageDirection
		for _, item := range record.Envelope.Items {
			direction := messageDirection{item.From, item.To}
			if eligibleForChannelHold(item) && !slices.Contains(directions, direction) {
				directions = append(directions, direction)
			}
		}
		return directions
	}
	if (record.Sequence == 0 || record.SettleCreator != "") && eligibleForChannelHold(record.Envelope) {
		return []messageDirection{{record.Envelope.From, record.Envelope.To}}
	}
	return nil
}

func (s *Service) settleBacklog(ctx context.Context, pairs []settleChannel) ([]messageEntry, error) {
	directions := make([]messageDirection, 0, len(pairs)*2)
	for _, pair := range pairs {
		directions = append(directions, messageDirection{pair.A, pair.B}, messageDirection{pair.B, pair.A})
	}
	entries, ready, err := s.indexedMessages(ctx, settleBacklogMessages, directions...)
	if err != nil || ready {
		return entries, err
	}
	return s.messages(ctx)
}

func (index *messagePairIndex) remove(id string, row indexedMessage) {
	index.version++
	index.history.set(id, row.direction, false)
	index.delivery.set(id, messageRecord{}, 0, false)
	index.delivery.classify(id, indexedMessage{})
	setPairMember(index.held, row.direction, id, false)
	setPairMember(index.unread, row.direction, id, false)
	for _, direction := range row.backlog {
		setPairMember(index.backlog, direction, id, false)
	}
	delete(index.urgent, id)
	delete(index.records, id)
	delete(index.deleted, id)
}

// Reuse the scheduler's complete snapshot to reclaim memory for expired rows.
// Local mutations may be newer than the snapshot and must not be removed.
func (index *messagePairIndex) prune(snapshot *deliverySnapshot) {
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready {
		return
	}
	for id, row := range index.records {
		if row.messageRevision >= snapshot.firstRevision || row.receiptRevision >= snapshot.firstRevision {
			continue
		}
		if _, ok := snapshot.messages[id]; !ok {
			index.remove(id, row)
		}
	}
}
