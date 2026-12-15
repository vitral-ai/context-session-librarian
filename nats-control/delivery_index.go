package control

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// deliveryIndex contains derived state only. The writer observes KV revisions
// through messagePairIndex. Delivery still uses exact KV revisions and the
// existing publish intent when it commits.
type deliveryIndex struct {
	records       map[string]messageEntry
	work          map[string]struct{}
	due           []messageOrder
	dueTimes      map[string]time.Time
	pending       map[string]struct{}
	digestMembers map[string]map[string]struct{}
	replies       map[string]map[string]struct{}
	sections      map[string][]messageOrder
	turns         map[string]struct{}
	reported      map[string]map[string]struct{}
	files         map[string]struct{}
	outgoing      map[string][]messageOrder
	conversations map[messageDirection][]messageOrder
	published     map[messageDirection][]messageOrder
	uncaptured    map[messageDirection]map[string]struct{}
	settled       map[messageDirection]map[string]struct{}
}

type messageOrder struct {
	at time.Time
	id string
}

func compareMessageOrder(a, b messageOrder) int {
	if order := a.at.Compare(b.at); order != 0 {
		return order
	}
	return strings.Compare(a.id, b.id)
}

func updateMessageOrder(rows []messageOrder, row messageOrder, present bool) []messageOrder {
	pos, found := slices.BinarySearchFunc(rows, row, compareMessageOrder)
	switch {
	case present && !found:
		return slices.Insert(rows, pos, row)
	case !present && found:
		return slices.Delete(rows, pos, pos+1)
	default:
		return rows
	}
}

func setMessageOrder[K comparable](index map[K][]messageOrder, key K, row messageOrder, present bool) {
	rows := updateMessageOrder(index[key], row, present)
	if len(rows) == 0 {
		delete(index, key)
	} else {
		index[key] = rows
	}
}

func newDeliveryIndex() *deliveryIndex {
	return &deliveryIndex{
		records:       make(map[string]messageEntry),
		work:          make(map[string]struct{}),
		dueTimes:      make(map[string]time.Time),
		pending:       make(map[string]struct{}),
		digestMembers: make(map[string]map[string]struct{}),
		replies:       make(map[string]map[string]struct{}),
		sections:      make(map[string][]messageOrder),
		turns:         make(map[string]struct{}),
		reported:      make(map[string]map[string]struct{}),
		files:         make(map[string]struct{}),
		outgoing:      make(map[string][]messageOrder),
		conversations: make(map[messageDirection][]messageOrder),
		published:     make(map[messageDirection][]messageOrder),
		uncaptured:    make(map[messageDirection]map[string]struct{}),
		settled:       make(map[messageDirection]map[string]struct{}),
	}
}

func setDeliveryMember(ids map[string]struct{}, id string, present bool) {
	if present {
		ids[id] = struct{}{}
	} else {
		delete(ids, id)
	}
}

func (delivery *deliveryIndex) link(id string, record messageRecord, present bool) {
	env := record.Envelope
	direction := messageDirection{env.From, env.To}
	order := messageOrder{record.AcceptedAt, id}
	if env.messagePurpose() != "" {
		setMessageOrder(delivery.outgoing, env.From, order, present)
		setMessageOrder(delivery.conversations, direction, order, present)
		if record.Sequence != 0 && env.MessageKind != "dialog" {
			setMessageOrder(delivery.published, direction, order, present)
		}
	}
	if record.Sequence != 0 && env.Kind == "reply" && env.ReplyTo != nil {
		setHistoryMember(delivery.replies, *env.ReplyTo, id, present)
	}
	if env.Kind == "digest" {
		for _, item := range env.Items {
			setHistoryMember(delivery.digestMembers, item.ID, id, present)
		}
	}
	for _, original := range record.TeamNotActing {
		setHistoryMember(delivery.reported, original, id, present)
	}
	eligible := present && record.Sequence == 0 && eligibleForChannelHold(env) && record.HeldUntil.IsZero() && !record.SettleDropped
	setPairMember(delivery.uncaptured, direction, id, eligible && record.SettleCreator == "")
	setPairMember(delivery.settled, direction, id, eligible && record.SettleCreator != "")
	if !record.TeamSlot.IsZero() {
		setMessageOrder(delivery.sections, env.To, messageOrder{record.TeamSlot, id}, present)
	}
	setDeliveryMember(delivery.turns, id, present && record.TeamTurn != nil && (record.TeamTurn.Refused || record.TeamTurn.Short))
	setDeliveryMember(delivery.files, id, present && len(env.Attachments) != 0)
}

func (delivery *deliveryIndex) set(id string, record messageRecord, revision uint64, present bool) {
	if previous, exists := delivery.records[id]; exists {
		delivery.link(id, previous.record, false)
	}
	if present {
		delivery.records[id] = messageEntry{record, revision}
		delivery.link(id, record, true)
	} else {
		delete(delivery.records, id)
	}
}

func (delivery *deliveryIndex) classify(id string, receipt indexedMessage) {
	entry, exists := delivery.records[id]
	terminal := receipt.receipt == "dropped" || receipt.receipt == "refused"
	record := entry.record
	work := exists && record.Sequence == 0 &&
		(record.SettleCreator == "" || record.PublishFrom != 0 || !record.HeldUntil.IsZero()) &&
		(!terminal || !record.HeldUntil.IsZero() || record.PublishFrom != 0 || len(delivery.digestMembers[id]) != 0)
	immediate := work && (record.ReadyAt.IsZero() || record.CheckPairRevision != 0 ||
		record.PublishFrom != 0 || record.Envelope.Kind == "digest" || !record.HeldUntil.IsZero() ||
		len(delivery.digestMembers[id]) != 0)
	setDeliveryMember(delivery.work, id, immediate)
	at, scheduled := delivery.dueTimes[id]
	if scheduled && (!work || immediate || !at.Equal(record.ReadyAt)) {
		delivery.due = updateMessageOrder(delivery.due, messageOrder{at, id}, false)
		delete(delivery.dueTimes, id)
	}
	if work && !immediate && (!scheduled || !at.Equal(record.ReadyAt)) {
		delivery.due = updateMessageOrder(delivery.due, messageOrder{record.ReadyAt, id}, true)
		delivery.dueTimes[id] = record.ReadyAt
	}
	setDeliveryMember(delivery.pending, id, exists && pendingConversationMessage(entry.record) &&
		(receipt.receipt == "queued" || receipt.expiredReceipt))
}

// snapshotDelivery fetches only indexed work and the digests that could have
// published an otherwise unpublished original before an interrupted write.
func (index *messagePairIndex) snapshotDelivery(now time.Time, holds map[string]channelHold) (map[string]messageEntry, bool) {
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready {
		return nil, false
	}
	delivery := index.delivery
	rows := make(map[string]messageEntry)
	add := func(id string) {
		if entry, ok := delivery.records[id]; ok {
			rows[id] = entry
			for digest := range delivery.digestMembers[id] {
				rows[digest] = delivery.records[digest]
			}
		}
	}
	for id := range delivery.work {
		add(id)
	}
	due := delivery.due
	end := sort.Search(len(due), func(i int) bool { return due[i].at.After(now) })
	for _, row := range due[:end] {
		add(row.id)
	}
	for _, hold := range holds {
		for _, direction := range []messageDirection{{hold.A, hold.B}, {hold.B, hold.A}} {
			for id := range delivery.uncaptured[direction] {
				receipt := index.records[id].receipt
				if (receipt != "dropped" && receipt != "refused") || len(delivery.digestMembers[id]) != 0 {
					add(id)
				}
			}
			if dueChannelHold(hold, now) {
				for id := range delivery.settled[direction] {
					add(id)
				}
			}
		}
	}
	return rows, true
}

func (s *Service) verifyDeliveryRows(ctx context.Context, indexed map[string]messageEntry) ([]messageEntry, error) {
	rows := make([]messageEntry, 0, len(indexed))
	for id, planned := range indexed {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := s.state.Get(ctx, "message."+id)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			s.messageIndex.forgetMissing(id, indexedMessage{messageRevision: planned.revision}, true)
			continue
		}
		if err != nil {
			return nil, err
		}
		if entry.Revision() == planned.revision {
			rows = append(rows, planned)
		}
	}
	sortMessageEntries(rows)
	return rows, nil
}

func (index *messagePairIndex) deliveryRowCurrent(entry messageEntry) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	return index.ready && index.records[entry.record.Envelope.ID].messageRevision == entry.revision
}

// ReconcileMessageIndexes reads revisions since the last successful pass. Local writes are
// already visible through observe. This catches natural TTL deletions and any
// writes whose acknowledgement was lost. A stale delete-marker window is a
// rebuild condition, because missed deletes cannot be distinguished from puts.
func (s *Service) ReconcileMessageIndexes(ctx context.Context) error {
	index := s.messageIndex
	started := time.Now()
	status, err := s.state.Status(ctx)
	if err != nil {
		return err
	}
	bucket, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return s.BackfillMessageIndexes(ctx)
	}
	info := bucket.StreamInfo()
	markerTTL := info.Config.SubjectDeleteMarkerTTL
	index.mu.Lock()
	generation, cursor, ready := index.generation, index.cursor, index.ready
	reconciled := index.reconciledAt
	if !ready {
		reconciled = index.snapshotStarted
	}
	index.mu.Unlock()

	if markerTTL > 0 && !reconciled.IsZero() && started.Sub(reconciled) >= markerTTL &&
		(cursor != 0 || ready) {
		s.config.Logger.Warn("control message indexes rebuilding", "tenant", s.config.Tenant,
			"reason", "delete_marker_gap", "elapsed", started.Sub(reconciled), "marker_ttl", markerTTL)
		s.invalidateMessageIndex("delete_marker_gap", "message.*,msg.*", nil)
		ready = false
	}
	if !ready {
		return s.BackfillMessageIndexes(ctx)
	}

	if cursor < info.State.LastSeq {
		err = s.visitStateSnapshot(ctx, []string{"message.*", "msg.*"}, func(entry jetstream.KeyValueEntry) error {
			return index.snapshotEntry(entry, generation)
		}, jetstream.IncludeHistory(), jetstream.ResumeFromRevision(cursor+1))
	}
	if err != nil {
		return err
	}
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready || index.generation != generation {
		return errors.New("delivery index changed during reconciliation")
	}
	index.cursor = max(index.cursor, info.State.LastSeq)
	for id := range index.deleted {
		row := index.records[id]
		if max(row.messageRevision, row.receiptRevision) <= index.cursor {
			delete(index.deleted, id)
			delete(index.records, id)
		}
	}
	index.reconciledAt = started
	return nil
}

func (index *messagePairIndex) teamDeliveryRows(work []messageEntry, reports map[string]teamReport) map[string]messageEntry {
	index.mu.Lock()
	defer index.mu.Unlock()
	delivery := index.delivery
	rows := make(map[string]messageEntry)
	add := func(id string) {
		if entry, ok := delivery.records[id]; ok {
			rows[id] = entry
		}
	}
	addReplies := func(id string) {
		for reply := range delivery.replies[id] {
			add(reply)
		}
	}
	for _, entries := range delivery.outgoing {
		if len(entries) != 0 {
			add(entries[len(entries)-1].id)
		}
	}
	for _, entries := range delivery.published {
		if len(entries) == 0 {
			continue
		}
		// The legacy pass selects the earliest ID among equal acceptance
		// timestamps when finding a worker's latest published update.
		newest := entries[len(entries)-1].at
		pos, _ := slices.BinarySearchFunc(entries, messageOrder{at: newest}, compareMessageOrder)
		add(entries[pos].id)
		addReplies(entries[pos].id)
	}
	for _, entry := range work {
		env := entry.record.Envelope
		add(env.ID)
		addReplies(env.ID)
	}
	for name, sections := range delivery.sections {
		report := reports[name]
		start := sort.Search(len(sections), func(i int) bool {
			at := sections[i].at
			return at.After(report.Slot) || at.Equal(report.Slot) && report.StillContent == "" && report.ObservedAt.IsZero()
		})
		for _, section := range sections[start:] {
			add(section.id)
		}
	}
	for id := range delivery.turns {
		if len(delivery.reported[id]) != 0 {
			continue
		}
		add(id)
		original := delivery.records[id].record
		entries := delivery.outgoing[original.Envelope.To]
		pos, _ := slices.BinarySearchFunc(entries, messageOrder{at: original.AcceptedAt}, compareMessageOrder)
		if pos < len(entries) && !entries[pos].at.After(original.TeamTurn.ObservedAt) {
			add(entries[pos].id)
		}
	}
	for id, entry := range rows {
		if entry.record.TeamTurn != nil {
			for report := range delivery.reported[id] {
				add(report)
			}
		}
	}
	return rows
}

func (index *messagePairIndex) hasAcknowledgement(from, to string, at time.Time) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	delivery := index.delivery
	entries := delivery.conversations[messageDirection{from, to}]
	pos, _ := slices.BinarySearchFunc(entries, messageOrder{at: at}, compareMessageOrder)
	for ; pos < len(entries) && entries[pos].at.Equal(at); pos++ {
		env := delivery.records[entries[pos].id].record.Envelope
		purpose := env.messagePurpose()
		if (purpose == "task" || purpose == "urgent") && len(env.Attachments) == 0 && acknowledgementOnly(env.Body) {
			return true
		}
	}
	return false
}

func (index *messagePairIndex) watchReported(from, to string, after, until time.Time) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	entries := index.delivery.conversations[messageDirection{from, to}]
	pos := sort.Search(len(entries), func(i int) bool { return entries[i].at.After(after) })
	return pos < len(entries) && !entries[pos].at.After(until)
}

func (index *messagePairIndex) attachmentRows(retention int) (map[string]messageEntry, uint64) {
	index.mu.Lock()
	defer index.mu.Unlock()
	delivery := index.delivery
	rows := make(map[string]messageEntry)
	pairs := make(map[messageDirection]bool)
	for id := range delivery.files {
		entry := delivery.records[id]
		rows[id] = entry
		env := entry.record.Envelope
		if env.messagePurpose() == "" {
			continue
		}
		pairs[messageDirection{env.From, env.To}] = true
		pairs[messageDirection{env.To, env.From}] = true
	}
	for direction := range pairs {
		entries := delivery.conversations[direction]
		for _, row := range entries[max(0, len(entries)-retention):] {
			rows[row.id] = delivery.records[row.id]
		}
	}
	return rows, index.version
}

func (index *messagePairIndex) pendingDeliveryRows() map[string]messageEntry {
	index.mu.Lock()
	defer index.mu.Unlock()
	delivery := index.delivery
	rows := make(map[string]messageEntry)
	for id := range delivery.pending {
		entry := delivery.records[id]
		if notice := delivery.records[expiredNoticeID(id)]; notice.record.Sequence != 0 {
			rows[notice.record.Envelope.ID] = notice
		}
		rows[id] = entry
		if notice := delivery.records[stableID("queued-notice."+id)]; notice.record.Sequence != 0 {
			rows[notice.record.Envelope.ID] = notice
		}
	}
	return rows
}

func (index *messagePairIndex) settledAttachmentRows() []messageEntry {
	index.mu.Lock()
	defer index.mu.Unlock()
	var rows []messageEntry
	for id := range index.delivery.files {
		entry := index.delivery.records[id]
		record := entry.record
		if record.SettleCreator != "" && record.Sequence == 0 && !record.SettleDropped {
			rows = append(rows, entry)
		}
	}
	return rows
}

func (index *messagePairIndex) unchanged(version uint64) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	return index.ready && index.version == version
}

func (index *messagePairIndex) noticeCurrent(id string, record messageRecord, receiptRevision uint64) bool {
	index.mu.Lock()
	defer index.mu.Unlock()
	current := index.delivery.records[id].record
	return index.ready && index.records[id].receiptRevision == receiptRevision &&
		current.Sequence == record.Sequence && current.AcceptedAt.Equal(record.AcceptedAt) &&
		current.SettleReleasedAt.Equal(record.SettleReleasedAt) && pendingConversationMessage(current)
}

func (index *messagePairIndex) hasPublished(id string) bool {
	if index == nil {
		return false
	}
	index.mu.Lock()
	defer index.mu.Unlock()
	return index.ready && index.delivery.records[id].record.Sequence != 0
}
