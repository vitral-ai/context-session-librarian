package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Tick recovers accepted sends, flushes due grouped messages, and sends one
// reminder per unanswered counterpart message.
func (s *Service) Tick(ctx context.Context) error {
	return errors.Join(s.monitorMirrors(ctx), s.deliveryTick(ctx), s.ApplyRevocations(ctx), s.credentialExpiryNotices(ctx))
}

type deliveryTimingKey struct{}

type deliveryTiming struct {
	commits    int
	total, max time.Duration
}

func (s *Service) deliveryTick(ctx context.Context) error {
	started := time.Now()
	timing := &deliveryTiming{}
	ctx = context.WithValue(ctx, deliveryTimingKey{}, timing)
	if err := s.ReconcileMessageIndexes(ctx); err != nil {
		return err
	}
	now := s.clock().UTC()
	holds, err := s.channelHolds(ctx, "")
	if err != nil {
		return err
	}
	planned, ready := s.messageIndex.snapshotDelivery(now, holds)
	if !ready {
		return errors.New("delivery index not ready")
	}
	entries, err := s.verifyDeliveryRows(ctx, planned)
	if err != nil {
		return err
	}
	err = s.deliverIndexed(ctx, entries, now)
	s.config.Logger.Info("control delivery tick completed", "tenant", s.config.Tenant,
		"projected", len(planned), "verified", len(entries), "commit_count", timing.commits,
		"max_lock_hold", timing.max, "total_lock_hold", timing.total, "elapsed", time.Since(started), "success", err == nil)
	return err
}

func (s *Service) deliverIndexed(ctx context.Context, entries []messageEntry, now time.Time) error {
	settleErr := s.advanceIndexedChannelHolds(ctx, entries, now)
	heldErr := s.advanceIndexedPairHolds(ctx, entries, now)

	// Resolve published or interrupted digests before building new groups.
	batched := map[string]uint64{}
	deferred := map[string]bool{}
	for _, entry := range entries {
		if entry.record.Envelope.Kind != "digest" {
			continue
		}
		var recovered uint64
		if entry.record.Sequence == 0 && entry.record.PublishFrom != 0 {
			var err error
			recovered, err = s.findPublication(ctx, entry.record)
			if err != nil {
				return err
			}
		}
		if err := s.withDeliveryLock(ctx, "delivery_digest", func() error {
			return s.recoverIndexedDigest(ctx, entry, recovered, now, batched, deferred)
		}); err != nil {
			return err
		}
	}
	groups := map[string][]messageEntry{}
	var dueRecipients []string
	for _, entry := range entries {
		if entry.record.Envelope.Kind == "digest" || entry.record.Sequence != 0 || !entry.record.HeldUntil.IsZero() {
			continue
		}
		if err := s.withDeliveryLock(ctx, "delivery_publish", func() error {
			return s.advanceIndexedEntry(ctx, entry, now, batched, deferred, groups, &dueRecipients)
		}); err != nil {
			return err
		}
	}
	activity, err := s.deliveryActivity(ctx, now)
	if err != nil {
		return err
	}
	reports, err := s.teamReportSnapshot(ctx)
	if err != nil {
		return err
	}
	teamRows := s.messageIndex.teamDeliveryRows(entries, reports)
	teamEntries, err := s.verifyDeliveryRows(ctx, teamRows)
	if err != nil {
		return err
	}
	if err := s.withDeliveryLock(ctx, "delivery_team", func() error {
		for name, group := range groups {
			groups[name] = slices.DeleteFunc(group, func(entry messageEntry) bool {
				return !s.messageIndex.deliveryRowCurrent(entry)
			})
		}
		teamEntries = slices.DeleteFunc(teamEntries, func(entry messageEntry) bool {
			return !s.messageIndex.deliveryRowCurrent(entry)
		})
		recipients, err := s.teamStatusWithActivity(ctx, teamEntries, groups, now, activity)
		dueRecipients = append(dueRecipients, recipients...)
		return err
	}); err != nil {
		return err
	}
	for _, name := range dueRecipients {
		if err := s.flushIndexedGroup(ctx, name, groups[name], now); err != nil {
			return err
		}
	}
	return errors.Join(heldErr, settleErr, s.deliveryMaintenance(ctx, now))
}

func (s *Service) withDeliveryLock(ctx context.Context, section string, work func() error) error {
	unlock := s.lockScheduled(section)
	acquired := time.Now()
	defer func() {
		hold := time.Since(acquired)
		unlock()
		if timing, ok := ctx.Value(deliveryTimingKey{}).(*deliveryTiming); ok {
			timing.commits++
			timing.total += hold
			timing.max = max(timing.max, hold)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return work()
}

func (s *Service) recoverIndexedDigest(ctx context.Context, entry messageEntry, recovered uint64, now time.Time, batched map[string]uint64, deferred map[string]bool) error {
	if !s.messageIndex.deliveryRowCurrent(entry) {
		return nil
	}
	env := entry.record.Envelope
	if env.Kind != "digest" {
		return nil
	}
	if recovered != 0 {
		if err := s.finishPublication(ctx, entry.record, entry.revision, recovered); err != nil {
			return err
		}
		entry.record.Sequence = recovered
	}
	if entry.record.Sequence == 0 {
		state, _, err := readState[messageState](ctx, s.state, "msg."+env.ID)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if state.State == "dropped" {
			return nil
		}
		for _, item := range env.Items {
			hold, err := s.holdForEnvelope(ctx, item)
			if err != nil {
				return err
			}
			if hold.Creator == "" {
				continue
			}
			for _, item := range env.Items {
				deferred[item.ID] = true
			}
			return nil
		}
		allowed, pending, err := s.canDeliver(ctx, env)
		if err != nil {
			return err
		}
		if pending {
			for _, item := range env.Items {
				deferred[item.ID] = true
			}
			return nil
		}
		if !allowed {
			if err := s.ensureMessageState(ctx, entry.record); err != nil {
				return err
			}
			if err := s.markDropped(ctx, env.ID, now); err != nil {
				return err
			}
			return nil
		}
		if err := s.recordServiceMessage(ctx, env); err != nil {
			return err
		}
		record, _, err := readState[messageRecord](ctx, s.state, "message."+env.ID)
		if err != nil {
			return err
		}
		entry.record.Sequence = record.Sequence
	}
	for _, item := range env.Items {
		batched[item.ID] = entry.record.Sequence
	}
	return nil
}

func (s *Service) advanceIndexedEntry(ctx context.Context, entry messageEntry, now time.Time, batched map[string]uint64, deferred map[string]bool,
	groups map[string][]messageEntry, dueRecipients *[]string) error {
	if !s.messageIndex.deliveryRowCurrent(entry) {
		return nil
	}
	env := entry.record.Envelope
	if entry.record.Sequence != 0 || !entry.record.HeldUntil.IsZero() ||
		(entry.record.CheckPairRevision == 0 && entry.record.ReadyAt.After(now)) {
		return nil
	}
	if sequence, exists := batched[env.ID]; exists {
		entry.record.Sequence = sequence
		if _, err := s.writeExpiring(ctx, "message."+env.ID, entry.record, entry.revision, messageAge); err != nil {
			return err
		}
		return nil
	}
	if deferred[env.ID] {
		return nil
	}
	hold, err := s.holdForEnvelope(ctx, env)
	if err != nil || hold.Creator != "" {
		return err
	}
	if s.config.DisableDeliveryExpiry && isExpiredDeliveryNotice(env) {
		return nil
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+env.ID)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if state.State == "dropped" || state.State == "refused" {
		return nil
	}
	if entry.record.CheckPairRevision != 0 {
		if sequence, err := s.recoverPublication(ctx, entry); err != nil {
			return err
		} else if sequence != 0 {
			return nil
		}
		from := strings.TrimPrefix(entry.record.CheckCaller, channelCheckPrefix)
		allowed, revision, pending, err := s.pairAllowed(ctx, from, env.To)
		if err != nil {
			return err
		}
		if pending {
			return nil
		}
		source, err := s.pairEndpoint(ctx, "owner", from)
		if err != nil {
			return err
		}
		target, err := s.pairEndpoint(ctx, "owner", env.To)
		if err != nil {
			return err
		}
		if !source.managed || !target.managed || !allowed || revision != entry.record.CheckPairRevision {
			if err := s.ensureMessageState(ctx, entry.record); err != nil {
				return err
			}
			if err := s.markDropped(ctx, env.ID, now); err != nil {
				return err
			}
			return nil
		}
	}
	if err := s.ensureMessageState(ctx, entry.record); err != nil {
		return err
	}
	allowed, pending, err := s.canDeliver(ctx, env)
	if err != nil {
		return err
	}
	if pending {
		return nil
	}
	if !allowed {
		if err := s.markDropped(ctx, env.ID, now); err != nil {
			return err
		}
		return nil
	}
	if env.Kind == "message" || env.Kind == "reply" {
		if err := s.mentionPair(ctx, entry.record); err != nil {
			return err
		}
	}
	if entry.record.CheckPairRevision != 0 || entry.record.ReadyAt.Equal(entry.record.AcceptedAt) {
		if env.Kind == "system" || entry.record.CheckCaller != "" || entry.record.TeamWait || !entry.record.TeamSlot.IsZero() {
			if err := s.recordServiceMessage(ctx, env); err != nil {
				return err
			}
			return nil
		}
		if err := s.publishRecord(ctx, entry.record, entry.revision); err != nil {
			return err
		}
		return nil
	}
	if groups[env.To] == nil {
		*dueRecipients = append(*dueRecipients, env.To)
	}
	groups[env.To] = append(groups[env.To], entry)
	return nil
}

func (s *Service) deliveryMaintenance(ctx context.Context, now time.Time) error {
	reminders := s.sendReminders(ctx, now)
	watches := s.advanceWatches(ctx, nil, now, true)
	retention, err := s.retention(ctx)
	if err != nil {
		return errors.Join(reminders, watches, err)
	}
	fileRows, fileVersion := s.messageIndex.attachmentRows(retention)
	fileEntries, err := s.verifyDeliveryRows(ctx, fileRows)
	if err != nil {
		return errors.Join(reminders, watches, err)
	}
	files := s.withDeliveryLock(ctx, "delivery_files", func() error {
		if !s.messageIndex.unchanged(fileVersion) {
			return nil
		}
		return errors.Join(s.pruneFiles(ctx, fileEntries), s.pruneSettledFiles(ctx, s.messageIndex.settledAttachmentRows()))
	})
	pending, err := s.verifyDeliveryRows(ctx, s.messageIndex.pendingDeliveryRows())
	if err != nil {
		return errors.Join(reminders, watches, files, err)
	}
	notices := s.noticeQueued(ctx, pending, now, nil)
	plan, hierarchy := s.prepareHierarchy(ctx)
	if hierarchy == nil {
		hierarchy = s.withDeliveryLock(ctx, "delivery_hierarchy_commit", func() error {
			_, _, err := s.commitHierarchy(ctx, plan)
			return err
		})
	}
	return errors.Join(reminders, watches, files, notices, hierarchy)
}

func (s *Service) flushIndexedGroup(ctx context.Context, recipient string, entries []messageEntry, now time.Time) error {
	parts, revisions, err := makeDigestParts(entries)
	if err != nil {
		return err
	}
	for i, part := range parts {
		superseded := false
		err := s.withDeliveryLock(ctx, "delivery_digest_commit", func() error {
			for _, env := range part {
				if !s.messageIndex.deliveryRowCurrent(revisions[env.ID]) {
					superseded = true
					return nil
				}
				hold, err := s.holdForEnvelope(ctx, env)
				if err != nil {
					return err
				}
				if hold.Creator != "" {
					superseded = true
					return nil
				}
				allowed, _, err := s.canDeliver(ctx, env)
				if err != nil {
					return err
				}
				if !allowed {
					superseded = true
					return nil
				}
			}
			return s.publishDigestPart(ctx, recipient, part, revisions, i+1, len(parts), now)
		})
		if err != nil || superseded {
			return err
		}
	}
	return nil
}

func (s *Service) sendReminders(ctx context.Context, now time.Time) error {
	type pendingReminder struct {
		key, name, peer string
		revision        uint64
		session         PairSession
	}
	var reports []pendingReminder
	err := s.visitSnapshot(ctx, "session.*.*", func(entry jetstream.KeyValueEntry) error {
		var session PairSession
		if err := json.Unmarshal(entry.Value(), &session); err != nil {
			return err
		}
		names := strings.Split(entry.Key(), ".")
		if session.LastFrom != names[1] && session.LastFrom != names[2] {
			return nil
		}
		peer, name := session.LastFrom, names[1]
		if peer == name {
			name = names[2]
		}
		if session.needsReminder(peer, now) {
			reports = append(reports, pendingReminder{entry.Key(), name, peer, entry.Revision(), session})
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, report := range reports {
		err := s.withDeliveryLock(ctx, "delivery_reminder_commit", func() error {
			current, err := s.state.Get(ctx, report.key)
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			if current.Revision() != report.revision ||
				s.messageIndex.hasAcknowledgement(report.peer, report.name, report.session.LastMsgAt) {
				return nil
			}
			enabled, err := s.deliveryAgent(ctx, report.peer)
			if err != nil || !enabled {
				return err
			}
			agent, _, err := s.controlAgent(ctx, report.name)
			var refused *apiError
			if errors.As(err, &refused) {
				return nil
			}
			if err != nil || !agent.conversational() || agent.Role != "worker" {
				return err
			}
			id := stableID("unanswered." + report.name + "." + report.peer + "." + report.session.LastMsgAt.UTC().Format(time.RFC3339Nano))
			body := "Unanswered message from " + report.peer + ". If you owe an update, send it now. Do not reply to this reminder."
			return s.recordServiceMessage(ctx, serviceEnvelope(id, report.name, "reminder", body, now))
		})
		if err != nil {
			return err
		}
	}
	return nil
}
