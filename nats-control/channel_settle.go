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

var settledReadyAt = time.Date(9999, 12, 30, 0, 0, 0, 0, time.UTC)

type settleChannel struct {
	A string `json:"a"`
	B string `json:"b"`
}

type channelHold struct {
	settleChannel
	Creator   string    `json:"created_by"`
	SettledAt time.Time `json:"settled_at"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
	Resuming  bool      `json:"resuming,omitempty"`
}

type settleRequest struct {
	Action       string          `json:"action"`
	SettleAction string          `json:"settle_action,omitempty"`
	CreatedBy    string          `json:"created_by"`
	Channels     []settleChannel `json:"channels,omitempty"`
	TTLSeconds   *int64          `json:"ttl_seconds,omitempty"`
	Mode         string          `json:"mode,omitempty"`
	DeliverIDs   []string        `json:"deliver_ids,omitempty"`
	DropIDs      []string        `json:"drop_ids,omitempty"`
}

type settledMessage struct {
	settleChannel
	ID         string    `json:"id"`
	From       string    `json:"from"`
	To         string    `json:"to"`
	AcceptedAt time.Time `json:"accepted_at"`
}

type settledChannelStatus struct {
	settleChannel
	SettledAt time.Time `json:"settled_at"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
	HeldCount int       `json:"held_count"`
}

type settledUpdate struct {
	settleChannel
	Agent      string    `json:"agent"`
	ID         string    `json:"id"`
	AcceptedAt time.Time `json:"accepted_at"`
	Text       string    `json:"text"`
}

type settleStatus struct {
	CreatedBy    string                 `json:"created_by"`
	HeldCount    int                    `json:"held_count"`
	Channels     []settledChannelStatus `json:"channels"`
	Held         *[]settledMessage      `json:"held,omitempty"`
	LatestStatus []settledUpdate        `json:"latest_status,omitempty"`
	Delivered    []string               `json:"delivered,omitempty"`
	Dropped      []string               `json:"dropped,omitempty"`
}

func holdKey(a, b string) string {
	return "channel-hold." + min(a, b) + "." + max(a, b)
}

func eligibleForChannelHold(env Envelope) bool {
	return (env.Kind == "message" || env.Kind == "reply") && env.From != "owner" &&
		!(env.Urgency == "urgent" && (env.Reason == "needs_approval" || env.Reason == "blocked" || env.Reason == "security"))
}

func (s *Service) holdForEnvelope(ctx context.Context, env Envelope) (channelHold, error) {
	if !eligibleForChannelHold(env) {
		return channelHold{}, nil
	}
	hold, _, err := readState[channelHold](ctx, s.state, holdKey(env.From, env.To))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return channelHold{}, nil
	}
	return hold, err
}

func (s *Service) channelHolds(ctx context.Context, creator string) (map[string]channelHold, error) {
	holds := make(map[string]channelHold)
	err := s.visitSnapshot(ctx, "channel-hold.*.*", func(entry jetstream.KeyValueEntry) error {
		var hold channelHold
		if err := json.Unmarshal(entry.Value(), &hold); err != nil {
			return err
		}
		if creator == "" || creator == hold.Creator {
			holds[entry.Key()] = hold
		}
		return nil
	})
	return holds, err
}

func (s *Service) settleSelection(ctx context.Context, request settleRequest, action string, holds map[string]channelHold) ([]settleChannel, error) {
	pairs := request.Channels
	if len(pairs) == 0 {
		if action == "settle" {
			rows, err := s.channelRecords(ctx, request.CreatedBy, "owner", "")
			if err != nil {
				return nil, err
			}
			for _, row := range rows {
				if row.State == "open" {
					pairs = append(pairs, settleChannel{row.A, row.B})
				}
			}
		} else {
			for _, hold := range holds {
				pairs = append(pairs, hold.settleChannel)
			}
		}
	}
	seen := make(map[string]bool, len(pairs))
	for i, pair := range pairs {
		if !isRegisteredName(pair.A) || !isRegisteredName(pair.B) || pair.A == pair.B ||
			seen[holdKey(pair.A, pair.B)] {
			return nil, invalid("select each exact channel once")
		}
		pairs[i] = settleChannel{min(pair.A, pair.B), max(pair.A, pair.B)}
		seen[holdKey(pair.A, pair.B)] = true
		if action == "settle" {
			row, _, err := readState[channelRecord](ctx, s.state, channelKey(pair.A, pair.B))
			if err != nil {
				return nil, err
			}
			left, _, pending, err := s.pairAllowed(ctx, pair.A, pair.B)
			if err != nil {
				return nil, err
			}
			right, _, reversePending, err := s.pairAllowed(ctx, pair.B, pair.A)
			if err != nil {
				return nil, err
			}
			if row.CreatedBy != request.CreatedBy || !left || !right || pending || reversePending {
				return nil, forbidden("selected channel is not open and owned by this creator")
			}
		} else if _, ok := holds[holdKey(pair.A, pair.B)]; !ok {
			return nil, missing("selected channel has no hold under this creator")
		}
	}
	slices.SortFunc(pairs, func(a, b settleChannel) int {
		if a.A == b.A {
			return strings.Compare(a.B, b.B)
		}
		return strings.Compare(a.A, b.A)
	})
	return pairs, nil
}

// Creator provenance is immutable, but authorization follows the current
// endpoints and coordinators. An owner can recover any existing hold.
func (s *Service) authorizeChannelHold(ctx context.Context, caller, role string, pair settleChannel) error {
	if caller == "owner" || caller == pair.A || caller == pair.B {
		return nil
	}
	if role == "orchestrator" {
		left, err := s.pairEndpoint(ctx, caller, pair.A)
		if err != nil {
			return err
		}
		right, err := s.pairEndpoint(ctx, caller, pair.B)
		if err != nil {
			return err
		}
		if left.managed && right.managed {
			return nil
		}
	}
	return forbidden("the creator no longer manages both channel endpoints; ask the owner")
}

func (s *Service) settleRPC(ctx context.Context, caller, role string, body []byte) (any, error) {
	var request settleRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	action := request.Action
	if caller == "owner" {
		action = request.SettleAction
	} else if request.SettleAction != "" {
		return nil, invalid("settle_action is reserved for the owner route")
	}
	if (request.CreatedBy != "owner" && !isRegisteredName(request.CreatedBy)) ||
		(caller != "owner" && caller != request.CreatedBy) {
		return nil, forbidden("channel holds require the creator or the owner")
	}
	switch action {
	case "settle", "renew", "status", "held", "resume":
	default:
		return nil, invalid("unknown channel hold action")
	}
	if action != "resume" && (request.Mode != "" || len(request.DeliverIDs) != 0 || len(request.DropIDs) != 0) {
		return nil, invalid("message selections require resume")
	}
	var expiry time.Time
	now := s.clock().UTC()
	if request.TTLSeconds != nil {
		if (action != "settle" && action != "renew") || *request.TTLSeconds <= 0 ||
			*request.TTLSeconds > int64((1<<63-1)/time.Second) {
			return nil, invalid("invalid channel hold duration")
		}
		expiry = now.Add(time.Duration(*request.TTLSeconds) * time.Second)
	}
	holds, err := s.channelHolds(ctx, request.CreatedBy)
	if err != nil {
		return nil, err
	}
	pairs, err := s.settleSelection(ctx, request, action, holds)
	if err != nil {
		return nil, err
	}
	for _, pair := range pairs {
		if err := s.authorizeChannelHold(ctx, caller, role, pair); err != nil {
			return nil, err
		}
	}
	var backlog []messageEntry
	if action == "settle" && len(pairs) != 0 {
		backlog, err = s.settleBacklog(ctx, pairs)
		if err != nil {
			return nil, err
		}
		if err := s.prepareChannelBacklogFiles(ctx, backlog, pairs); err != nil {
			return nil, err
		}
	}
	switch action {
	case "settle", "renew":
		for _, pair := range pairs {
			key := holdKey(pair.A, pair.B)
			hold, revision, err := readState[channelHold](ctx, s.state, key)
			if errors.Is(err, jetstream.ErrKeyNotFound) && action == "settle" {
				hold = channelHold{settleChannel: pair, Creator: request.CreatedBy, SettledAt: now, ExpiresAt: expiry}
			} else if err != nil {
				return nil, err
			} else if hold.Creator != request.CreatedBy || hold.Resuming || (!hold.ExpiresAt.IsZero() && !now.Before(hold.ExpiresAt)) {
				return nil, forbidden("channel has a different or resuming hold")
			} else if action == "renew" {
				hold.ExpiresAt = expiry
			} else {
				continue
			}
			if err := writeState(ctx, s.state, key, hold, revision); err != nil {
				return nil, err
			}
			holds[key] = hold
		}
		if action == "settle" {
			if err := s.captureChannelBacklog(ctx, backlog, selectedHolds(pairs, holds)); err != nil {
				return nil, err
			}
		}
	case "resume":
		return s.resumeChannelHolds(ctx, request, pairs, holds, now)
	}
	return s.settledStatus(ctx, request.CreatedBy, pairs, holds, action == "held", action == "status" && caller == request.CreatedBy)
}

// Check the whole attachment reservation before installing any new gates.
func (s *Service) prepareChannelBacklogFiles(ctx context.Context, entries []messageEntry, pairs []settleChannel) error {
	selected := make(map[string]bool, len(pairs))
	for _, pair := range pairs {
		selected[holdKey(pair.A, pair.B)] = true
	}
	var envelope Envelope
	for _, entry := range entries {
		record, item := entry.record, entry.record.Envelope
		if record.Sequence != 0 || record.SettleCreator != "" || !record.HeldUntil.IsZero() ||
			!eligibleForChannelHold(item) || !selected[holdKey(item.From, item.To)] || len(item.Attachments) == 0 {
			continue
		}
		state, _, err := readState[messageState](ctx, s.state, "msg."+item.ID)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if state.State != "dropped" && state.State != "refused" {
			envelope.Attachments = append(envelope.Attachments, item.Attachments...)
		}
	}
	return s.pinSettledFiles(ctx, envelope)
}

// Pin already accepted work that has not reached the broker delivery stream.
// A confirmed publication is allowed to finish through the existing receiver.
func (s *Service) captureChannelBacklog(ctx context.Context, entries []messageEntry, holds map[string]channelHold) error {
	published := map[string]bool{}
	for _, entry := range entries {
		env := entry.record.Envelope
		if env.Kind == "digest" && slices.ContainsFunc(env.Items, func(item Envelope) bool { return heldByChannel(item, holds) }) {
			if err := s.captureSettledDigest(ctx, entry, published); err != nil {
				return err
			}
		}
	}
	for i := range entries {
		entry := &entries[i]
		env := entry.record.Envelope
		if err := s.captureSettledOriginal(ctx, entry, holds[holdKey(env.From, env.To)], published); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) captureSettledDigest(ctx context.Context, entry messageEntry, published map[string]bool) error {
	env := entry.record.Envelope
	sequence := entry.record.Sequence
	if sequence == 0 {
		var err error
		sequence, err = s.recoverPublication(ctx, entry)
		if err != nil {
			return err
		}
		if sequence == 0 {
			if err := s.ensureMessageState(ctx, entry.record); err != nil {
				return err
			}
			if err := s.markDropped(ctx, env.ID, s.clock().UTC()); err != nil {
				return err
			}
		}
	}
	if sequence != 0 {
		for _, item := range env.Items {
			published[item.ID] = true
		}
	}
	return nil
}

func (s *Service) captureSettledOriginal(ctx context.Context, entry *messageEntry, hold channelHold, published map[string]bool) error {
	record, env := &entry.record, entry.record.Envelope
	if hold.Creator == "" || !eligibleForChannelHold(env) || record.Sequence != 0 ||
		record.SettleCreator != "" || !record.HeldUntil.IsZero() || published[env.ID] {
		return nil
	}
	if sequence, err := s.recoverPublication(ctx, *entry); err != nil {
		return err
	} else if sequence != 0 {
		record.Sequence = sequence
		return nil
	}
	state, stateRevision, err := readState[messageState](ctx, s.state, "msg."+env.ID)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if state.State == "dropped" || state.State == "refused" {
		return nil
	}
	if err := s.pinSettledFiles(ctx, env); err != nil {
		return err
	}
	if stateRevision != 0 {
		if _, err := s.writeExpiring(ctx, "msg."+env.ID, state, stateRevision, 0); err != nil {
			return err
		}
	}
	record.SettleCreator, record.SettleSince, record.ReadyAt = hold.Creator, hold.SettledAt, settledReadyAt
	entry.revision, err = s.writeExpiring(ctx, "message."+env.ID, *record, entry.revision, 0)
	if err != nil {
		return err
	}
	if err := s.ensureMessageState(ctx, *record); err != nil {
		return err
	}
	return nil
}

func heldBy(record messageRecord, holds map[string]channelHold) bool {
	env := record.Envelope
	hold := holds[holdKey(env.From, env.To)]
	return belongsToHold(record, hold) && record.Sequence == 0 && !record.SettleDropped
}

func belongsToHold(record messageRecord, hold channelHold) bool {
	return hold.Creator != "" && record.SettleCreator == hold.Creator && record.SettleSince.Equal(hold.SettledAt)
}

func selectedHolds(pairs []settleChannel, holds map[string]channelHold) map[string]channelHold {
	selected := make(map[string]channelHold, len(pairs))
	for _, pair := range pairs {
		key := holdKey(pair.A, pair.B)
		if hold, ok := holds[key]; ok {
			selected[key] = hold
		}
	}
	return selected
}

func (s *Service) settledStatus(ctx context.Context, creator string, pairs []settleChannel, holds map[string]channelHold, list, latest bool) (settleStatus, error) {
	result := settleStatus{CreatedBy: creator, Channels: []settledChannelStatus{}}
	selected := selectedHolds(pairs, holds)
	entries, err := s.settleBacklog(ctx, pairs)
	if err != nil {
		return result, err
	}
	type summaryKey struct{ channel, agent string }
	last := map[summaryKey]messageRecord{}
	counts := map[string]int{}
	held := []settledMessage{}
	for _, entry := range entries {
		record, env := entry.record, entry.record.Envelope
		key := holdKey(env.From, env.To)
		hold := selected[key]
		if !heldBy(record, selected) {
			continue
		}
		counts[key]++
		result.HeldCount++
		if list {
			held = append(held, settledMessage{hold.settleChannel, env.ID, env.From, env.To, record.AcceptedAt})
		}
		if latest {
			last[summaryKey{key, env.From}] = record
		}
	}
	if list {
		result.Held = &held
	}
	// Populate empty channels as well, so a successful settle is visible.
	for _, pair := range pairs {
		key := holdKey(pair.A, pair.B)
		hold, ok := selected[key]
		if !ok {
			continue
		}
		result.Channels = append(result.Channels, settledChannelStatus{pair, hold.SettledAt, hold.ExpiresAt, counts[key]})
		for _, agent := range []string{pair.A, pair.B} {
			if record, ok := last[summaryKey{key, agent}]; ok {
				result.LatestStatus = append(result.LatestStatus, settledUpdate{pair, agent, record.Envelope.ID, record.AcceptedAt, record.Envelope.Body})
			}
		}
	}
	return result, nil
}

func (s *Service) releaseChannelMessage(ctx context.Context, entry *messageEntry, now time.Time) error {
	record := &entry.record
	sequence, err := s.recoverPublication(ctx, *entry)
	if err != nil || sequence != 0 {
		record.Sequence = sequence
		return err
	}
	allowed, pending, err := s.canDeliver(ctx, record.Envelope)
	if err != nil {
		return err
	}
	if !allowed || pending {
		return forbidden("held message still requires an active pair")
	}
	if err := s.restoreSettledFiles(ctx, record.Envelope); err != nil {
		return err
	}
	if record.SettleReleasedAt.IsZero() {
		record.SettleReleasedAt = now
		entry.revision, err = s.writeExpiring(ctx, "message."+record.Envelope.ID, *record, entry.revision, 0)
		if err != nil {
			return err
		}
	}
	if err := s.mentionPair(ctx, *record); err != nil {
		return err
	}
	if err := s.publishRecord(ctx, *record, entry.revision); err != nil {
		return err
	}
	stored, revision, err := readState[messageRecord](ctx, s.state, "message."+record.Envelope.ID)
	if err == nil {
		*entry = messageEntry{stored, revision}
	}
	return err
}

func heldByChannel(env Envelope, holds map[string]channelHold) bool {
	return eligibleForChannelHold(env) && holds[holdKey(env.From, env.To)].Creator != ""
}

func (s *Service) advanceSettledChannels(ctx context.Context, entries []messageEntry, holds map[string]channelHold, now time.Time) error {
	if len(holds) == 0 {
		return nil
	}
	if err := s.captureChannelBacklog(ctx, entries, holds); err != nil {
		return err
	}
	return s.drainSettledChannels(ctx, entries, holds, now)
}

func (s *Service) drainSettledChannels(ctx context.Context, entries []messageEntry, holds map[string]channelHold, now time.Time) error {
	blocked := map[string]bool{}
	var failures []error
	for i := range entries {
		entry := &entries[i]
		record, env := entry.record, entry.record.Envelope
		key := holdKey(env.From, env.To)
		hold := holds[key]
		if !heldBy(record, holds) || blocked[key] ||
			(!hold.Resuming && (hold.ExpiresAt.IsZero() || hold.ExpiresAt.After(now))) {
			continue
		}
		if err := s.releaseChannelMessage(ctx, entry, now); err != nil {
			blocked[key] = true
			failures = append(failures, err)
		}
	}
	for key, hold := range holds {
		if blocked[key] || (!hold.Resuming && (hold.ExpiresAt.IsZero() || hold.ExpiresAt.After(now))) {
			continue
		}
		_, revision, err := readState[channelHold](ctx, s.state, key)
		if err == nil {
			err = s.state.Delete(ctx, key, jetstream.LastRevision(revision))
		}
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Service) resumeChannelHolds(ctx context.Context, request settleRequest, pairs []settleChannel, holds map[string]channelHold, now time.Time) (settleStatus, error) {
	selected := selectedHolds(pairs, holds)
	result := settleStatus{CreatedBy: request.CreatedBy, Channels: []settledChannelStatus{}}
	entries, err := s.settleBacklog(ctx, pairs)
	if err != nil {
		return result, err
	}
	if err := s.captureChannelBacklog(ctx, entries, selected); err != nil {
		return result, err
	}
	switch request.Mode {
	case "all":
		if len(request.DeliverIDs) != 0 || len(request.DropIDs) != 0 {
			return result, invalid("resume all does not take message IDs")
		}
		for _, pair := range pairs {
			key := holdKey(pair.A, pair.B)
			hold, revision, err := readState[channelHold](ctx, s.state, key)
			if err != nil {
				return result, err
			}
			hold.Resuming = true
			if err := writeState(ctx, s.state, key, hold, revision); err != nil {
				return result, err
			}
			selected[key] = hold
		}
		releasing := map[string]bool{}
		for _, entry := range entries {
			if heldBy(entry.record, selected) {
				releasing[entry.record.Envelope.ID] = true
			}
		}
		if err := s.drainSettledChannels(ctx, entries, selected, now); err != nil {
			return result, err
		}
		for _, entry := range entries {
			if entry.record.Sequence != 0 && releasing[entry.record.Envelope.ID] {
				result.Delivered = append(result.Delivered, entry.record.Envelope.ID)
			}
		}
	case "select":
		deliver, drop, err := s.validateSettleIDs(request, entries, selected)
		if err != nil {
			return result, err
		}
		for i := range entries {
			entry := &entries[i]
			id := entry.record.Envelope.ID
			switch {
			case drop[id]:
				if !entry.record.SettleDropped {
					entry.record.SettleDropped = true
					if _, err := s.writeExpiring(ctx, "message."+id, entry.record, entry.revision, messageAge); err != nil {
						return result, err
					}
				}
				if err := s.markDropped(ctx, id, now); err != nil {
					return result, err
				}
				result.Dropped = append(result.Dropped, id)
			case deliver[id]:
				if entry.record.Sequence == 0 {
					if err := s.releaseChannelMessage(ctx, entry, now); err != nil {
						return result, err
					}
				}
				result.Delivered = append(result.Delivered, id)
			}
		}
	default:
		return result, invalid("resume mode must be all or select")
	}
	remaining, err := s.channelHolds(ctx, request.CreatedBy)
	if err != nil {
		return result, err
	}
	status, err := s.settledStatus(ctx, request.CreatedBy, pairs, remaining, false, false)
	status.Delivered, status.Dropped = result.Delivered, result.Dropped
	return status, err
}

func (s *Service) validateSettleIDs(request settleRequest, entries []messageEntry, holds map[string]channelHold) (map[string]bool, map[string]bool, error) {
	if len(request.DeliverIDs)+len(request.DropIDs) == 0 {
		return nil, nil, invalid("select the exact message IDs to deliver or drop")
	}
	matching := map[string]messageRecord{}
	for _, entry := range entries {
		record, env := entry.record, entry.record.Envelope
		if belongsToHold(record, holds[holdKey(env.From, env.To)]) {
			matching[env.ID] = record
		}
	}
	deliver, drop := map[string]bool{}, map[string]bool{}
	for _, ids := range []struct {
		values []string
		set    map[string]bool
		drop   bool
	}{{request.DeliverIDs, deliver, false}, {request.DropIDs, drop, true}} {
		for _, id := range ids.values {
			record, found := matching[id]
			if !found || deliver[id] || drop[id] || (ids.drop && record.Sequence != 0) || (!ids.drop && record.SettleDropped) {
				return nil, nil, invalid("resume selection contains an unavailable or repeated message")
			}
			ids.set[id] = true
		}
	}
	return deliver, drop, nil
}
