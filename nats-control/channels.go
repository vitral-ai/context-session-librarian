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

type channelRecord struct {
	A         string    `json:"a"`
	B         string    `json:"b"`
	CreatedBy string    `json:"created_by"`
	OpenedBy  string    `json:"opened_by"`
	OpenedAt  time.Time `json:"opened_at"`
	State     string    `json:"state"`
}

type channelRequest struct {
	Action        string `json:"action"`
	ChannelAction string `json:"channel_action,omitempty"`
	A             string `json:"a,omitempty"`
	B             string `json:"b,omitempty"`
	CreatedBy     string `json:"created_by,omitempty"`
	After         string `json:"after,omitempty"`
	RequestID     string `json:"request_id,omitempty"`
}

func channelKey(a, b string) string {
	return "channel." + min(a, b) + "." + max(a, b)
}

// Historical pair entries retain their activation timestamps but do not carry
// actor data. Use the later of the two grants and assign unknown provenance to owner.
func (s *Service) historicalChannel(ctx context.Context, a, b string) (channelRecord, error) {
	var opened time.Time
	for _, key := range []string{"pair." + a + "." + b, "pair." + b + "." + a} {
		entry, err := s.state.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return channelRecord{}, nil
		}
		if err != nil {
			return channelRecord{}, err
		}
		var allowed bool
		if err := json.Unmarshal(entry.Value(), &allowed); err != nil {
			return channelRecord{}, err
		}
		if !allowed {
			return channelRecord{}, nil
		}
		if entry.Created().After(opened) {
			opened = entry.Created()
		}
	}
	return channelRecord{min(a, b), max(a, b), "owner", "owner", opened.UTC(), "open"}, nil
}

// Prepare provenance before mutating pair keys. Commit it while the existing
// pair write gate still prevents either direction from being used.
func (s *Service) channelForPairDecision(ctx context.Context, a, b string, allowed bool, creator, actor string, now time.Time) (channelRecord, uint64, bool, error) {
	record, revision, err := readState[channelRecord](ctx, s.state, channelKey(a, b))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		record, err = s.historicalChannel(ctx, a, b)
	}
	if err != nil {
		return channelRecord{}, 0, false, err
	}
	if allowed && record.State != "open" {
		if record.CreatedBy == "" {
			record = channelRecord{A: min(a, b), B: max(a, b), CreatedBy: creator}
		}
		record.OpenedBy, record.OpenedAt, record.State = strings.TrimSuffix(actor, " for owner"), now, "open"
	} else if !allowed && record.State == "open" {
		record.State = "closed"
	} else if revision != 0 {
		return record, revision, false, nil
	}
	return record, revision, record.State != "", nil
}

func (s *Service) channels(ctx context.Context, caller, role string, body []byte) (any, error) {
	var request channelRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	action := request.Action
	if caller == "owner" {
		action = request.ChannelAction
	} else if request.ChannelAction != "" {
		return nil, invalid("channel_action is reserved for the owner route")
	}
	if action == "requests" || action == "accept" || action == "decline" {
		return s.channelRequestAction(ctx, caller, action, request)
	}
	if request.RequestID != "" {
		return nil, invalid("request_id requires accept or decline")
	}
	if action == "list" {
		if request.A != "" || request.B != "" || request.After != "" || request.CreatedBy != "owner" && !isRegisteredName(request.CreatedBy) {
			return nil, invalid("channel list requires a creator ID")
		}
		return s.listChannels(ctx, caller, role, request.CreatedBy)
	}
	if action == "backfill" && caller == "owner" {
		if request.A != "" || request.B != "" || request.CreatedBy != "" {
			return nil, invalid("backfill accepts only a page cursor")
		}
		return s.backfillChannels(ctx, request.After)
	}
	if (action != "create" && action != "remove") || request.CreatedBy != "" || request.After != "" ||
		!isRegisteredName(request.A) || !isRegisteredName(request.B) || request.A == request.B {
		return nil, invalid("channel mutation requires two distinct agent IDs")
	}
	var left, right pairEndpoint
	var err error
	// Owner removal is authorized by the existing channel record. An
	// offboarded endpoint is deliberately unavailable for every other action.
	if caller != "owner" || action != "remove" {
		left, err = s.pairEndpoint(ctx, caller, request.A)
		if err != nil {
			return nil, err
		}
		right, err = s.pairEndpoint(ctx, caller, request.B)
		if err != nil {
			return nil, err
		}
		if left.Role == "" || right.Role == "" {
			return nil, missing("channel endpoint is unavailable")
		}
	}
	key := channelKey(request.A, request.B)
	pairAction := "allow"
	if action == "create" {
		coordinatesBoth := role == "orchestrator" &&
			slices.Contains(left.Coordinators, caller) && slices.Contains(right.Coordinators, caller)
		if caller != "owner" && !coordinatesBoth {
			if caller != request.A && caller != request.B {
				return nil, forbidden("channel creation requires an endpoint, their common coordinator, or the owner")
			}
			sameTeam, err := s.channelSameTeam(ctx, left.Agent, right.Agent)
			if err != nil {
				return nil, err
			}
			if !sameTeam {
				return s.requestChannel(ctx, caller, request.A, request.B, left.Agent, right.Agent)
			}
		}
	} else {
		pairAction = "deny"
		record, _, err := readState[channelRecord](ctx, s.state, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) && caller == "owner" {
			record, err = s.historicalChannel(ctx, request.A, request.B)
		}
		if err != nil {
			return nil, err
		}
		if record.State == "" {
			return nil, missing("channel unavailable")
		}
		if caller != "owner" && record.CreatedBy != caller {
			return nil, forbidden("channel removal requires its creator or the owner")
		}
	}
	decision := pairRequest{Action: pairAction, A: request.A, B: request.B}
	if caller == "owner" && action == "create" {
		// The delivery tick rechecks the grant revisions before releasing held messages.
		commit, err := s.commitPairDecision(ctx, caller, caller, decision)
		s.config.Logger.Info("control channel decision", "tenant", s.config.Tenant, "actor", caller,
			"action", action, "a", request.A, "b", request.B, "success", err == nil, "held_release", "delivery_tick")
		if err != nil {
			return nil, err
		}
		return commit.channel, nil
	}
	_, err = s.applyPairDecision(ctx, caller, caller, caller, decision, left, right)
	s.config.Logger.Info("control channel decision", "tenant", s.config.Tenant, "actor", caller,
		"action", action, "a", request.A, "b", request.B, "success", err == nil)
	if err != nil {
		return nil, err
	}
	record, _, err := readState[channelRecord](ctx, s.state, key)
	return record, err
}

func (s *Service) listChannels(ctx context.Context, caller, role, creator string) (any, error) {
	rows, err := s.channelRecords(ctx, creator, caller, role)
	return struct {
		Channels []channelRecord `json:"channels"`
	}{rows}, err
}

func (s *Service) channelRecords(ctx context.Context, creator, caller, role string) ([]channelRecord, error) {
	rows := []channelRecord{}
	endpoints := make(map[string]pairEndpoint)
	endpoint := func(name string) (pairEndpoint, error) {
		if value, found := endpoints[name]; found {
			return value, nil
		}
		value, err := s.pairEndpoint(ctx, caller, name)
		if err == nil {
			endpoints[name] = value
		}
		return value, err
	}
	err := s.visitSnapshot(ctx, "channel.*.*", func(entry jetstream.KeyValueEntry) error {
		var record channelRecord
		if err := json.Unmarshal(entry.Value(), &record); err != nil {
			return err
		}
		if record.CreatedBy != creator {
			return nil
		}
		direct := caller == "owner" || caller == record.CreatedBy || caller == record.A || caller == record.B
		if !direct && role != "orchestrator" {
			return nil
		}
		left, err := endpoint(record.A)
		if err != nil || left.Role == "" {
			return err
		}
		right, err := endpoint(record.B)
		if err != nil || right.Role == "" || (!direct && !pairInScope(left, right)) {
			return err
		}
		forward, _, pending, err := s.pairAllowed(ctx, record.A, record.B)
		if err != nil || pending {
			return err
		}
		reverse, _, pending, err := s.pairAllowed(ctx, record.B, record.A)
		if err != nil || pending {
			return err
		}
		record.State = "closed"
		if forward && reverse {
			record.State = "open"
		}
		rows = append(rows, record)
		return nil
	})
	slices.SortFunc(rows, func(a, b channelRecord) int {
		return strings.Compare(channelKey(a.A, a.B), channelKey(b.A, b.B))
	})
	return rows, err
}

func (s *Service) backfillChannels(ctx context.Context, after string) (any, error) {
	keys, err := stateKeys(ctx, s.state, "pair.*.*")
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	result := struct {
		Created   int    `json:"created"`
		NextAfter string `json:"next_after,omitempty"`
	}{}
	processed := 0
	for _, key := range keys {
		names := strings.Split(key, ".")
		if len(names) != 3 || names[1] >= names[2] || key <= after {
			continue
		}
		if processed == 32 {
			return result, nil
		}
		processed++
		result.NextAfter = key
		a, b := names[1], names[2]
		_, _, pending, err := s.pairAllowed(ctx, a, b)
		if err != nil {
			return nil, err
		}
		if pending {
			continue
		}
		_, _, err = readState[channelRecord](ctx, s.state, channelKey(a, b))
		if err == nil {
			continue
		}
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, err
		}
		record, err := s.historicalChannel(ctx, a, b)
		if err != nil {
			return nil, err
		}
		if record.State != "" {
			if err := writeState(ctx, s.state, channelKey(a, b), record, 0); err != nil {
				return nil, err
			}
			result.Created++
		}
	}
	result.NextAfter = ""
	return result, nil
}
