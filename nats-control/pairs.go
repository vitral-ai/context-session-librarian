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

type pairRequest struct {
	Action           string `json:"action"`
	A                string `json:"a,omitempty"`
	B                string `json:"b,omitempty"`
	Pending          bool   `json:"pending,omitempty"`
	channelRequestID string
}

type pairApproval struct {
	A       string `json:"a"`
	B       string `json:"b"`
	Allowed bool   `json:"allowed"`
}

type PairReadback struct {
	Key      string
	Revision uint64
	Allowed  bool
}

func pairWriteKey(a, b string) string {
	return "pair-write." + min(a, b) + "." + max(a, b)
}

func (s *Service) pairAllowed(ctx context.Context, from, to string) (bool, uint64, bool, error) {
	pending, _, err := readState[bool](ctx, s.state, pairWriteKey(from, to))
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, 0, false, err
	}
	if pending {
		return false, 0, true, nil
	}
	allowed, revision, err := readState[bool](ctx, s.state, "pair."+from+"."+to)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, 0, false, nil
	}
	return allowed, revision, false, err
}

func (s *Service) validateCoordinators(ctx context.Context, name string, coordinators []string) error {
	if !isRegisteredName(name) {
		return invalid("invalid agent name")
	}
	seen := make(map[string]bool)
	for _, coordinator := range coordinators {
		if !isRegisteredName(coordinator) || coordinator == name || seen[coordinator] {
			return invalid("coordinators must be distinct orchestrator names")
		}
		seen[coordinator] = true
		agent, _, err := readState[Agent](ctx, s.state, "agent."+coordinator)
		if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && agent.Role != "orchestrator") {
			return invalid("each coordinator must be a registered orchestrator")
		}
		if err != nil {
			return err
		}
		if err := s.activeAgent(ctx, coordinator); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) setCoordinators(ctx context.Context, name string, coordinators []string) (Agent, error) {
	if err := s.validateCoordinators(ctx, name, coordinators); err != nil {
		return Agent{}, err
	}
	record, rev, err := readState[Agent](ctx, s.state, "agent."+name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return Agent{}, missing("unknown agent")
	}
	if err != nil {
		return Agent{}, err
	}
	if !slices.Equal(record.Coordinators, coordinators) {
		s.invalidateHierarchy("roster_write", "agent."+name)
	}
	record.Coordinators = coordinators
	return record, writeState(ctx, s.state, "agent."+name, record, rev)
}

type pairEndpoint struct {
	Agent
	managed bool
}

func (s *Service) pairEndpoint(ctx context.Context, caller, endpoint string) (pairEndpoint, error) {
	agent, _, err := readState[Agent](ctx, s.state, "agent."+endpoint)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return pairEndpoint{}, nil
	}
	if err != nil {
		return pairEndpoint{}, err
	}
	active, err := s.deliveryAgent(ctx, endpoint)
	if err != nil || !active {
		return pairEndpoint{}, err
	}
	return pairEndpoint{agent, caller == "owner" || caller == endpoint || slices.Contains(agent.Coordinators, caller)}, nil
}

func pairInScope(a, b pairEndpoint) bool {
	return a.Role != "" && b.Role != "" && (a.managed || b.managed)
}

func (s *Service) managesPair(ctx context.Context, caller, a, b string) (bool, error) {
	left, err := s.pairEndpoint(ctx, caller, a)
	if err != nil {
		return false, err
	}
	right, err := s.pairEndpoint(ctx, caller, b)
	return pairInScope(left, right), err
}

func (s *Service) pairs(ctx context.Context, caller, role string, request pairRequest) (response any, err error) {
	return s.pairsAs(ctx, caller, role, caller, request)
}

func (s *Service) pairsAs(ctx context.Context, caller, role, actor string, request pairRequest) (response any, err error) {
	if caller != "owner" && role != "orchestrator" {
		return nil, forbidden("pairs requires a coordinator or owner")
	}
	if request.Action == "list" {
		if request.A != "" || request.B != "" {
			return nil, invalid("pair list does not take endpoint arguments")
		}
		return s.listPairs(ctx, caller, request.Pending)
	}
	defer func() {
		s.config.Logger.Info("control pair decision", "tenant", s.config.Tenant, "actor", actor,
			"action", request.Action, "a", request.A, "b", request.B, "success", err == nil)
	}()
	if (request.Action != "allow" && request.Action != "deny") || request.Pending ||
		!isRegisteredName(request.A) || !isRegisteredName(request.B) || request.A == request.B {
		return nil, invalid("allow or deny requires two distinct agents")
	}
	left, err := s.pairEndpoint(ctx, caller, request.A)
	if err != nil {
		return nil, err
	}
	right, err := s.pairEndpoint(ctx, caller, request.B)
	if err != nil {
		return nil, err
	}
	if !pairInScope(left, right) {
		return nil, forbidden("the pair is outside the caller's coordinator scope")
	}
	if caller != "owner" && request.Action == "allow" &&
		(!slices.Contains(left.Coordinators, caller) || !slices.Contains(right.Coordinators, caller)) {
		sameTeam, err := s.channelSameTeam(ctx, left.Agent, right.Agent)
		if err != nil {
			return nil, err
		}
		if !sameTeam || caller != request.A && caller != request.B {
			return nil, forbidden("cross-team channel creation requires the peer to accept the request")
		}
	}
	creator := "owner"
	if caller == "owner" || (left.managed && right.managed) {
		creator = caller
	}
	return s.applyPairDecision(ctx, caller, creator, actor, request, left, right)
}

type pairCommit struct {
	channel   channelRecord
	revisions []PairReadback
	at        time.Time
}

func (s *Service) commitPairDecision(ctx context.Context, creator, actor string, request pairRequest) (_ pairCommit, err error) {
	started := time.Now()
	phase := "mirror_preflight"
	defer func() {
		s.config.Logger.Info("control pair commit", "tenant", s.config.Tenant, "actor", actor,
			"action", request.Action, "a", request.A, "b", request.B,
			"phase", phase, "elapsed", time.Since(started), "success", err == nil)
	}()
	if s.config.VerifyPairs == nil {
		return pairCommit{}, invalid("pair mirror verification is unavailable")
	}
	if err := s.config.VerifyPairs(ctx, nil); err != nil {
		return pairCommit{}, err
	}
	phase = "local_write"
	if request.channelRequestID == "" {
		if err := s.cancelChannelRequest(ctx, request.A, request.B); err != nil {
			return pairCommit{}, err
		}
	}
	gate := pairWriteKey(request.A, request.B)
	pending, gateRevision, err := readState[bool](ctx, s.state, gate)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return pairCommit{}, err
	}
	allowed := request.Action == "allow"
	now := s.clock().UTC()
	channel, channelRevision, writeChannel, err := s.channelForPairDecision(ctx, request.A, request.B, allowed, creator, actor, now)
	if err != nil {
		return pairCommit{}, err
	}
	if !pending {
		gateRevision, err = s.writeExpiring(ctx, gate, true, gateRevision, 0)
		if err != nil {
			return pairCommit{}, err
		}
	}
	if writeChannel {
		if request.channelRequestID != "" {
			channel.CreatedBy = creator
		}
		if err := writeState(ctx, s.state, channelKey(request.A, request.B), channel, channelRevision); err != nil {
			return pairCommit{}, err
		}
	}
	revisions := make([]PairReadback, 0, 2)
	for _, key := range []string{"pair." + request.A + "." + request.B, "pair." + request.B + "." + request.A} {
		value, rev, err := readState[bool](ctx, s.state, key)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return pairCommit{}, err
		}
		if rev == 0 || value != allowed {
			rev, err = s.writeExpiring(ctx, key, allowed, rev, 0)
			if err != nil {
				return pairCommit{}, err
			}
		}
		read, localRev, err := readState[bool](ctx, s.state, key)
		if err != nil {
			return pairCommit{}, err
		}
		if read != allowed || rev != localRev {
			return pairCommit{}, errors.New("local pair revision did not match")
		}
		revisions = append(revisions, PairReadback{key, rev, allowed})
	}
	phase = "mirror_verify"
	if err := s.config.VerifyPairs(ctx, revisions); err != nil {
		return pairCommit{}, err
	}
	phase = "clear_gate"
	if !allowed {
		now = s.acceptanceTime()
		key := pairDenialKey(request.A, request.B)
		_, revision, err := readState[time.Time](ctx, s.state, key)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return pairCommit{}, err
		}
		if _, err := s.writeExpiring(ctx, key, now, revision, pairHold); err != nil {
			return pairCommit{}, err
		}
	}
	if err := writeState(ctx, s.state, gate, false, gateRevision); err != nil {
		return pairCommit{}, err
	}
	phase = "committed"
	return pairCommit{channel: channel, revisions: revisions, at: now}, nil
}

func (s *Service) applyPairDecision(ctx context.Context, caller, creator, actor string, request pairRequest, left, right pairEndpoint) (any, error) {
	commit, err := s.commitPairDecision(ctx, creator, actor, request)
	if err != nil {
		return nil, err
	}
	entries, err := s.heldMessages(ctx, request.A, request.B)
	if err != nil {
		return nil, err
	}
	if err := s.advanceHeldPairs(ctx, entries, commit.at, request.A, request.B); err != nil {
		return nil, err
	}
	if left.managed != right.managed {
		other, endpoint := right, request.B
		if right.managed {
			other, endpoint = left, request.A
		}
		if err := s.noticePairDecision(ctx, caller, request, endpoint, other.Agent, commit.revisions, commit.at); err != nil {
			return nil, err
		}
	}
	return pairApproval{request.A, request.B, request.Action == "allow"}, nil
}

func (s *Service) noticePairDecision(ctx context.Context, caller string, request pairRequest, endpoint string, other Agent, revisions []PairReadback, now time.Time) error {
	recipients := other.Coordinators
	if other.Role == "orchestrator" {
		recipients = append(slices.Clone(recipients), endpoint)
	}
	body := fmt.Sprintf("%s applied %s to the pair %s ↔ %s.", caller, request.Action, request.A, request.B)
	low, high := min(revisions[0].Revision, revisions[1].Revision), max(revisions[0].Revision, revisions[1].Revision)
	for _, recipient := range recipients {
		if recipient == caller {
			continue
		}
		enabled, err := s.deliveryAgent(ctx, recipient)
		if err != nil {
			return err
		}
		if enabled {
			id := stableID(fmt.Sprintf("pair-decision.%s.%s.%d.%d.%s", caller, request.Action, low, high, recipient))
			if err := s.recordServiceMessage(ctx, serviceEnvelope(id, recipient, "system", body, now)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) listPairs(ctx context.Context, caller string, pendingOnly bool) (any, error) {
	pending, err := s.listHeldPairs(ctx, caller)
	if err != nil {
		return nil, err
	}
	result := struct {
		Pairs   []pairApproval `json:"pairs"`
		Pending []pendingPair  `json:"pending"`
	}{[]pairApproval{}, pending}
	if pendingOnly {
		return result, nil
	}
	keys, err := stateKeys(ctx, s.state, "pair.*.*")
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	scope := make(map[string]pairEndpoint)
	for _, key := range keys {
		parts := strings.Split(key, ".")
		if len(parts) != 3 {
			continue
		}
		for _, endpoint := range parts[1:] {
			if _, known := scope[endpoint]; known {
				continue
			}
			entry, err := s.pairEndpoint(ctx, caller, endpoint)
			if err != nil {
				return nil, err
			}
			scope[endpoint] = entry
		}
		if !pairInScope(scope[parts[1]], scope[parts[2]]) {
			continue
		}
		allowed, _, _, err := s.pairAllowed(ctx, parts[1], parts[2])
		if err != nil {
			return nil, err
		}
		if allowed {
			result.Pairs = append(result.Pairs, pairApproval{parts[1], parts[2], allowed})
		}
	}
	return result, nil
}
