package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const channelRequestLifetime = 24 * time.Hour

type channelProposal struct {
	RequestID   string    `json:"request_id"`
	A           string    `json:"a"`
	B           string    `json:"b"`
	CreatedBy   string    `json:"created_by"`
	Recipient   string    `json:"recipient"`
	RequestedAt time.Time `json:"requested_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	State       string    `json:"state"`
}

type storedChannelProposal struct {
	channelProposal
	RegisteredA time.Time `json:"registered_a"`
	RegisteredB time.Time `json:"registered_b"`
}

func channelProposalKey(a, b string) string {
	return "channel-request." + min(a, b) + "." + max(a, b)
}

func (p storedChannelProposal) current(a, b Agent) bool {
	return p.RegisteredA.Equal(a.RegisteredAt) && p.RegisteredB.Equal(b.RegisteredAt)
}

func (s *Service) channelSameTeam(ctx context.Context, a, b Agent) (bool, error) {
	for _, coordinator := range a.Coordinators {
		if !slices.Contains(b.Coordinators, coordinator) {
			continue
		}
		endpoint, err := s.pairEndpoint(ctx, "", coordinator)
		if err != nil || endpoint.Role == "orchestrator" {
			return endpoint.Role == "orchestrator", err
		}
	}
	return false, nil
}

func (s *Service) confirmedChannel(ctx context.Context, a, b string) (channelRecord, error) {
	forward, _, pending, err := s.pairAllowed(ctx, a, b)
	if err != nil || pending || !forward {
		return channelRecord{}, err
	}
	reverse, _, pending, err := s.pairAllowed(ctx, b, a)
	if err != nil || pending || !reverse {
		return channelRecord{}, err
	}
	record, _, err := readState[channelRecord](ctx, s.state, channelKey(a, b))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return s.historicalChannel(ctx, a, b)
	}
	return record, err
}

func (s *Service) requestChannel(ctx context.Context, caller, a, b string, left, right Agent) (any, error) {
	record, err := s.confirmedChannel(ctx, a, b)
	if err != nil || record.State == "open" {
		return record, err
	}
	if a > b {
		a, b, left, right = b, a, right, left
	}
	recipient := b
	if caller == b {
		recipient = a
	}
	key := channelProposalKey(a, b)
	proposal, revision, err := readState[storedChannelProposal](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	now := s.clock().UTC()
	if proposal.ExpiresAt.After(now) && proposal.current(left, right) {
		switch proposal.State {
		case "pending", "accepting":
			if caller != proposal.CreatedBy {
				return nil, forbidden("an incoming channel request already exists; list requests to respond")
			}
			return s.announceChannelRequest(ctx, proposal.channelProposal)
		case "declined":
			return nil, forbidden("the peer declined the channel request")
		}
	}
	if err := s.admitRate(ctx, now); err != nil {
		return nil, err
	}
	proposal = storedChannelProposal{
		channelProposal: channelProposal{
			RequestID: a + "." + b + "." + randomID(), A: a, B: b, CreatedBy: caller,
			Recipient: recipient, RequestedAt: now, ExpiresAt: now.Add(channelRequestLifetime), State: "pending",
		},
		RegisteredA: left.RegisteredAt, RegisteredB: right.RegisteredAt,
	}
	if _, err := s.writeExpiring(ctx, key, proposal, revision, 2*channelRequestLifetime); err != nil {
		return nil, err
	}
	return s.announceChannelRequest(ctx, proposal.channelProposal)
}

func (s *Service) announceChannelRequest(ctx context.Context, proposal channelProposal) (any, error) {
	id := stableID("channel-request." + proposal.RequestID)
	body := fmt.Sprintf("%s requested a channel with you. Run csl comms channel accept %s or csl comms channel decline %s.",
		proposal.CreatedBy, proposal.RequestID, proposal.RequestID)
	if err := s.recordServiceMessage(ctx, serviceEnvelope(id, proposal.Recipient, "system", body, proposal.RequestedAt)); err != nil {
		return nil, err
	}
	proposal.State = "pending"
	return proposal, nil
}

func (s *Service) channelRequestAction(ctx context.Context, caller, action string, request channelRequest) (any, error) {
	if request.A != "" || request.B != "" || request.After != "" || request.CreatedBy != "" {
		return nil, invalid("channel request actions take only a request ID")
	}
	if action == "requests" {
		if request.RequestID != "" {
			return nil, invalid("requests does not take a request ID")
		}
		return s.listChannelRequests(ctx, caller)
	}
	names := strings.Split(request.RequestID, ".")
	if len(names) != 3 || !isRegisteredName(names[0]) || !isRegisteredName(names[1]) || names[0] >= names[1] || len(names[2]) != 36 {
		return nil, invalid("invalid channel request ID")
	}
	key := channelProposalKey(names[0], names[1])
	proposal, revision, err := readState[storedChannelProposal](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) || err == nil && proposal.RequestID != request.RequestID {
		return nil, missing("channel request unavailable")
	}
	if err != nil {
		return nil, err
	}
	if caller != proposal.Recipient {
		return nil, forbidden("only the requested peer can respond")
	}
	if !proposal.ExpiresAt.After(s.clock()) {
		return nil, missing("channel request expired")
	}
	left, right, err := s.channelProposalEndpoints(ctx, caller, proposal)
	if err != nil {
		return nil, err
	}
	switch action {
	case "decline":
		if proposal.State != "pending" && proposal.State != "declined" {
			return nil, forbidden("channel request is no longer pending")
		}
		if proposal.State == "pending" {
			proposal.State = "declined"
			if _, err := s.writeExpiring(ctx, key, proposal, revision, channelRequestLifetime); err != nil {
				return nil, err
			}
		}
		return proposal.channelProposal, nil
	case "accept":
		if proposal.State == "accepted" {
			record, err := s.confirmedChannel(ctx, proposal.A, proposal.B)
			if err == nil && record.State != "open" {
				err = forbidden("the accepted channel is no longer open")
			}
			return record, err
		}
		if proposal.State != "pending" && proposal.State != "accepting" {
			return nil, forbidden("channel request is no longer pending")
		}
		if proposal.State == "pending" {
			proposal.State = "accepting"
			revision, err = s.writeExpiring(ctx, key, proposal, revision, 2*channelRequestLifetime)
			if err != nil {
				return nil, err
			}
		}
		decision := pairRequest{Action: "allow", A: proposal.A, B: proposal.B, channelRequestID: proposal.RequestID}
		// Both parties consented. The request notice was already routed to its peer.
		left.managed, right.managed = true, true
		if _, err := s.applyPairDecision(ctx, caller, proposal.CreatedBy, caller, decision, left, right); err != nil {
			return nil, err
		}
		proposal.State = "accepted"
		if _, err := s.writeExpiring(ctx, key, proposal, revision, channelRequestLifetime); err != nil {
			return nil, err
		}
		return s.confirmedChannel(ctx, proposal.A, proposal.B)
	}
	return nil, invalid("unknown channel request action")
}

func (s *Service) channelProposalEndpoints(ctx context.Context, caller string, proposal storedChannelProposal) (pairEndpoint, pairEndpoint, error) {
	a, err := s.pairEndpoint(ctx, caller, proposal.A)
	if err != nil {
		return pairEndpoint{}, pairEndpoint{}, err
	}
	b, err := s.pairEndpoint(ctx, caller, proposal.B)
	if err == nil && (a.Role == "" || b.Role == "" || !proposal.current(a.Agent, b.Agent)) {
		err = forbidden("channel request endpoint registration changed or is unavailable")
	}
	return a, b, err
}

func (s *Service) cancelChannelRequest(ctx context.Context, a, b string) error {
	key := channelProposalKey(a, b)
	proposal, revision, err := readState[storedChannelProposal](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil || proposal.State == "cancelled" {
		return err
	}
	proposal.State = "cancelled"
	_, err = s.writeExpiring(ctx, key, proposal, revision, channelRequestLifetime)
	return err
}

func (s *Service) listChannelRequests(ctx context.Context, caller string) (any, error) {
	result := struct {
		Requests []channelProposal `json:"requests"`
	}{Requests: []channelProposal{}}
	now := s.clock()
	err := s.visitSnapshot(ctx, "channel-request.*.*", func(entry jetstream.KeyValueEntry) error {
		var proposal storedChannelProposal
		if err := json.Unmarshal(entry.Value(), &proposal); err != nil {
			return err
		}
		if (proposal.State == "pending" || proposal.State == "accepting") && proposal.ExpiresAt.After(now) &&
			(caller == "owner" || caller == proposal.A || caller == proposal.B) {
			_, _, err := s.channelProposalEndpoints(ctx, caller, proposal)
			if err != nil {
				var failure *apiError
				if errors.As(err, &failure) && failure.Code == "forbidden" {
					return nil
				}
				return err
			}
			proposal.State = "pending"
			result.Requests = append(result.Requests, proposal.channelProposal)
		}
		return nil
	})
	return result, err
}
