package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go/jetstream"
)

type commsEnrollmentResult struct {
	commsInviteReply
	commsJoinBinding
	MachineJWT string `json:"machine_jwt"`
	AgentJWT   string `json:"agent_jwt"`
	TestID     string `json:"test_id"`
}

type commsMachineReservation struct {
	InviteID  string    `json:"invite_id"`
	PublicKey string    `json:"public_key"`
	ExpiresAt time.Time `json:"expires_at"`
	Committed bool      `json:"committed,omitempty"`
}

type commsSignedCredentials struct {
	MachineJWT     string    `json:"machine_jwt"`
	AgentJWT       string    `json:"agent_jwt"`
	AgentIssuedAt  time.Time `json:"agent_issued_at"`
	AgentExpiresAt time.Time `json:"agent_expires_at"`
}

// finishCommsJoin is called only after the relay proves the invite token
// and both bound keys. The mutation lock spans the registration and pair
// changes, but is never held while waiting for a delivery ACK.
func (s *Service) finishCommsJoin(ctx context.Context, invite commsInvite) (commsEnrollmentResult, error) {
	var result commsEnrollmentResult
	if invite.ClaimedAt.IsZero() || s.config.VerifyPairs == nil || s.unprovisioned(invite.Machine) {
		return result, forbidden("comms enrollment is unavailable for this invite")
	}
	if invite.Actor != "owner" {
		delegate := s.config.OwnerDelegate
		if delegate == "" || invite.Actor != delegate+" for owner" {
			return result, forbidden("invite issuer is unavailable")
		}
		if err := s.delegatedAuthority(ctx, delegate); err != nil {
			return result, err
		}
	}
	if err := s.activeAgent(ctx, invite.Name); err != nil {
		return result, err
	}
	for _, channel := range invite.Channels {
		peer, _, err := s.controlAgent(ctx, channel)
		if err != nil {
			return result, err
		}
		if !peer.conversational() {
			return result, forbidden("channel endpoint is no longer available")
		}
	}
	coordinators := []string(nil)
	if invite.Coordinator != "" {
		coordinators = []string{invite.Coordinator}
		if err := s.validateCoordinators(ctx, invite.Name, coordinators); err != nil {
			return result, err
		}
	}
	if err := s.config.VerifyPairs(ctx, nil); err != nil {
		return result, err
	}
	agentKey := "agent." + invite.Name
	agent, _, err := readState[Agent](ctx, s.state, agentKey)
	switch {
	case err == nil:
		if agent.CommsInviteID != invite.ID || agent.Machine != invite.Machine || agent.CLI != invite.CLI ||
			agent.Role != "worker" || agent.RebindID != "" || !slices.Equal(agent.Coordinators, coordinators) {
			return result, forbidden("invite agent registration is unavailable")
		}
	case !errors.Is(err, jetstream.ErrKeyNotFound):
		return result, err
	default:
		if err := s.reserveCommsMachine(ctx, invite); err != nil {
			return result, err
		}
		owner, _, err := s.claimSession(ctx, invite.Binding.Session, invite.Name)
		if err != nil {
			return result, err
		}
		if owner != "" {
			return result, forbidden("invite session already belongs to an agent")
		}
		agent = Agent{Role: "worker", CLI: invite.CLI, Machine: invite.Machine, Coordinators: coordinators,
			Delivery: defaultDelivery("worker"), Status: "idle", RegisteredAt: invite.ClaimedAt, CommsInviteID: invite.ID}
		if err := writeState(ctx, s.state, agentKey, agent, 0); err != nil {
			return result, err
		}
	}
	session, _, err := readState[string](ctx, s.state, "session."+invite.Binding.Session)
	if err != nil {
		return result, err
	}
	if session != invite.Name {
		return result, forbidden("invite session ownership changed")
	}
	if err := s.commitCommsMachine(ctx, invite); err != nil {
		return result, err
	}
	if err := s.ensureConsumer(ctx, invite.Name); err != nil {
		return result, err
	}
	signed, err := s.commsJoinCredentials(ctx, invite, agent)
	if err != nil {
		return result, err
	}
	testID := enrollmentTestID(invite.Name, invite.Binding.Session, invite.Binding.AgentKey)
	if err := s.ensureCommsEnrollmentTest(ctx, testID, invite); err != nil {
		return result, err
	}
	check, err := s.issueCheck(ctx, issueRequest{Name: invite.Name, ID: testID})
	if err != nil {
		return result, err
	}
	result = commsEnrollmentResult{invite.reply(), invite.Binding, signed.MachineJWT, signed.AgentJWT, testID}
	result.State = "enrolling"
	proof, ok := check.(sendResult)
	if !ok {
		return commsEnrollmentResult{}, errors.New("invalid enrollment test state")
	}
	switch proof.State {
	case "abandoned":
		return commsEnrollmentResult{}, forbidden("invite delivery test was abandoned")
	case "acked":
		if err := s.finishCommsChannels(ctx, invite); err != nil {
			return commsEnrollmentResult{}, err
		}
		result.State = "connected"
	}
	return result, nil
}

func (s *Service) ensureCommsEnrollmentTest(ctx context.Context, id string, invite commsInvite) error {
	record, _, err := readState[messageRecord](ctx, s.state, "message."+id)
	switch {
	case errors.Is(err, jetstream.ErrKeyNotFound):
		return s.publishEnrollmentTest(ctx, id, invite.Name, invite.Binding.AgentKey)
	case err != nil:
		return err
	case record.Envelope.To != invite.Name || record.OnboardKey != invite.Binding.AgentKey:
		return forbidden("invite delivery test is unavailable")
	case record.OnboardAbandoned:
		return forbidden("invite delivery test was abandoned")
	case record.Sequence != 0:
		return nil
	default:
		return s.recordServiceMessage(ctx, record.Envelope)
	}
}

func (s *Service) reserveCommsMachine(ctx context.Context, invite commsInvite) error {
	key := "comms-machine." + invite.Machine
	want := commsMachineReservation{InviteID: invite.ID, PublicKey: invite.Binding.MachineKey, ExpiresAt: invite.ExpiresAt}
	current, revision, err := readState[commsMachineReservation](ctx, s.state, key)
	switch {
	case err == nil:
		if current.InviteID == want.InviteID && current.PublicKey == want.PublicKey {
			return nil
		}
		if current.Committed || current.ExpiresAt.IsZero() || s.clock().Before(current.ExpiresAt) {
			return forbidden("machine already has a join reservation")
		}
	case !errors.Is(err, jetstream.ErrKeyNotFound):
		return err
	}
	// An expired pending reservation can be replaced only if registration
	// never completed. Recheck the registry before changing the exact revision.
	if err := s.visitSnapshot(ctx, "agent.*", func(entry jetstream.KeyValueEntry) error {
		var agent Agent
		if err := json.Unmarshal(entry.Value(), &agent); err != nil {
			return err
		}
		if agent.Machine == invite.Machine {
			return forbidden("invite requires a new machine label")
		}
		return nil
	}); err != nil {
		return err
	}
	return writeState(ctx, s.state, key, want, revision)
}

func (s *Service) commitCommsMachine(ctx context.Context, invite commsInvite) error {
	key := "comms-machine." + invite.Machine
	current, revision, err := readState[commsMachineReservation](ctx, s.state, key)
	if err != nil {
		return err
	}
	if current.InviteID != invite.ID || current.PublicKey != invite.Binding.MachineKey {
		return forbidden("invite machine reservation changed")
	}
	if current.Committed {
		return nil
	}
	// Make the binding permanent before the first machine JWT can be issued.
	current.Committed = true
	return writeState(ctx, s.state, key, current, revision)
}

func (s *Service) commsJoinCredentials(ctx context.Context, invite commsInvite, agent Agent) (commsSignedCredentials, error) {
	key := "comms-join-credentials." + invite.ID
	result, _, err := readState[commsSignedCredentials](ctx, s.state, key)
	now := s.clock().UTC()
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		credential, err := signAgentCredential(s.config.Signer, s.config.Account, s.config.Tenant, invite.Name, agent,
			invite.Binding.AgentKey, invite.ClaimedAt, s.config.Domains...)
		if err != nil {
			return result, err
		}
		machine := jwt.NewUserClaims(invite.Binding.MachineKey)
		machine.Name = "csl-adapter-" + invite.Machine + "-provision"
		machine.Sub.Allow = jwt.StringList{s.subject("adapter." + invite.Machine + ".provision")}
		machine.Resp = &jwt.ResponsePermission{MaxMsgs: 1, Expires: 15 * time.Second}
		issuer, err := s.config.Signer.PublicKey()
		if err != nil {
			return result, err
		}
		if issuer != s.config.Account {
			machine.IssuerAccount = s.config.Account
		}
		machineJWT, err := machine.Encode(s.config.Signer)
		if err != nil {
			return result, err
		}
		result = commsSignedCredentials{machineJWT, credential.JWT, credential.IssuedAt, credential.ExpiresAt}
		if _, err := s.writeExpiring(ctx, key, result, 0, invite.ExpiresAt.Sub(now)); err != nil {
			return commsSignedCredentials{}, err
		}
	} else if err != nil {
		return result, err
	}
	for _, mark := range []struct {
		prefix string
		at     time.Time
	}{{"credential_issued.", result.AgentIssuedAt}, {"credential.", result.AgentExpiresAt}} {
		key := mark.prefix + invite.Name + "." + invite.Binding.AgentKey
		current, _, err := readState[time.Time](ctx, s.state, key)
		switch {
		case errors.Is(err, jetstream.ErrKeyNotFound):
			if _, err := s.writeExpiring(ctx, key, mark.at, 0, result.AgentExpiresAt.Sub(now)); err != nil {
				return commsSignedCredentials{}, err
			}
		case err != nil:
			return commsSignedCredentials{}, err
		case !current.Equal(mark.at):
			return commsSignedCredentials{}, forbidden("invite key already belongs to another issuance")
		}
	}
	return result, nil
}

func (s *Service) finishCommsChannels(ctx context.Context, invite commsInvite) error {
	key := "comms-connected." + invite.ID
	_, _, err := readState[bool](ctx, s.state, key)
	complete := err == nil
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	for _, peer := range invite.Channels {
		forward, _, pending, err := s.pairAllowed(ctx, invite.Name, peer)
		if err != nil {
			return err
		}
		reverse, _, reversePending, err := s.pairAllowed(ctx, peer, invite.Name)
		if err != nil {
			return err
		}
		if forward && reverse && !pending && !reversePending {
			continue
		}
		denied, _, err := readState[time.Time](ctx, s.state, pairDenialKey(invite.Name, peer))
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if complete || !denied.Before(invite.CreatedAt) {
			return forbidden("an invited channel is no longer allowed")
		}
		if _, err := s.pairsAs(ctx, "owner", "", invite.Actor, pairRequest{Action: "allow", A: invite.Name, B: peer}); err != nil {
			return err
		}
	}
	if complete {
		return nil
	}
	return writeState(ctx, s.state, key, true, 0)
}
