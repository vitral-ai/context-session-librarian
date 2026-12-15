package control

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

const (
	commsInviteTTL       = 30 * time.Minute
	commsInviteRetention = 30 * 24 * time.Hour
)

type commsInvitePlan struct {
	ID            string   `json:"id"`
	Machine       string   `json:"machine"`
	Name          string   `json:"name"`
	CLI           string   `json:"cli"`
	Channels      []string `json:"channels"`
	Coordinator   string   `json:"coordinator,omitempty"`
	ReleaseSHA256 string   `json:"release_sha256"`
}

type commsInviteRequest struct {
	commsInvitePlan
	Action      string `json:"action"`
	TokenSHA256 string `json:"token_sha256"`
	TTLSeconds  *int   `json:"ttl_seconds,omitempty"`
}

type commsJoinBinding struct {
	Session    string `json:"session,omitempty"`
	MachineKey string `json:"machine_key,omitempty"`
	AgentKey   string `json:"agent_key,omitempty"`
}

type commsInvite struct {
	commsInvitePlan
	Actor       string           `json:"actor"`
	TokenSHA256 string           `json:"token_sha256"`
	CreatedAt   time.Time        `json:"created_at"`
	ExpiresAt   time.Time        `json:"expires_at"`
	Binding     commsJoinBinding `json:"binding"`
	ClaimedAt   time.Time        `json:"claimed_at,omitzero"`
}

type commsJoinRequest struct {
	commsJoinBinding
	Action       string `json:"action"`
	Token        string `json:"token"`
	MachineProof string `json:"machine_proof,omitempty"`
	AgentProof   string `json:"agent_proof,omitempty"`
}

type commsInviteReply struct {
	commsInvitePlan
	ExpiresAt time.Time `json:"expires_at"`
	State     string    `json:"state"`
}

func canonicalCommsHex(value string) ([]byte, bool) {
	if len(value) != 2*sha256.Size || value != strings.ToLower(value) {
		return nil, false
	}
	decoded, err := hex.DecodeString(value)
	return decoded, err == nil
}

func (s *Service) createCommsInvite(ctx context.Context, body []byte, actor string) (any, error) {
	if s.config.CommsJoinConn == nil {
		return nil, missing("comms join unavailable")
	}
	var request commsInviteRequest
	if len(body) > 4096 {
		return nil, invalid("invite request is too large")
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	ttl := commsInviteTTL
	if request.TTLSeconds != nil {
		if *request.TTLSeconds < 1 || *request.TTLSeconds > int(time.Hour/time.Second) {
			return nil, invalid("invite TTL must be between 1 and 3600 seconds")
		}
		ttl = time.Duration(*request.TTLSeconds) * time.Second
	}
	if !messageID.MatchString(request.ID) || !provisionMachineName.MatchString(request.Machine) ||
		!isRegisteredName(request.Name) || (request.CLI != "codex" && request.CLI != "claude") ||
		len(request.Channels) == 0 || len(request.Channels) > 32 {
		return nil, invalid("invite requires an ID, literal machine, agent, supported CLI and channels")
	}
	for _, value := range []string{request.TokenSHA256, request.ReleaseSHA256} {
		if _, ok := canonicalCommsHex(value); !ok {
			return nil, invalid("invite requires canonical SHA-256 pins")
		}
	}
	channels := slices.Clone(request.Channels)
	slices.Sort(channels)
	if len(slices.Compact(channels)) != len(request.Channels) {
		return nil, invalid("invite channels must be distinct")
	}
	request.Channels = channels
	now := s.clock().UTC()
	key := "comms-invite." + request.ID
	existing, _, err := readState[commsInvite](ctx, s.state, key)
	if err == nil {
		if existing.Actor != actor || existing.TokenSHA256 != request.TokenSHA256 ||
			existing.Machine != request.Machine || existing.Name != request.Name ||
			existing.CLI != request.CLI || existing.Coordinator != request.Coordinator ||
			existing.ReleaseSHA256 != request.ReleaseSHA256 || !slices.Equal(existing.Channels, request.Channels) ||
			existing.ExpiresAt.Sub(existing.CreatedAt) != ttl || !now.Before(existing.ExpiresAt) {
			return nil, forbidden("invite ID unavailable")
		}
		return existing.reply(), nil
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return nil, err
	}
	if _, _, err = readState[Agent](ctx, s.state, "agent."+request.Name); err == nil {
		return nil, forbidden("invite requires a new agent name")
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	for _, name := range channels {
		if !isRegisteredName(name) || name == request.Name {
			return nil, invalid("invalid invite channel endpoint")
		}
		peer, _, err := s.controlAgent(ctx, name)
		if err != nil {
			return nil, err
		}
		if !peer.conversational() {
			return nil, forbidden("invite channel requires a conversational agent")
		}
	}
	if request.Coordinator != "" {
		if err := s.validateCoordinators(ctx, request.Name, []string{request.Coordinator}); err != nil {
			return nil, err
		}
	}
	invite := commsInvite{commsInvitePlan: request.commsInvitePlan, Actor: actor, TokenSHA256: request.TokenSHA256,
		CreatedAt: now, ExpiresAt: now.Add(ttl)}
	if _, err := s.writeExpiring(ctx, key, invite, 0, commsInviteRetention); err != nil {
		return nil, err
	}
	s.config.Logger.Info("comms invite created", "tenant", s.config.Tenant, "actor", actor,
		"invite_id", invite.ID, "agent", invite.Name, "machine", invite.Machine, "expires_at", invite.ExpiresAt)
	return invite.reply(), nil
}

func (invite commsInvite) reply() commsInviteReply {
	state := "prepared"
	if invite.Binding.Session != "" {
		state = "claimed"
	}
	return commsInviteReply{invite.commsInvitePlan, invite.ExpiresAt, state}
}

func (s *Service) handleCommsJoin(msg *nats.Msg) {
	id := strings.TrimPrefix(msg.Subject, s.subject("comms.join."))
	prefix := "_INBOX." + s.subject("csl-control.comms.join."+id+".")
	if !messageID.MatchString(id) || !strings.HasPrefix(msg.Reply, prefix) || len(msg.Reply) == len(prefix) {
		return
	}
	rpc := controlRPC{caller: "invite", operation: "comms-join", started: time.Now()}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.mu.Lock()
	response, err := s.claimCommsInvite(ctx, id, msg.Data)
	s.mu.Unlock()
	s.respond(msg, rpc, response, err)
}

func (s *Service) claimCommsInvite(ctx context.Context, id string, body []byte) (any, error) {
	var request commsJoinRequest
	if len(body) > 2048 {
		return nil, invalid("join request is too large")
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	token, valid := canonicalCommsHex(request.Token)
	if !valid {
		return nil, forbidden("invite unavailable")
	}
	defer clear(token)
	digest := sha256.Sum256(token)
	key := "comms-invite." + id
	invite, revision, err := readState[commsInvite](ctx, s.state, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, forbidden("invite unavailable")
	}
	if err != nil {
		return nil, err
	}
	want, valid := canonicalCommsHex(invite.TokenSHA256)
	now := s.clock().UTC()
	if !valid || invite.ID != id || subtle.ConstantTimeCompare(want, digest[:]) != 1 || !now.Before(invite.ExpiresAt) {
		return nil, forbidden("invite unavailable")
	}
	switch request.Action {
	case "prepare":
		if request.commsJoinBinding != (commsJoinBinding{}) || request.MachineProof != "" || request.AgentProof != "" {
			return nil, invalid("prepare accepts only the token")
		}
		return invite.reply(), nil
	case "claim":
	default:
		return nil, invalid("unknown join action")
	}
	proof := []byte(strings.Join([]string{"csl-comms-join-v1", id, request.Session, request.MachineKey, request.AgentKey}, "\n"))
	if !messageID.MatchString(request.Session) || request.MachineKey == request.AgentKey ||
		!verifyUserKeyProof(request.MachineKey, request.MachineProof, proof) ||
		!verifyUserKeyProof(request.AgentKey, request.AgentProof, proof) {
		return nil, forbidden("join requires proof of both distinct local keys")
	}
	if invite.Binding.Session != "" {
		if invite.Binding != request.commsJoinBinding {
			return nil, forbidden("invite already claimed")
		}
		if s.config.EnableCommsEnrollment {
			return s.finishCommsJoin(ctx, invite)
		}
		return invite.reply(), nil
	}
	invite.Binding = request.commsJoinBinding
	invite.ClaimedAt = now.Truncate(time.Second)
	if _, err := s.writeExpiring(ctx, key, invite, revision, commsInviteRetention-now.Sub(invite.CreatedAt)); err != nil {
		return nil, err
	}
	s.config.Logger.Info("comms invite claimed", "tenant", s.config.Tenant, "invite_id", id,
		"agent", invite.Name, "machine", invite.Machine)
	if s.config.EnableCommsEnrollment {
		return s.finishCommsJoin(ctx, invite)
	}
	return invite.reply(), nil
}

func verifyUserKeyProof(publicKey, encoded string, message []byte) bool {
	if !nkeys.IsValidPublicUserKey(publicKey) {
		return false
	}
	signature, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return false
	}
	key, err := nkeys.FromPublicKey(publicKey)
	return err == nil && key.Verify(message, signature) == nil
}
