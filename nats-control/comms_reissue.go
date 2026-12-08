package control

import (
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

type commsReissueRequest struct {
	Action     string `json:"action"`
	ID         string `json:"id"`
	Name       string `json:"name"`
	Machine    string `json:"machine"`
	PublicKey  string `json:"public_key"`
	ExpiredJWT string `json:"expired_jwt"`
	Proof      string `json:"proof"`
}

type commsReissueIntent struct {
	Name         string    `json:"name"`
	Machine      string    `json:"machine"`
	OldKey       string    `json:"old_key"`
	NewKey       string    `json:"new_key"`
	Role         string    `json:"role"`
	CLI          string    `json:"cli"`
	RegisteredAt time.Time `json:"registered_at"`
	RebindID     string    `json:"rebind_id"`
	IssuedAt     time.Time `json:"issued_at"`
}

type commsReissueResult struct {
	JWT       string    `json:"jwt"`
	IssuedAt  time.Time `json:"issued_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (s *Service) reissueCommsCredential(ctx context.Context, body []byte) (any, error) {
	return s.reissueCommsCredentialAs(ctx, body, "owner", "")
}

func (s *Service) reissueCommsCredentialAs(ctx context.Context, body []byte, actor, machine string) (any, error) {
	var req commsReissueRequest
	if len(body) > 8192 {
		return nil, invalid("reissue request is too large")
	}
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	if !messageID.MatchString(req.ID) || !isRegisteredName(req.Name) ||
		!machineName.MatchString(req.Machine) || !nkeys.IsValidPublicUserKey(req.PublicKey) {
		return nil, invalid("reissue requires ID, agent, machine and a local public user key")
	}
	agent, _, err := s.controlAgent(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	if !agent.conversational() || agent.Machine != req.Machine || (machine != "" && machine != req.Machine) {
		return nil, forbidden("reissue requires the existing conversational registration")
	}
	if blocked, err := s.rebindBlocksIssuance(ctx, req.Name, agent); err != nil {
		return nil, err
	} else if blocked {
		return nil, forbidden("agent rebind is in progress")
	}
	now := s.clock().UTC().Truncate(time.Second)
	old, err := jwt.DecodeUserClaims(req.ExpiredJWT)
	signer, signerErr := s.config.Signer.PublicKey()
	if signerErr != nil {
		return nil, signerErr
	}
	if err != nil || old.Issuer != signer ||
		(signer == s.config.Account && old.IssuerAccount != "" ||
			signer != s.config.Account && old.IssuerAccount != s.config.Account) ||
		old.Name != req.Name || old.BearerToken || old.Subject == req.PublicKey || !nkeys.IsValidPublicUserKey(old.Subject) ||
		old.Expires <= 0 || old.Expires > now.Unix() || old.IssuedAt < agent.RegisteredAt.Unix() ||
		!slices.Contains(old.Tags, "machine:"+agent.Machine) {
		return nil, forbidden("reissue requires an expired credential for the current registration")
	}
	proof, err := base64.StdEncoding.Strict().DecodeString(req.Proof)
	key, keyErr := nkeys.FromPublicKey(req.PublicKey)
	challenge := strings.Join([]string{"csl-comms-reissue-v1", s.config.Tenant, req.ID, req.Name, req.Machine, old.Subject, req.PublicKey}, "\n")
	if err != nil || keyErr != nil || key.Verify([]byte(challenge), proof) != nil {
		return nil, forbidden("reissue requires proof of the new local key")
	}
	intent := commsReissueIntent{req.Name, req.Machine, old.Subject, req.PublicKey, agent.Role, agent.CLI,
		agent.RegisteredAt, agent.RebindID, now}
	intentKey := "comms-reissue." + req.ID
	prior, _, err := readState[commsReissueIntent](ctx, s.state, intentKey)
	switch {
	case err == nil:
		intent.IssuedAt = prior.IssuedAt
		if intent != prior || !now.Before(intent.IssuedAt.Add(credentialLifetime)) {
			return nil, forbidden("reissue ID unavailable")
		}
	case !errors.Is(err, jetstream.ErrKeyNotFound):
		return nil, err
	default:
		if _, _, err := readState[time.Time](ctx, s.state, "credential_issued."+req.Name+"."+req.PublicKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
			if err != nil {
				return nil, err
			}
			return nil, forbidden("reissue requires a fresh local key")
		}
		if _, err := s.writeExpiring(ctx, intentKey, intent, 0, messageAge); err != nil {
			return nil, err
		}
	}
	reservationKey := "comms-reissue-key." + req.PublicKey
	reservedBy, _, err := readState[string](ctx, s.state, reservationKey)
	switch {
	case errors.Is(err, jetstream.ErrKeyNotFound):
		if _, err := s.writeExpiring(ctx, reservationKey, req.ID, 0, messageAge); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case reservedBy != req.ID:
		return nil, forbidden("reissue key is reserved by a different operation")
	}
	resultKey := "comms-reissue-result." + req.ID
	result, _, err := readState[commsReissueResult](ctx, s.state, resultKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		for _, prefix := range []string{"credential_issued.", "credential."} {
			_, _, markerErr := readState[time.Time](ctx, s.state, prefix+req.Name+"."+req.PublicKey)
			if markerErr == nil {
				return nil, forbidden("reissue result unavailable for an existing issuance")
			}
			if !errors.Is(markerErr, jetstream.ErrKeyNotFound) {
				return nil, markerErr
			}
		}
		cred, err := signAgentCredential(s.config.Signer, s.config.Account, s.config.Tenant,
			req.Name, agent, req.PublicKey, intent.IssuedAt, s.config.Domains...)
		if err != nil {
			return nil, err
		}
		// The key-bound JWT contains no seed. Persist the exact signed claims
		// before either marker so a retry never produces a different IAT/JTI.
		result = commsReissueResult{cred.JWT, cred.IssuedAt, cred.ExpiresAt}
		if _, err := s.writeExpiring(ctx, resultKey, result, 0, result.ExpiresAt.Sub(now)); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if !result.ExpiresAt.Equal(intent.IssuedAt.Add(credentialLifetime)) || !now.Before(result.ExpiresAt) {
		return nil, forbidden("reissue result expired")
	}
	claims, err := jwt.DecodeUserClaims(result.JWT)
	if err != nil {
		return nil, err
	}
	if claims.Subject != req.PublicKey || claims.IssuedAt != result.IssuedAt.Unix() ||
		claims.Expires != result.ExpiresAt.Unix() {
		return nil, errors.New("reissue result does not match its key or issuance metadata")
	}
	ttl := result.ExpiresAt.Sub(now)
	for _, mark := range []struct {
		prefix string
		at     time.Time
	}{{"credential_issued.", result.IssuedAt}, {"credential.", result.ExpiresAt}} {
		key := mark.prefix + req.Name + "." + req.PublicKey
		current, _, err := readState[time.Time](ctx, s.state, key)
		switch {
		case errors.Is(err, jetstream.ErrKeyNotFound):
			if _, err := s.writeExpiring(ctx, key, mark.at, 0, ttl); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		case !current.Equal(mark.at):
			return nil, forbidden("reissue key already belongs to another issuance")
		}
	}
	s.config.Logger.Info("comms credential reissued", "tenant", s.config.Tenant, "actor", actor,
		"operation_id", req.ID, "agent", req.Name, "machine", req.Machine, "expires_at", result.ExpiresAt)
	return struct {
		ID        string    `json:"id"`
		Name      string    `json:"name"`
		Machine   string    `json:"machine"`
		PublicKey string    `json:"public_key"`
		JWT       string    `json:"jwt"`
		ExpiresAt time.Time `json:"expires_at"`
	}{req.ID, req.Name, req.Machine, req.PublicKey, result.JWT, result.ExpiresAt}, nil
}
