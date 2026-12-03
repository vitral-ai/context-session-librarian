package control

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go/jetstream"
)

// Errors returned by ActiveIdentity. Callers outside this package (the
// csl-secrets service) map them to their own refusal codes.
var (
	ErrUnknownIdentity = errors.New("identity is not enrolled")
	ErrRevokedIdentity = errors.New("identity is revoked")
)

// AgentNameValid reports whether name has the shape of a CSL subject token.
func AgentNameValid(name string) bool { return agentName.MatchString(name) }

// AgentInboxPrefix is the reply-inbox prefix an enrolled identity may use.
func AgentInboxPrefix(tenant, name string) string { return agentInboxPrefix(tenant, name) }

// ActiveIdentity reads agent.<name> and revoked.<name> from CSL_STATE without
// writing anything. It returns the agent record of an enrolled, unrevoked
// identity, ErrUnknownIdentity or ErrRevokedIdentity, or a read error.
func ActiveIdentity(ctx context.Context, state jetstream.KeyValue, name string) (Agent, error) {
	if !isRegisteredName(name) {
		return Agent{}, ErrUnknownIdentity
	}
	agent, _, err := readState[Agent](ctx, state, "agent."+name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return Agent{}, ErrUnknownIdentity
	}
	if err != nil {
		return Agent{}, err
	}
	revoked, _, err := readState[revocation](ctx, state, "revoked."+name)
	if err == nil && revoked.Blocked {
		return Agent{}, ErrRevokedIdentity
	}
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return Agent{}, err
	}
	return agent, nil
}
