package control

import (
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

const credentialLifetime = 24 * time.Hour

var tenantID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
var machineName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type credentials struct {
	JWT       string    `json:"jwt"`
	Seed      string    `json:"seed"`
	ExpiresAt time.Time `json:"expires_at"`
	IssuedAt  time.Time `json:"-"`
}

func agentInboxPrefix(tenant, name string) string {
	return "_INBOX.csl." + tenant + "." + name
}

func isRegisteredName(name string) bool {
	return agentName.MatchString(name) && name != "owner" && name != "csl-control" && name != "csl-ci" && name != "ci-notices" && name != "hub-notifier" && name != "csl-secrets"
}

func validAgent(agent Agent) bool {
	if !machineName.MatchString(agent.Machine) || (agent.ForkedFrom != "" && !isRegisteredName(agent.ForkedFrom)) {
		return false
	}
	switch agent.Kind {
	case "":
		return (agent.Role == "worker" || agent.Role == "orchestrator") && (agent.CLI == "claude" || agent.CLI == "codex")
	case KindRuntime, KindMachine:
		return agent.Role == "worker" && agent.CLI == "none" && agent.Delivery == ""
	}
	return false
}

func issueCredentials(signer nkeys.KeyPair, account, tenant, name string, agent Agent, now time.Time, domains ...string) (credentials, string, error) {
	user, err := nkeys.CreateUser()
	if err != nil {
		return credentials{}, "", err
	}
	defer user.Wipe()
	publicKey, err := user.PublicKey()
	if err != nil {
		return credentials{}, "", err
	}
	seed, err := user.Seed()
	if err != nil {
		return credentials{}, "", err
	}
	defer clear(seed)
	cred, err := signAgentCredential(signer, account, tenant, name, agent, publicKey, now, domains...)
	if err != nil {
		return credentials{}, "", err
	}
	cred.Seed = string(seed)
	return cred, publicKey, nil
}

// signAgentCredential signs the agent's credential for a user key; the seed,
// when there is one, stays with whoever made the key.
func signAgentCredential(signer nkeys.KeyPair, account, tenant, name string, agent Agent, publicKey string, now time.Time, domains ...string) (credentials, error) {
	if signer == nil || !nkeys.IsValidPublicAccountKey(account) || !tenantID.MatchString(tenant) ||
		!isRegisteredName(name) || !validAgent(agent) || !nkeys.IsValidPublicUserKey(publicKey) {
		return credentials{}, errors.New("invalid tenant, signing account, or agent registration")
	}
	signerKey, err := signer.PublicKey()
	if err != nil || !nkeys.IsValidPublicAccountKey(signerKey) {
		return credentials{}, errors.New("invalid account signer")
	}
	root := "csl." + tenant
	consumer := "CSL_MSG.agent-" + name
	wake := root + ".agent." + name + ".wake"
	claims := jwt.NewUserClaims(publicKey)
	claims.Name = name
	if signerKey != account {
		claims.IssuerAccount = account
	}
	claims.Expires = now.Add(credentialLifetime).Unix()
	claims.Tags = jwt.TagList{"role:" + agent.Role, "cli:" + agent.CLI, "machine:" + agent.Machine, "kind:" + agent.kind()}
	if !agent.conversational() {
		// A runtime or machine identity only makes control requests as itself:
		// no send, no mailbox consumer, no wake subject.
		claims.Pub.Allow, claims.Sub.Allow = runtimePermissions(tenant, name)
		return encodeCredential(claims, signer)
	}
	claims.Pub.Allow = jwt.StringList{
		root + ".send." + name,
		root + ".ctl.*." + name,
		"$JS.API.CONSUMER.INFO." + consumer,
		"$JS.API.CONSUMER.MSG.NEXT." + consumer,
		"$JS.ACK." + consumer + ".>",
	}
	for _, domain := range domains {
		if !machineName.MatchString(domain) || strings.Contains(domain, ".") {
			return credentials{}, errors.New("invalid JetStream domain")
		}
		claims.Pub.Allow = append(claims.Pub.Allow,
			"$JS."+domain+".API.CONSUMER.INFO."+consumer,
			"$JS."+domain+".API.CONSUMER.MSG.NEXT."+consumer,
			"$JS.ACK."+domain+".*."+consumer+".>",
		)
	}
	claims.Sub.Allow = jwt.StringList{wake, agentInboxPrefix(tenant, name) + ".>"}
	return encodeCredential(claims, signer)
}

func encodeCredential(claims *jwt.UserClaims, signer nkeys.KeyPair) (credentials, error) {
	token, err := claims.Encode(signer)
	if err != nil {
		return credentials{}, err
	}
	return credentials{JWT: token, ExpiresAt: time.Unix(claims.Expires, 0).UTC(), IssuedAt: time.Unix(claims.IssuedAt, 0).UTC()}, nil
}
