package control

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

// runtimeCredentialLifetime is the life of an exchange-issued runtime credential; it is not renewed.
const runtimeCredentialLifetime = time.Hour

// AuthCalloutSubject is where the server sends authorization requests.
const AuthCalloutSubject = "$SYS.REQ.USER.AUTH"

// RuntimeBinding names the one GitHub workflow that may act as a runtime
// identity: stored at runtime.binding.<name>, set by the owner.
type RuntimeBinding struct {
	Repository     string `json:"repository"`
	Environment    string `json:"environment"`
	JobWorkflowRef string `json:"job_workflow_ref"`
	Audience       string `json:"audience"`
	// RepositoryID and RepositoryOwnerID pin the numeric GitHub ids, so a
	// renamed or re-created repository with the same name does not match.
	RepositoryID      string `json:"repository_id,omitempty"`
	RepositoryOwnerID string `json:"repository_owner_id,omitempty"`
}

func (b RuntimeBinding) valid() bool {
	return b.Repository != "" && strings.Count(b.Repository, "/") == 1 && b.Environment != "" &&
		strings.HasPrefix(b.JobWorkflowRef, b.Repository+"/") && strings.Contains(b.JobWorkflowRef, "@") &&
		b.Audience != ""
}

func (b RuntimeBinding) matches(claims githubClaims) bool {
	return claims.Repository == b.Repository && claims.Environment == b.Environment &&
		claims.JobWorkflowRef == b.JobWorkflowRef &&
		(b.RepositoryID == "" || claims.RepositoryID == b.RepositoryID) &&
		(b.RepositoryOwnerID == "" || claims.OwnerID == b.RepositoryOwnerID)
}

// replayGuard remembers exchanged token ids until they expire, so one OIDC
// token yields at most one credential on this control instance.
type replayGuard struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

func (g *replayGuard) first(id string, expires, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.seen == nil {
		g.seen = map[string]time.Time{}
	}
	for seen, until := range g.seen {
		if now.After(until) {
			delete(g.seen, seen)
		}
	}
	if _, used := g.seen[id]; used {
		return false
	}
	g.seen[id] = expires.Add(oidcSkew)
	return true
}

// CalloutConfig enables the OIDC exchange over NATS auth callout.
type CalloutConfig struct {
	// Conn is the callout service user's connection in the AUTH account.
	Conn *nats.Conn
	// Issuer signs authorization responses: the AUTH account key or its signing key.
	Issuer nkeys.KeyPair
	// IssuerAccount is the AUTH account public key when Issuer is a signing key.
	IssuerAccount string
	Verifier      *OIDCVerifier
	replays       *replayGuard
}

// runtimeBinding sets or deletes runtime.binding.<name> for a registered runtime identity.
func (s *Service) runtimeBinding(ctx context.Context, request adminRequest) (any, error) {
	if !isRegisteredName(request.Name) {
		return nil, invalid("invalid runtime name")
	}
	key := "runtime.binding." + request.Name
	if request.Binding == nil {
		if err := s.state.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, err
		}
		return map[string]any{"name": request.Name, "binding": nil}, nil
	}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("unknown runtime identity")
	}
	if err != nil {
		return nil, err
	}
	if agent.Kind != KindRuntime {
		return nil, invalid("only a runtime identity takes a workflow binding")
	}
	if !request.Binding.valid() {
		return nil, invalid("binding needs repository owner/name, environment, job_workflow_ref in that repository, and audience")
	}
	_, revision, err := readState[RuntimeBinding](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if err := writeState(ctx, s.state, key, *request.Binding, revision); err != nil {
		return nil, err
	}
	return map[string]any{"name": request.Name, "binding": request.Binding}, nil
}

// SubscribeCallout answers authorization requests for the AUTH account.
func (s *Service) SubscribeCallout(config CalloutConfig) (*nats.Subscription, error) {
	if config.Conn == nil || config.Issuer == nil || config.Verifier == nil {
		return nil, errors.New("auth callout needs a connection, an issuer and a verifier")
	}
	config.replays = &replayGuard{}
	return config.Conn.Subscribe(AuthCalloutSubject, func(msg *nats.Msg) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		response, err := s.authorize(ctx, config, msg.Data)
		if err != nil {
			s.config.Logger.Warn("auth callout request dropped", "error", err)
			return
		}
		_ = msg.Respond(response)
	})
}

// authorize turns one authorization request into a signed response: a
// one-hour runtime credential, or a refusal. The connect token is
// "<runtime name>:<GitHub OIDC token>"; the token is never logged.
func (s *Service) authorize(ctx context.Context, config CalloutConfig, body []byte) ([]byte, error) {
	request, err := jwt.DecodeAuthorizationRequestClaims(string(body))
	if err != nil {
		return nil, err
	}
	if !nkeys.IsValidPublicServerKey(request.Issuer) || !nkeys.IsValidPublicUserKey(request.UserNkey) || request.Server.ID == "" {
		return nil, errors.New("authorization request is not from a server or names no user")
	}
	if config.replays == nil {
		config.replays = &replayGuard{}
	}
	response := jwt.NewAuthorizationResponseClaims(request.UserNkey)
	response.Audience = request.Server.ID
	if config.IssuerAccount != "" {
		response.IssuerAccount = config.IssuerAccount
	}
	name, user, err := s.exchange(ctx, config, request)
	if err != nil {
		response.Error = "not authorized"
	} else {
		response.Jwt = user
	}
	s.config.Logger.Info("runtime credential exchange", "tenant", s.config.Tenant, "runtime", name,
		"client", request.ClientInformation.Host, "success", err == nil, "reason", errorText(err), "at", s.clock().UTC())
	token, encodeErr := response.Encode(config.Issuer)
	if encodeErr != nil {
		return nil, encodeErr
	}
	return []byte(token), nil
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Service) exchange(ctx context.Context, config CalloutConfig, request *jwt.AuthorizationRequestClaims) (string, string, error) {
	name, token, found := strings.Cut(request.ConnectOptions.Token, ":")
	if !found || !isRegisteredName(name) || token == "" {
		return "", "", errors.New("connect token is not <runtime>:<oidc token>")
	}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+name)
	if err != nil {
		return name, "", errors.New("unknown runtime identity")
	}
	if agent.Kind != KindRuntime || !validAgent(agent) {
		return name, "", errors.New("not a runtime identity")
	}
	if err := s.activeAgent(ctx, name); err != nil {
		return name, "", errors.New("runtime identity is revoked")
	}
	binding, _, err := readState[RuntimeBinding](ctx, s.state, "runtime.binding."+name)
	if err != nil {
		return name, "", errors.New("runtime identity has no workflow binding")
	}
	claims, err := config.Verifier.Verify(ctx, token, binding.Audience)
	if err != nil {
		return name, "", err
	}
	if !binding.matches(claims) {
		return name, "", errors.New("workflow does not match the binding")
	}
	if claims.ID == "" || !config.replays.first(claims.ID, time.Unix(claims.Expires, 0), s.clock()) {
		return name, "", errors.New("token id missing or already exchanged")
	}
	user, err := runtimeUserJWT(s.config.Signer, s.config.Account, s.config.Tenant, name, agent, request.UserNkey, s.clock())
	return name, user, err
}

// runtimeUserJWT signs a credential for the client's own key (no seed leaves
// the client): the runtime permissions of issueCredentials, for one hour, in
// the tenant account.
func runtimeUserJWT(signer nkeys.KeyPair, account, tenant, name string, agent Agent, userKey string, now time.Time) (string, error) {
	if signer == nil || agent.Kind != KindRuntime || !validAgent(agent) || !nkeys.IsValidPublicUserKey(userKey) {
		return "", errors.New("invalid runtime credential request")
	}
	signerKey, err := signer.PublicKey()
	if err != nil {
		return "", err
	}
	claims := jwt.NewUserClaims(userKey)
	claims.Name = name
	claims.Audience = account
	if signerKey != account {
		claims.IssuerAccount = account
	}
	claims.Expires = now.Add(runtimeCredentialLifetime).Unix()
	claims.Tags = jwt.TagList{"role:" + agent.Role, "cli:" + agent.CLI, "machine:" + agent.Machine, "kind:" + agent.kind()}
	claims.Pub.Allow, claims.Sub.Allow = runtimePermissions(tenant, name)
	return claims.Encode(signer)
}

// runtimePermissions: control requests as itself and its own reply inbox.
func runtimePermissions(tenant, name string) (jwt.StringList, jwt.StringList) {
	return jwt.StringList{"csl." + tenant + ".ctl.*." + name}, jwt.StringList{agentInboxPrefix(tenant, name) + ".>"}
}
