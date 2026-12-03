package secrets

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	control "github.com/vitral-ai/context-session-librarian/nats-control"
	"golang.org/x/crypto/nacl/box"
)

const (
	verb             = "secrets"
	queueGroup       = "csl-secrets"
	maxRequestBytes  = 64 * 1024
	ingestKeyTTL     = 60 * time.Second
	maxIngestKeys    = 64
	requestTimeout   = 15 * time.Second
	defaultAuditTTL  = 90 * 24 * time.Hour
	defaultReindex   = 5 * time.Minute
	defaultInFlight  = 32
	casWriteAttempts = 5
)

// Options configure a Service. Tenant is required.
type Options struct {
	Tenant          string
	OwnerDelegate   string
	PersonIdentity  string
	Logger          *slog.Logger
	Clock           func() time.Time
	Random          io.Reader
	AuditTTL        time.Duration
	ReindexInterval time.Duration
	MaxInFlight     int
	// CodexLoginCollection gates login.codex: mode use on it is needed.
	CodexLoginCollection string
	// ApproverTimeout bounds the wait for the Codex approver (the device
	// code's life).
	ApproverTimeout time.Duration
}

// Service answers csl.<tenant>.ctl.secrets.<caller>.
type Service struct {
	opts    Options
	state   jetstream.KeyValue
	store   jetstream.KeyValue
	grants  grantStore
	vault   Vault
	index   index
	slots   chan struct{}
	mu      sync.Mutex
	ingest  map[string]ingestKey
	reindex chan struct{}
	conn    *nats.Conn
	logins  chan struct{}
}

type ingestKey struct {
	public  [32]byte
	private [32]byte
	expires time.Time
}

// New builds the service. state is CSL_STATE (read only), store is CSL_SECRETS.
func New(state, store jetstream.KeyValue, vault Vault, opts Options) (*Service, error) {
	if !control.AgentNameValid(opts.Tenant) {
		return nil, errors.New("invalid tenant")
	}
	if opts.OwnerDelegate != "" && !control.AgentNameValid(opts.OwnerDelegate) {
		return nil, errors.New("invalid owner delegate")
	}
	if opts.PersonIdentity != "" && (!control.AgentNameValid(opts.PersonIdentity) || opts.PersonIdentity == opts.OwnerDelegate) {
		return nil, errors.New("invalid person identity")
	}
	if state == nil || store == nil || vault == nil {
		return nil, errors.New("state, store and vault are required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.Random == nil {
		opts.Random = rand.Reader
	}
	if opts.AuditTTL <= 0 {
		opts.AuditTTL = defaultAuditTTL
	}
	if opts.ReindexInterval <= 0 {
		opts.ReindexInterval = defaultReindex
	}
	if opts.MaxInFlight <= 0 {
		opts.MaxInFlight = defaultInFlight
	}
	if opts.CodexLoginCollection == "" {
		opts.CodexLoginCollection = "codex-login"
	}
	if opts.ApproverTimeout <= 0 {
		opts.ApproverTimeout = 5 * time.Minute
	}
	return &Service{
		opts: opts, state: state, store: store, grants: grantStore{store}, vault: vault,
		slots: make(chan struct{}, opts.MaxInFlight), ingest: map[string]ingestKey{},
		reindex: make(chan struct{}, 1),
		logins:  make(chan struct{}, maxPendingLogins),
	}, nil
}

// Subject is the wildcard subject the service subscribes.
func (s *Service) Subject() string { return "csl." + s.opts.Tenant + ".ctl." + verb + ".*" }

// DelegatedSubject is the owner delegate's route. Only the delegated
// credential can publish it; the delegate's ordinary agent credential can
// publish only ctl.*.<own-name>, which this six-token subject does not match.
func (s *Service) DelegatedSubject() string {
	return "csl." + s.opts.Tenant + ".ctl." + verb + ".delegated." + s.opts.OwnerDelegate
}

// Subscribe starts answering requests on conn. Replicas share a queue group.
func (s *Service) Subscribe(conn *nats.Conn) ([]*nats.Subscription, error) {
	s.conn = conn
	first, err := conn.QueueSubscribe(s.Subject(), queueGroup, s.handleMsg)
	if err != nil {
		return nil, err
	}
	subscriptions := []*nats.Subscription{first}
	if s.opts.OwnerDelegate != "" {
		delegated, err := conn.QueueSubscribe(s.DelegatedSubject(), queueGroup, s.handleDelegatedMsg)
		if err != nil {
			_ = first.Unsubscribe()
			return nil, err
		}
		subscriptions = append(subscriptions, delegated)
	}
	return subscriptions, nil
}

// Run refreshes the vault index now, then on the interval and on admin.reindex.
func (s *Service) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.opts.ReindexInterval)
	defer ticker.Stop()
	for {
		s.refreshIndex(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-s.reindex:
		}
	}
}

// RefreshIndex loads the vault index once (used at start and in tests).
func (s *Service) RefreshIndex(ctx context.Context) error {
	_, err := s.index.refresh(ctx, s.vault, s.opts.Clock())
	return err
}

func (s *Service) refreshIndex(ctx context.Context) {
	refreshCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	count, err := s.index.refresh(refreshCtx, s.vault, s.opts.Clock())
	if err != nil {
		s.opts.Logger.Error("secrets index refresh failed", "tenant", s.opts.Tenant, "error", err)
		return
	}
	s.opts.Logger.Info("secrets index refreshed", "tenant", s.opts.Tenant, "secrets", count)
}

func (s *Service) handleMsg(msg *nats.Msg) {
	tokens := strings.Split(msg.Subject, ".")
	if len(tokens) != 5 || tokens[3] != verb {
		return
	}
	caller := tokens[4]
	if !control.AgentNameValid(caller) || !strings.HasPrefix(msg.Reply, control.AgentInboxPrefix(s.opts.Tenant, caller)+".") {
		return
	}
	s.dispatch(msg, func(ctx context.Context) any { return s.Handle(ctx, caller, msg.Data) })
}

func (s *Service) handleDelegatedMsg(msg *nats.Msg) {
	if s.opts.OwnerDelegate == "" || msg.Subject != s.DelegatedSubject() ||
		!strings.HasPrefix(msg.Reply, "_INBOX.csl."+s.opts.Tenant+".delegated."+s.opts.OwnerDelegate+".") {
		return
	}
	s.dispatch(msg, func(ctx context.Context) any { return s.HandleDelegated(ctx, msg.Data) })
}

func (s *Service) dispatch(msg *nats.Msg, handle func(context.Context) any) {
	select {
	case s.slots <- struct{}{}:
	default:
		s.respond(msg, refuse(ReasonUnavailable, "service busy, retry"))
		return
	}
	go func() {
		defer func() { <-s.slots }()
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()
		s.respond(msg, handle(ctx))
	}()
}

func (s *Service) respond(msg *nats.Msg, reply any) {
	body, err := json.Marshal(reply)
	if err == nil {
		err = msg.Respond(body)
	}
	if err != nil {
		s.opts.Logger.Error("secrets reply failed", "tenant", s.opts.Tenant, "error", err)
	}
}

// outcome is what one request did, for the audit record and the log.
type outcome struct {
	op, secret, mode, target string
}

// Handle answers one request from an authenticated caller. It returns the
// reply object: a *Refusal or an op-specific reply.
func (s *Service) Handle(ctx context.Context, caller string, body []byte) any {
	return s.handleAs(ctx, caller, false, body)
}

// HandleDelegated answers one request on the owner delegate's route. It may
// only list roles and assignments, reindex, and assign existing roles to
// identities other than the delegate.
func (s *Service) HandleDelegated(ctx context.Context, body []byte) any {
	if s.opts.OwnerDelegate == "" {
		return refuse(ReasonWrongMode, "no owner delegate is configured")
	}
	return s.handleAs(ctx, s.opts.OwnerDelegate, true, body)
}

func (s *Service) handleAs(ctx context.Context, caller string, delegated bool, body []byte) any {
	var request Request
	out := outcome{}
	ctx = context.WithValue(ctx, auditScopeKey{}, &auditScope{caller: caller, out: &out, delegated: delegated})
	auditCaller := caller
	if delegated {
		auditCaller = caller + " for owner"
	}
	reply := s.handle(ctx, caller, body, &request, &out)
	result, reason := "ok", ""
	var refusal *Refusal
	if errors.As(asError(reply), &refusal) {
		result, reason = "refused", refusal.Code
	}
	if err := s.audit(ctx, auditCaller, out, result, reason); err != nil {
		s.opts.Logger.Error("secrets audit write failed", "tenant", s.opts.Tenant, "op", out.op, "error", err)
		if result == "ok" && (out.op == "get" || out.op == "code") {
			// Never hand out a value or code without an audit record. Writes
			// already have their "started" record from intent.
			reply, result, reason = refuse(ReasonUnavailable, "audit unavailable, retry"), "refused", ReasonUnavailable
		}
	}
	s.opts.Logger.Info("secrets request", "tenant", s.opts.Tenant, "caller", auditCaller, "op", out.op,
		"secret", out.secret, "target", out.target, "result", result, "reason", reason)
	return reply
}

func asError(reply any) error {
	if err, ok := reply.(error); ok {
		return err
	}
	return nil
}

func (s *Service) handle(ctx context.Context, caller string, body []byte, request *Request, out *outcome) any {
	if len(body) > maxRequestBytes || json.Unmarshal(body, request) != nil {
		out.op = "invalid"
		return refuse(ReasonBadRequest, "request must be a JSON object under 64 KiB")
	}
	out.op, out.secret = request.Op, request.Secret
	if len(out.op) > 64 {
		out.op = out.op[:64]
	}
	if request.V != ProtocolVersion {
		return refuse(ReasonBadRequest, "unsupported protocol version")
	}
	agent, refusal := s.caller(ctx, caller)
	if refusal != nil {
		return refusal
	}
	if scope, ok := ctx.Value(auditScopeKey{}).(*auditScope); ok {
		scope.registeredAt = agent.RegisteredAt
		scope.noGrants = agent.ForkedFrom != "" || s.isPerson(caller)
	}
	if refusal := s.identityLimits(caller, agent, request.Op); refusal != nil {
		out.mode = ModeAdmin
		return refusal
	}
	now := s.opts.Clock().UTC()
	if s.delegated(ctx) {
		switch request.Op {
		case "admin.assign.add", "admin.assign.remove", "admin.assign.list", "admin.role.list", "admin.reindex":
		default:
			out.mode = ModeAdmin
			return refuse(ReasonWrongMode, "the delegated route only manages assignments")
		}
	}
	switch request.Op {
	case "list":
		return s.list(ctx, caller, now)
	case "get":
		out.mode = ModeUse
		return s.get(ctx, caller, *request, now)
	case "code":
		out.mode = ModeCode
		return s.code(ctx, caller, *request, now)
	case "admin.role.put", "admin.role.delete", "admin.role.list", "admin.reindex":
		out.mode, out.target = ModeAdmin, request.Role
		return s.adminRole(ctx, caller, *request)
	case "admin.assign.add", "admin.assign.remove", "admin.assign.list":
		out.mode, out.target = ModeAdmin, request.Identity
		if request.Role != "" {
			out.target += ":" + request.Role
		}
		return s.adminAssign(ctx, caller, agent, *request, now)
	case "login.codex":
		out.mode, out.secret = ModeUse, s.opts.CodexLoginCollection
		return s.loginCodex(ctx, caller, *request, out, now)
	case "admin.put.key", "admin.put", "admin.rotate", "admin.tag":
		out.mode = ModeAdmin
		return s.ingestOp(ctx, caller, *request, now)
	}
	out.op = "unknown"
	return refuse(ReasonBadRequest, "unknown op")
}

// caller checks the identity on every request: the owner credential, or an
// enrolled identity that is not revoked.
func (s *Service) caller(ctx context.Context, caller string) (control.Agent, *Refusal) {
	if caller == "owner" {
		return control.Agent{}, nil
	}
	agent, err := control.ActiveIdentity(ctx, s.state, caller)
	switch {
	case errors.Is(err, control.ErrUnknownIdentity), errors.Is(err, control.ErrRevokedIdentity):
		return agent, refuse(ReasonRevoked, "identity is not enrolled or is revoked")
	case err != nil:
		s.opts.Logger.Error("secrets state read failed", "tenant", s.opts.Tenant, "error", err)
		return agent, refuse(ReasonUnavailable, "state unavailable, retry")
	}
	return agent, nil
}

// isOwner is the owner credential: the only caller with every admin power.
func isOwner(caller string) bool { return caller == "owner" }

// delegated reports whether the request came on the owner delegate's route.
func (s *Service) delegated(ctx context.Context) bool {
	scope, ok := ctx.Value(auditScopeKey{}).(*auditScope)
	return ok && scope.delegated
}

// isManager is the owner, or the delegate on its delegated route: they may
// list everything and assign existing roles to others. Only the owner defines
// roles, writes outside its own admin collections, or assigns to itself. The
// delegate's ordinary agent credential is a normal agent.
func (s *Service) isManager(ctx context.Context, caller string) bool {
	return isOwner(caller) || s.delegated(ctx)
}

// Identity kinds (spec section 6). Empty means a conversation agent.
const (
	kindRuntime = "runtime"
	kindMachine = "machine"
)

func (s *Service) isPerson(name string) bool {
	return s.opts.PersonIdentity != "" && name == s.opts.PersonIdentity
}

// identityLimits applies the per-kind rules before any op runs:
//   - the person identity only answers person requests (phase D), so it is
//     refused everything today;
//   - runtime and machine identities hold use/code roles but never manage
//     anything: no admin op of any kind.
func (s *Service) identityLimits(caller string, agent control.Agent, op string) *Refusal {
	if s.isPerson(caller) {
		return refuse(ReasonWrongMode, "the person identity only answers person requests")
	}
	if (agent.Kind == kindRuntime || agent.Kind == kindMachine) && strings.HasPrefix(op, "admin.") {
		return refuse(ReasonWrongMode, "%s identities do not manage secrets or assignments", agent.Kind)
	}
	return nil
}

func (s *Service) access(ctx context.Context, caller string, now time.Time) (Access, *Refusal) {
	var registeredAt time.Time
	if scope, ok := ctx.Value(auditScopeKey{}).(*auditScope); ok {
		if scope.noGrants {
			// Forks and the person identity hold no secret roles, whatever is stored.
			return Access{}, nil
		}
		registeredAt = scope.registeredAt
	}
	access, err := s.grants.access(ctx, caller, now, registeredAt)
	if err != nil {
		s.opts.Logger.Error("secrets grant read failed", "tenant", s.opts.Tenant, "error", err)
		return nil, refuse(ReasonUnavailable, "grants unavailable, retry")
	}
	return access, nil
}

func (s *Service) list(ctx context.Context, caller string, now time.Time) any {
	access, refusal := s.access(ctx, caller, now)
	if refusal != nil {
		return refusal
	}
	all, loaded := s.index.all()
	if !loaded {
		return refuse(ReasonUnavailable, "vault index not loaded yet, retry")
	}
	reply := ListReply{V: ProtocolVersion, Secrets: []ListedSecret{}}
	for _, meta := range all {
		modes := access.modesFor(meta.Collections)
		if len(modes) == 0 {
			continue
		}
		var visible []string
		for _, collection := range meta.Collections {
			if len(access[collection]) > 0 {
				visible = append(visible, collection)
			}
		}
		entry := ListedSecret{
			Name: meta.Name, Type: meta.Type, Provider: meta.Provider, Account: meta.Account,
			Step: meta.Step, Usage: meta.Usage, Collections: visible, Modes: modes,
			Rotate: meta.Tags["rotate"],
		}
		if meta.Channel != "" {
			channel := meta.Channel
			entry.Channel = &channel
		}
		reply.Secrets = append(reply.Secrets, entry)
	}
	return reply
}

// lookup finds a secret the request names and checks the caller's grant.
func (s *Service) lookup(ctx context.Context, caller string, request Request, now time.Time, need ...string) (SecretMeta, *[32]byte, *Refusal) {
	pub, err := parsePub(request.Pub)
	if err != nil {
		return SecretMeta{}, nil, err.(*Refusal)
	}
	meta, found, loaded := s.index.lookup(request.Secret)
	if !loaded {
		return meta, nil, refuse(ReasonUnavailable, "vault index not loaded yet, retry")
	}
	if !found {
		if !isOwner(caller) {
			// Do not let callers probe which names exist.
			return meta, nil, refuse(ReasonNotAssigned, "no current assignment grants this secret")
		}
		return meta, nil, refuse(ReasonUnknownSecret, "no such secret")
	}
	access, refusal := s.access(ctx, caller, now)
	if refusal != nil {
		return meta, nil, refusal
	}
	if refusal := access.authorize(meta, need...); refusal != nil {
		return meta, nil, refusal
	}
	return meta, pub, nil
}

func (s *Service) get(ctx context.Context, caller string, request Request, now time.Time) any {
	meta, pub, refusal := s.lookup(ctx, caller, request, now, ModeUse)
	if refusal != nil {
		return refusal
	}
	if meta.Type != TypeStored {
		return refuse(ReasonWrongType, "get serves stored secrets; this one is %s", meta.Type)
	}
	value, err := s.vault.Get(ctx, meta.Name)
	if errors.Is(err, ErrVaultNotFound) {
		return refuse(ReasonUnknownSecret, "no such secret")
	}
	if err != nil {
		s.opts.Logger.Error("secrets vault read failed", "tenant", s.opts.Tenant, "secret", meta.Name, "error", err)
		return refuse(ReasonUnavailable, "vault unavailable, retry")
	}
	return s.sealReply(SealedPlaintext{Secret: meta.Name, Pub: request.Pub, Kind: TypeStored, Value: value}, pub)
}

func (s *Service) code(ctx context.Context, caller string, request Request, now time.Time) any {
	meta, pub, refusal := s.lookup(ctx, caller, request, now, ModeCode, ModeUse)
	if refusal != nil {
		return refusal
	}
	switch meta.Type {
	case TypeTOTP:
	case TypeReceived, TypePerson:
		return refuse(ReasonChannelNotConnected, "the %s channel has no backend yet", meta.Type)
	default:
		return refuse(ReasonWrongType, "code serves totp, received or person secrets; this one is %s", meta.Type)
	}
	value, err := s.vault.Get(ctx, meta.Name)
	if errors.Is(err, ErrVaultNotFound) {
		return refuse(ReasonUnknownSecret, "no such secret")
	}
	if err != nil {
		s.opts.Logger.Error("secrets vault read failed", "tenant", s.opts.Tenant, "secret", meta.Name, "error", err)
		return refuse(ReasonUnavailable, "vault unavailable, retry")
	}
	key, params, err := parseTOTP(value, meta.TOTP)
	if err != nil {
		s.opts.Logger.Error("secrets totp seed unusable", "tenant", s.opts.Tenant, "secret", meta.Name, "error", err)
		return refuse(ReasonUnavailable, "stored seed is unusable; ask the owner to re-enroll it")
	}
	code, expires := totpCode(key, params, now)
	clear(key)
	return s.sealReply(SealedPlaintext{
		Secret: meta.Name, Pub: request.Pub, Kind: TypeTOTP, Value: code,
		ExpiresAt: expires.Format(time.RFC3339),
	}, pub)
}

func (s *Service) sealReply(plaintext SealedPlaintext, pub *[32]byte) any {
	reply, err := seal(s.opts.Random, pub, plaintext)
	if err != nil {
		s.opts.Logger.Error("secrets seal failed", "tenant", s.opts.Tenant, "secret", plaintext.Secret, "error", err)
		return refuse(ReasonUnavailable, "seal failed, retry")
	}
	return reply
}

func (s *Service) adminRole(ctx context.Context, caller string, request Request) any {
	if !s.isManager(ctx, caller) || ((request.Op == "admin.role.put" || request.Op == "admin.role.delete") && !isOwner(caller)) {
		return refuse(ReasonWrongMode, "role definitions need the owner; listing needs the owner or its delegate")
	}
	switch request.Op {
	case "admin.reindex":
		select {
		case s.reindex <- struct{}{}:
		default:
		}
		return OK{V: ProtocolVersion, OK: true}
	case "admin.role.list":
		names, err := s.grants.roleNames(ctx)
		if err != nil {
			return s.unavailable("roles", err)
		}
		roles := map[string]Role{}
		for _, name := range names {
			role, _, err := s.grants.role(ctx, name)
			if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return s.unavailable("roles", err)
			}
			if err == nil {
				roles[name] = role
			}
		}
		return map[string]any{"v": ProtocolVersion, "roles": roles}
	case "admin.role.put":
		role := Role{Grants: request.Grants, CoordinatorAssignable: request.CoordinatorAssignable}
		if err := validateRole(request.Role, role); err != nil {
			return err
		}
		body, _ := json.Marshal(role)
		if refusal := s.intent(ctx); refusal != nil {
			return refusal
		}
		if _, err := s.store.Put(ctx, "role."+request.Role, body); err != nil {
			return s.unavailable("roles", err)
		}
		return OK{V: ProtocolVersion, OK: true}
	case "admin.role.delete":
		if !roleName.MatchString(request.Role) {
			return refuse(ReasonBadRequest, "invalid role name")
		}
		if refusal := s.intent(ctx); refusal != nil {
			return refusal
		}
		if err := s.store.Delete(ctx, "role."+request.Role); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return s.unavailable("roles", err)
		}
		return OK{V: ProtocolVersion, OK: true}
	}
	return refuse(ReasonBadRequest, "unknown op")
}

func (s *Service) unavailable(what string, err error) *Refusal {
	s.opts.Logger.Error("secrets store failed", "tenant", s.opts.Tenant, "what", what, "error", err)
	return refuse(ReasonUnavailable, "%s unavailable, retry", what)
}

// coordinates reports whether caller is a coordinator of identity.
func (s *Service) coordinates(ctx context.Context, caller, identity string) (bool, *Refusal) {
	target, err := control.ActiveIdentity(ctx, s.state, identity)
	if errors.Is(err, control.ErrUnknownIdentity) || errors.Is(err, control.ErrRevokedIdentity) {
		return false, nil
	}
	if err != nil {
		return false, s.unavailable("state", err)
	}
	return slices.Contains(target.Coordinators, caller), nil
}

func (s *Service) adminAssign(ctx context.Context, caller string, _ control.Agent, request Request, now time.Time) any {
	admin := s.isManager(ctx, caller)
	if request.Op == "admin.assign.list" {
		return s.listAssignments(ctx, caller, admin, request.Identity)
	}
	if !control.AgentNameValid(request.Identity) || request.Identity == "owner" {
		return refuse(ReasonBadRequest, "invalid identity")
	}
	if !roleName.MatchString(request.Role) {
		return refuse(ReasonBadRequest, "invalid role name")
	}
	if request.Identity == caller && !isOwner(caller) {
		return refuse(ReasonWrongMode, "a caller never assigns roles to itself")
	}
	if !admin {
		role, _, err := s.grants.role(ctx, request.Role)
		if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && !role.CoordinatorAssignable) {
			return refuse(ReasonWrongMode, "role is not coordinator-assignable")
		}
		if err != nil {
			return s.unavailable("roles", err)
		}
		ok, refusal := s.coordinates(ctx, caller, request.Identity)
		if refusal != nil {
			return refusal
		}
		if !ok {
			return refuse(ReasonWrongMode, "identity is not on the caller's team")
		}
	}
	var until *time.Time
	if request.Op == "admin.assign.add" {
		if s.isPerson(request.Identity) {
			return refuse(ReasonBadRequest, "the person identity holds no secret roles")
		}
		target, err := control.ActiveIdentity(ctx, s.state, request.Identity)
		switch {
		case errors.Is(err, control.ErrUnknownIdentity), errors.Is(err, control.ErrRevokedIdentity):
			// An assignment made before enrollment would be void anyway (created_at < registered_at).
			return refuse(ReasonBadRequest, "identity is not enrolled or is revoked")
		case err != nil:
			return s.unavailable("state", err)
		case target.ForkedFrom != "":
			return refuse(ReasonBadRequest, "forks get no secret roles")
		}
		if _, _, err := s.grants.role(ctx, request.Role); errors.Is(err, jetstream.ErrKeyNotFound) {
			return refuse(ReasonBadRequest, "no such role")
		} else if err != nil {
			return s.unavailable("roles", err)
		}
		if request.Until != "" {
			parsed, err := time.Parse(time.RFC3339, request.Until)
			if err != nil || !parsed.After(now) {
				return refuse(ReasonBadRequest, "until must be a future RFC 3339 time")
			}
			parsed = parsed.UTC()
			until = &parsed
		}
	}
	if refusal := s.intent(ctx); refusal != nil {
		return refusal
	}
	for range casWriteAttempts {
		current, revision, err := s.grants.assignments(ctx, request.Identity)
		if err != nil {
			return s.unavailable("assignments", err)
		}
		next := Assignments{Roles: []Assignment{}}
		for _, assignment := range current.Roles {
			if assignment.Role != request.Role {
				next.Roles = append(next.Roles, assignment)
			}
		}
		if request.Op == "admin.assign.add" {
			next.Roles = append(next.Roles, Assignment{Role: request.Role, Until: until, CreatedAt: now})
		}
		err = s.grants.write(ctx, "assign."+request.Identity, next, revision)
		if err == nil {
			return OK{V: ProtocolVersion, OK: true}
		}
		if !errors.Is(err, jetstream.ErrKeyExists) && !isWrongSequence(err) {
			return s.unavailable("assignments", err)
		}
	}
	return refuse(ReasonUnavailable, "assignments changed concurrently, retry")
}

func isWrongSequence(err error) bool {
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence
}

func (s *Service) listAssignments(ctx context.Context, caller string, admin bool, identity string) any {
	var identities []string
	switch {
	case identity != "":
		if !control.AgentNameValid(identity) {
			return refuse(ReasonBadRequest, "invalid identity")
		}
		if !admin {
			ok, refusal := s.coordinates(ctx, caller, identity)
			if refusal != nil {
				return refusal
			}
			if !ok && identity != caller {
				return refuse(ReasonWrongMode, "identity is not on the caller's team")
			}
		}
		identities = []string{identity}
	case admin:
		names, err := s.grants.assignedIdentities(ctx)
		if err != nil {
			return s.unavailable("assignments", err)
		}
		identities = names
	default:
		return refuse(ReasonWrongMode, "listing every assignment needs the owner or its delegate")
	}
	result := map[string]Assignments{}
	for _, name := range identities {
		assignments, _, err := s.grants.assignments(ctx, name)
		if err != nil {
			return s.unavailable("assignments", err)
		}
		if assignments.Roles == nil {
			assignments.Roles = []Assignment{}
		}
		result[name] = assignments
	}
	return map[string]any{"v": ProtocolVersion, "assignments": result}
}

// adminOn checks that the caller may manage secrets in every collection.
func (s *Service) adminOn(ctx context.Context, caller string, collections []string, now time.Time) *Refusal {
	if isOwner(caller) {
		return nil
	}
	access, refusal := s.access(ctx, caller, now)
	if refusal != nil {
		return refusal
	}
	for _, collection := range collections {
		if !slices.Contains(access[collection], ModeAdmin) {
			return refuse(ReasonWrongMode, "admin mode is needed on every collection of the secret")
		}
	}
	return nil
}

func (s *Service) ingestOp(ctx context.Context, caller string, request Request, now time.Time) any {
	if !secretName.MatchString(request.Secret) {
		return refuse(ReasonBadRequest, "secret names use lowercase letters, digits and dashes")
	}
	existing, found, loaded := s.index.lookup(request.Secret)
	if !loaded {
		return refuse(ReasonUnavailable, "vault index not loaded yet, retry")
	}
	if request.Op == "admin.put" || request.Op == "admin.rotate" {
		// A pending ingest key is single use whatever the outcome.
		defer s.dropIngestKey(caller, request.Secret)
	}
	switch request.Op {
	case "admin.put.key":
		return s.ingestKey(ctx, caller, request.Secret, now)
	case "admin.put":
		if refusal := validateTags(request.Tags); refusal != nil {
			return refusal
		}
		if found {
			return refuse(ReasonBadRequest, "secret exists; use admin.rotate or admin.tag")
		}
		if refusal := s.adminOn(ctx, caller, splitCollections(request.Tags["collections"]), now); refusal != nil {
			return refusal
		}
		return s.write(ctx, caller, request, request.Tags, now)
	case "admin.rotate":
		if !found {
			return refuse(ReasonUnknownSecret, "no such secret")
		}
		if existing.Tags["rotate"] == rotateLocked && !isOwner(caller) {
			return refuse(ReasonWrongMode, "rotation is locked: this credential is shared with another lane; ask the owner")
		}
		if refusal := s.adminOn(ctx, caller, existing.Collections, now); refusal != nil {
			return refusal
		}
		return s.write(ctx, caller, request, existing.Tags, now)
	case "admin.tag":
		if !found {
			return refuse(ReasonUnknownSecret, "no such secret")
		}
		// The request carries only the tags to change; an empty value removes one.
		merged := map[string]string{}
		for key, value := range existing.Tags {
			merged[key] = value
		}
		for key, value := range request.Tags {
			if value == "" {
				delete(merged, key)
			} else {
				merged[key] = value
			}
		}
		// Tags from an earlier vault (e.g. file-encoding) are kept as they are,
		// but a request may only set the supported ones.
		checked := map[string]string{}
		for key, value := range merged {
			if _, changed := request.Tags[key]; allowedTags[key] || changed {
				checked[key] = value
			}
		}
		if refusal := validateTags(checked); refusal != nil {
			return refusal
		}
		if merged["type"] != existing.Type {
			// A totp seed retagged as stored would leave the service through get.
			return refuse(ReasonBadRequest, "type cannot change after put")
		}
		if !slices.Equal(splitCollections(merged["collections"]), existing.Collections) && !isOwner(caller) {
			return refuse(ReasonWrongMode, "only the owner changes a secret's collections")
		}
		if merged["rotate"] != existing.Tags["rotate"] && !isOwner(caller) {
			return refuse(ReasonWrongMode, "only the owner changes the rotation lock")
		}
		if refusal := s.adminOn(ctx, caller, existing.Collections, now); refusal != nil {
			return refusal
		}
		if refusal := s.intent(ctx); refusal != nil {
			return refusal
		}
		if err := s.vault.SetTags(ctx, request.Secret, merged); err != nil {
			return s.unavailable("vault", err)
		}
		s.index.put(request.Secret, merged)
		return OK{V: ProtocolVersion, OK: true}
	}
	return refuse(ReasonBadRequest, "unknown op")
}

func ingestSlot(caller, secret string) string { return caller + "\x00" + secret }

func (s *Service) ingestKey(ctx context.Context, caller, secret string, now time.Time) any {
	if !isOwner(caller) {
		access, refusal := s.access(ctx, caller, now)
		if refusal != nil {
			return refusal
		}
		hasAdmin := false
		for _, modes := range access {
			hasAdmin = hasAdmin || slices.Contains(modes, ModeAdmin)
		}
		if !hasAdmin {
			return refuse(ReasonWrongMode, "ingestion needs admin mode")
		}
	}
	public, private, err := box.GenerateKey(s.opts.Random)
	if err != nil {
		return s.unavailable("key generation", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for slot, key := range s.ingest {
		if !now.Before(key.expires) {
			clear(key.private[:])
			delete(s.ingest, slot)
		}
	}
	if len(s.ingest) >= maxIngestKeys {
		return refuse(ReasonUnavailable, "too many pending ingestions, retry")
	}
	s.ingest[ingestSlot(caller, secret)] = ingestKey{public: *public, private: *private, expires: now.Add(ingestKeyTTL)}
	clear(private[:])
	return IngestKeyReply{V: ProtocolVersion, PubIn: base64.StdEncoding.EncodeToString(public[:]), TTL: int(ingestKeyTTL / time.Second)}
}

// takeIngestKey removes the caller's pending key for the secret: one use only.
func (s *Service) takeIngestKey(caller, secret string, now time.Time) (ingestKey, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := ingestSlot(caller, secret)
	key, ok := s.ingest[slot]
	delete(s.ingest, slot)
	if ok && !now.Before(key.expires) {
		clear(key.private[:])
		return key, false
	}
	return key, ok
}

func (s *Service) dropIngestKey(caller, secret string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key, ok := s.ingest[ingestSlot(caller, secret)]; ok {
		clear(key.private[:])
		delete(s.ingest, ingestSlot(caller, secret))
	}
}

func (s *Service) write(ctx context.Context, caller string, request Request, tags map[string]string, now time.Time) any {
	key, ok := s.takeIngestKey(caller, request.Secret, now)
	defer clear(key.private[:])
	if !ok || base64.StdEncoding.EncodeToString(key.public[:]) != request.PubIn {
		return refuse(ReasonBadRequest, "pub_in is unknown, expired or already used; request a new one")
	}
	sealed, err := base64.StdEncoding.DecodeString(request.SealedIn)
	if err != nil {
		return refuse(ReasonBadRequest, "sealed_in is not base64")
	}
	opened, ok := box.OpenAnonymous(nil, sealed, &key.public, &key.private)
	if !ok {
		return refuse(ReasonBadRequest, "sealed_in does not open with pub_in")
	}
	defer clear(opened)
	var plaintext IngestPlaintext
	if err := json.Unmarshal(opened, &plaintext); err != nil || plaintext.Secret != request.Secret || plaintext.PubIn != request.PubIn {
		return refuse(ReasonBadRequest, "sealed_in is not bound to this secret and pub_in")
	}
	if plaintext.Value == "" {
		return refuse(ReasonBadRequest, "value is empty")
	}
	if tags["type"] == TypeTOTP {
		meta, _ := metaFromTags(request.Secret, tags)
		seed, _, err := parseTOTP(plaintext.Value, meta.TOTP)
		if err != nil {
			return refuse(ReasonBadRequest, "totp value must be a base32 seed or otpauth URI with supported parameters")
		}
		clear(seed)
	}
	if refusal := s.intent(ctx); refusal != nil {
		return refusal
	}
	if err := s.vault.Set(ctx, request.Secret, plaintext.Value, tags); err != nil {
		return s.unavailable("vault", err)
	}
	s.index.put(request.Secret, tags)
	return OK{V: ProtocolVersion, OK: true}
}

func (x *index) put(name string, tags map[string]string) {
	meta, ok := metaFromTags(name, tags)
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.secrets == nil {
		x.secrets = map[string]SecretMeta{}
	}
	if ok {
		x.secrets[name] = meta
	} else {
		delete(x.secrets, name)
	}
}

type auditScopeKey struct{}

type auditScope struct {
	caller       string
	out          *outcome
	registeredAt time.Time
	noGrants     bool
	delegated    bool
}

// intent writes a "started" audit record right before a state change, so no
// write happens without one. It refuses the request if the record fails.
func (s *Service) intent(ctx context.Context) *Refusal {
	scope, ok := ctx.Value(auditScopeKey{}).(*auditScope)
	if !ok {
		return refuse(ReasonUnavailable, "audit unavailable, retry")
	}
	caller := scope.caller
	if scope.delegated {
		caller += " for owner"
	}
	if err := s.audit(ctx, caller, *scope.out, "started", ""); err != nil {
		s.opts.Logger.Error("secrets audit write failed", "tenant", s.opts.Tenant, "op", scope.out.op, "error", err)
		return refuse(ReasonUnavailable, "audit unavailable, retry")
	}
	return nil
}

type auditRecord struct {
	At     time.Time `json:"at"`
	Caller string    `json:"caller"`
	Op     string    `json:"op"`
	Secret string    `json:"secret,omitempty"`
	Mode   string    `json:"mode,omitempty"`
	Target string    `json:"target,omitempty"`
	Result string    `json:"result"`
	Reason string    `json:"reason,omitempty"`
}

// audit writes one record per request. It never holds a value or a code.
func (s *Service) audit(ctx context.Context, caller string, out outcome, result, reason string) error {
	now := s.opts.Clock().UTC()
	secret := out.secret
	if len(secret) > 127 {
		secret = secret[:127]
	}
	record := auditRecord{At: now, Caller: caller, Op: out.op, Secret: secret, Mode: out.mode, Target: out.target, Result: result, Reason: reason}
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	var id [6]byte
	if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
		return err
	}
	key := "audit." + strconv.FormatInt(now.UnixNano(), 10) + "." + hex.EncodeToString(id[:])
	_, err = s.store.Create(ctx, key, body, jetstream.KeyTTL(s.opts.AuditTTL))
	return err
}
