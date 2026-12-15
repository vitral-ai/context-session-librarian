package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

type Config struct {
	Tenant                string
	Account               string
	Signer                nkeys.KeyPair
	Upgrade               string
	Logger                *slog.Logger
	Domains               []string
	RevokeUsers           func(context.Context, []string, time.Time) error
	CreateTenant          func(context.Context, TenantRequest) (TenantInfo, error)
	EraseTenant           string
	MirrorProbe           func(context.Context) (map[string]uint64, error)
	VerifyPairs           func(context.Context, []PairReadback) error
	ProvisionConn         *nats.Conn
	CommsJoinConn         *nats.Conn
	EnableCommsEnrollment bool
	RebindMachines        []string

	// ProvisionIdentityMachines lists existing hosts eligible for listener migration.
	ProvisionIdentityMachines []string

	// UnprovisionedMachines have no machine adapter (today: the laptop).
	// Only for these may the owner delegate issue a credential directly.
	UnprovisionedMachines []string
	OwnerDelegate         string

	DisableDeliveryExpiry bool
	TelemetryPlacement    map[string]string
	EnableOutageLatch     bool
}

type Service struct {
	config Config
	conn   *nats.Conn
	js     jetstream.JetStream
	state  jetstream.KeyValue
	stream jetstream.Stream
	files  jetstream.ObjectStore
	clock  func() time.Time

	// Only the active primary runs control. Serialize its mutations across
	// subscriptions, including administration and the scheduled delivery pass.
	mu                   sync.Mutex
	readSlots            chan struct{}
	fleetSlots           chan struct{}
	lastAccepted         time.Time
	revocationWake       chan struct{}
	revocationHelperMu   sync.Mutex
	credentialNoticeMu   sync.Mutex
	credentialNoticeNext time.Time
	enrollmentMu         sync.Mutex
	hierarchyCache       bool
	hierarchyAnnounced   uint64
	hierarchyGeneration  uint64
	hierarchyRevision    atomic.Uint64
	messageIndex         *messagePairIndex
	leaseClock           func() (leaseStamp, error)
}

func Open(ctx context.Context, conn *nats.Conn, config Config) (*Service, error) {
	if !tenantID.MatchString(config.Tenant) || !nkeys.IsValidPublicAccountKey(config.Account) ||
		config.Signer == nil || config.Upgrade == "" {
		return nil, errors.New("tenant, account, signer and upgrade command are required")
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.OwnerDelegate != "" && !isRegisteredName(config.OwnerDelegate) {
		return nil, errors.New("invalid owner delegate")
	}
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err
	}
	kv, err := js.KeyValue(ctx, "CSL_STATE")
	if err != nil {
		return nil, fmt.Errorf("open CSL_STATE: %w", err)
	}
	stream, err := js.Stream(ctx, "CSL_MSG")
	if err != nil {
		return nil, fmt.Errorf("open CSL_MSG: %w", err)
	}
	files, err := js.ObjectStore(ctx, "CSL_FILES")
	if err != nil {
		return nil, fmt.Errorf("open CSL_FILES: %w", err)
	}
	return &Service{config: config, conn: conn, js: js, state: kv, stream: stream, files: files, clock: time.Now,
		hierarchyCache: canFenceHierarchy(ctx, kv),
		revocationWake: make(chan struct{}, 1), readSlots: make(chan struct{}, 2), fleetSlots: make(chan struct{}, 2), messageIndex: newMessagePairIndex()}, nil
}

type apiError struct {
	Code    string `json:"error"`
	Message string `json:"message"`
}

func (e *apiError) Error() string { return e.Message }

func invalid(message string) error   { return &apiError{"invalid", message} }
func forbidden(message string) error { return &apiError{"forbidden", message} }
func missing(message string) error   { return &apiError{"not_found", message} }

func decode(body []byte, value any) error {
	body = bytes.TrimSpace(body)
	if len(body) == 0 || body[0] != '{' {
		return invalid("request must be a JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return invalid("invalid request JSON")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return invalid("invalid request JSON")
	}
	return nil
}

func (s *Service) acceptanceTime() time.Time {
	now := s.clock().UTC()
	if !now.After(s.lastAccepted) {
		now = s.lastAccepted.Add(time.Nanosecond)
	}
	s.lastAccepted = now
	return now
}

func (s *Service) subject(tail string) string {
	return "csl." + s.config.Tenant + "." + tail
}

const scheduledLockLogThreshold = 100 * time.Millisecond

// lockScheduled attributes long mutex waits and holds in scheduled work.
// Return a deferred unlock so logging never extends the critical section.
func (s *Service) lockScheduled(section string) func() {
	started := time.Now()
	s.mu.Lock()
	acquired := time.Now()
	return func() {
		releasing := time.Now()
		s.mu.Unlock()
		wait, hold := acquired.Sub(started), releasing.Sub(acquired)
		if logger := s.config.Logger; logger != nil && (wait >= scheduledLockLogThreshold || hold >= scheduledLockLogThreshold) {
			logger.Info("slow control scheduled lock", "tenant", s.config.Tenant, "section", section,
				"acquired_at", acquired.UTC(), "releasing_at", releasing.UTC(), "lock_wait", wait, "lock_hold", hold)
		}
	}
}

func (s *Service) Subscribe() ([]*nats.Subscription, error) {
	first, err := s.conn.Subscribe(s.subject("ctl.*.*"), s.handleControl)
	if err != nil {
		return nil, err
	}
	second, err := s.conn.Subscribe(s.subject("send.*"), s.handleSend)
	if err != nil {
		_ = first.Unsubscribe()
		return nil, err
	}
	third, err := s.conn.Subscribe(s.subject("ci.*"), s.handleCI)
	if err != nil {
		_ = first.Unsubscribe()
		_ = second.Unsubscribe()
		return nil, err
	}
	subscriptions := []*nats.Subscription{first, second, third}
	if s.config.OwnerDelegate != "" {
		delegate, err := s.conn.Subscribe(s.subject("delegated."+s.config.OwnerDelegate), s.handleDelegated)
		if err != nil {
			for _, sub := range subscriptions {
				_ = sub.Unsubscribe()
			}
			return nil, err
		}
		subscriptions = append(subscriptions, delegate)
	}
	if join := s.config.CommsJoinConn; join != nil {
		sub, err := join.Subscribe(s.subject("comms.join.*"), s.handleCommsJoin)
		if err == nil {
			subscriptions = append(subscriptions, sub)
			err = join.FlushTimeout(5 * time.Second)
		}
		if err != nil {
			for _, sub := range subscriptions {
				_ = sub.Unsubscribe()
			}
			return nil, err
		}
	}
	if err := s.conn.FlushTimeout(5 * time.Second); err != nil {
		for _, sub := range subscriptions {
			_ = sub.Unsubscribe()
		}
		return nil, err
	}
	return subscriptions, nil
}

// secretsVerb is served by the separate csl-secrets process. nats-control
// subscribes ctl.*.* without a queue group, so it must stay silent on this verb.
const secretsVerb = "secrets"

// A NATS reply inbox does not expose requester cancellation to responders.
// Honor its optional deadline, capped at the server's existing budget.
func controlRequestContext(msg *nats.Msg, budget time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(budget)
	if millis, err := strconv.ParseInt(msg.Header.Get("CSL-Deadline"), 10, 64); err == nil {
		if requested := time.UnixMilli(millis); requested.Before(deadline) {
			deadline = requested
		}
	}
	return context.WithDeadline(context.Background(), deadline)
}

type controlRPC struct {
	caller, operation string
	started           time.Time
	lockWait          time.Duration
	conversationRead  bool
}

func (s *Service) handleControl(msg *nats.Msg) {
	tokens := strings.Split(msg.Subject, ".")
	caller, verb := tokens[4], tokens[3]
	if verb == secretsVerb {
		return
	}
	if !agentName.MatchString(caller) ||
		!strings.HasPrefix(msg.Reply, agentInboxPrefix(s.config.Tenant, caller)+".") {
		return
	}
	rpc := controlRPC{caller: caller, operation: verb, started: time.Now()}
	if (caller != "owner" && (verb == "unread" || verb == "history" || verb == "hierarchy")) ||
		verb == "versions" || verb == "status" {
		slots := s.readSlots
		if verb == "status" || verb == "versions" || verb == "hierarchy" {
			slots = s.fleetSlots
		}
		select {
		case slots <- struct{}{}:
			go func() {
				defer func() { <-slots }()
				s.handleConversationRead(msg, rpc)
			}()
		default:
			s.respond(msg, rpc, nil, &apiError{"busy", "conversation reads are busy"})
		}
		return
	}
	timeout := 10 * time.Second
	if caller == "owner" && verb == "admin" {
		var request struct {
			Action string `json:"action"`
		}
		if json.Unmarshal(msg.Data, &request) == nil {
			if request.Action == "status" {
				select {
				case s.fleetSlots <- struct{}{}:
					go func() {
						defer func() { <-s.fleetSlots }()
						ctx, cancel := controlRequestContext(msg, 10*time.Second)
						defer cancel()
						result, err := s.adminAs(ctx, msg.Data, "owner")
						s.respond(msg, rpc, result, err)
					}()
				default:
					s.respond(msg, rpc, nil, &apiError{"busy", "fleet reads are busy"})
				}
				return
			}
			if isInspection(request.Action) {
				go func() {
					ctx, cancel := controlRequestContext(msg, 45*time.Second)
					defer cancel()
					result, err := s.runInspection(ctx, request.Action, msg.Data)
					s.respond(msg, rpc, result, err)
				}()
				return
			}
			if request.Action == "onboard" || request.Action == "offboard" || request.Action == "rebind" || request.Action == "fork" {
				// Delivery receipts must keep flowing while an owner enrollment waits.
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
					defer cancel()
					result, err := s.runEnrollment(ctx, request.Action, msg.Data, "owner")
					s.config.Logger.Info("control enrollment", "tenant", s.config.Tenant,
						"action", request.Action, "state", result.State, "step", result.Step)
					s.respond(msg, rpc, result, err)
				}()
				return
			}
			if request.Action == "erase-tenant" && s.config.EraseTenant == s.config.Tenant {
				timeout = 2 * time.Minute
			}
		}
	}
	ctx, cancel := controlRequestContext(msg, timeout)
	defer cancel()
	locked := time.Now()
	s.mu.Lock()
	rpc.lockWait = time.Since(locked)
	var response any
	err := ctx.Err()
	if err == nil {
		response, err = s.control(ctx, caller, verb, msg.Data)
	}
	s.mu.Unlock()
	s.respond(msg, rpc, response, err)
}

func (s *Service) handleConversationRead(msg *nats.Msg, rpc controlRPC) {
	caller, verb := rpc.caller, rpc.operation
	rpc.conversationRead = true
	budget := 10 * time.Second
	if verb == "unread" {
		budget = time.Second
	}
	ctx, cancel := controlRequestContext(msg, budget)
	defer cancel()
	if caller == "owner" {
		response, err := s.fleet(ctx, verb, msg.Data)
		s.respond(msg, rpc, response, err)
		return
	}
	authorize := func() (Agent, error) {
		agent, _, err := s.controlAgent(ctx, caller)
		if err == nil && !agent.conversational() {
			err = forbidden(agent.kind() + " identities cannot use ctl." + verb)
		}
		if err == nil && verb == "status" && agent.Role != "orchestrator" {
			err = forbidden("status requires the orchestrator role")
		}
		return agent, err
	}
	agent, err := authorize()
	if err != nil {
		s.respond(msg, rpc, nil, err)
		return
	}
	var response any
	var hierarchy preparedHierarchy
	var knownHierarchy uint64
	var hierarchyQuery hierarchyRequest
	switch verb {
	case "unread":
		response, err = s.unread(ctx, caller, msg.Data)
	case "history":
		response, err = s.history(ctx, caller, msg.Data)
	case "status", "versions":
		response, err = s.fleet(ctx, verb, msg.Data)
	case "hierarchy":
		hierarchyQuery, err = parseHierarchyRequest(msg.Data)
		if err == nil {
			knownHierarchy = s.unchangedHierarchy(hierarchyQuery)
			if knownHierarchy == 0 {
				hierarchy, err = s.prepareHierarchy(ctx)
			}
		}
	}
	if err != nil {
		s.respond(msg, rpc, nil, err)
		return
	}
	// The scans run concurrently with delivery. Serialize only the final
	// authorization and reply with revocation and identity replacement.
	locked := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	rpc.lockWait = time.Since(locked)
	current, err := authorize()
	if err == nil && (!current.RegisteredAt.Equal(agent.RegisteredAt) ||
		current.RebindID != agent.RebindID) {
		err = forbidden("agent identity changed during read")
	}
	if err == nil && verb == "hierarchy" {
		var markdown string
		var revision uint64
		switch {
		case knownHierarchy != 0 && knownHierarchy == s.hierarchyRevision.Load():
			revision = knownHierarchy
		case knownHierarchy != 0:
			markdown, revision, err = s.currentHierarchy(ctx)
		default:
			markdown, revision, err = s.commitHierarchy(ctx, hierarchy)
		}
		if err == nil {
			response, err = s.hierarchyResponse(hierarchyQuery, markdown, revision)
		}
	}
	s.respond(msg, rpc, response, err)
}

func (rpc controlRPC) action(body []byte) string {
	// The operation comes from the authenticated route. For multiplexed
	// requests, log only a bounded action token, never the request body.
	switch rpc.operation {
	case "admin", "delegated", "channels", "settle", "pairs", "watch", "onboard",
		"settings":
		var request struct{ Action string }
		if json.Unmarshal(body, &request) == nil && agentName.MatchString(request.Action) {
			return request.Action
		}
	}
	return rpc.operation
}

func (s *Service) respond(msg *nats.Msg, rpc controlRPC, response any, err error) {
	elapsed := time.Since(rpc.started)
	fields := func() []any {
		return []any{"tenant", s.config.Tenant, "operation", rpc.operation,
			"caller", rpc.caller, "action", rpc.action(msg.Data), "elapsed", elapsed}
	}
	if elapsed >= time.Second {
		label := "slow control request"
		if rpc.conversationRead {
			label = "slow conversation read"
		}
		s.config.Logger.Info(label, append(fields(), "lock_wait", rpc.lockWait)...)
	}
	if err != nil {
		var rejection *apiError
		if errors.As(err, &rejection) {
			s.config.Logger.Info("control operation rejected", append(fields(), "code", rejection.Code)...)
		} else {
			s.config.Logger.Error("control operation failed", append(fields(), "error", err)...)
			rejection = &apiError{"invalid", "control operation unavailable"}
		}
		response = rejection
	} else if result, ok := response.(enrollmentResult); ok && (result.State == "failed" || result.State == "aborted") {
		s.config.Logger.Info("control enrollment rejected", append(fields(), "state", result.State, "step", result.Step)...)
	}
	body, err := json.Marshal(response)
	if err == nil {
		err = msg.Respond(body)
	}
	if err != nil {
		s.config.Logger.Error("control response failed", append(fields(), "error", err)...)
	}
}

func (s *Service) control(ctx context.Context, caller, verb string, body []byte) (any, error) {
	if verb == "admin" {
		if caller != "owner" {
			return nil, forbidden("owner credentials are required")
		}
		return s.admin(ctx, body)
	}
	if caller == "owner" {
		switch verb {
		case "status", "versions":
			return s.fleet(ctx, verb, body)
		case "fetch", "file-acl":
			return s.file(ctx, caller, verb, body)
		}
		return nil, forbidden("owner must use ctl.admin.owner")
	}
	agent, revision, err := s.controlAgent(ctx, caller)
	if err != nil {
		return nil, err
	}
	if !agent.conversational() {
		// Runtime identities make no csl-control requests (their credential is
		// the exchange's one hour, never renewed). A machine identity may only
		// renew its own credential.
		if agent.Kind != KindMachine || verb != "renew" {
			return nil, forbidden(agent.kind() + " identities cannot use ctl." + verb)
		}
		// The standard client renewal (csl_nats_renewal) sends client_version.
		var renewal struct {
			PublicKey     string `json:"public_key,omitempty"`
			ClientVersion string `json:"client_version,omitempty"`
		}
		if err := decode(body, &renewal); err != nil {
			return nil, err
		}
		if renewal.PublicKey != "" {
			if !nkeys.IsValidPublicUserKey(renewal.PublicKey) {
				return nil, invalid("public_key must be a user key")
			}
			return s.issueForKey(ctx, caller, agent, renewal.PublicKey)
		}
		return s.issue(ctx, caller, agent)
	}
	switch verb {
	case "hierarchy":
		return s.hierarchy(ctx, body)
	case "history":
		return s.history(ctx, caller, body)
	case "delivery_status":
		return s.deliveryStatus(ctx, caller, body)
	case "enrollment_witness":
		return s.enrollmentWitness(ctx, caller, body)
	case "onboard":
		return s.requestEnrollment(ctx, caller, agent, body)
	case "move":
		return s.requestMove(ctx, caller, agent, body)
	case "move_retention":
		return s.moveRetention(ctx, caller, agent, body)
	case "channels":
		return s.channels(ctx, caller, agent.Role, body)
	case "settle":
		return s.settleRPC(ctx, caller, agent.Role, body)
	case "pairs":
		var request pairRequest
		if err := decode(body, &request); err != nil {
			return nil, err
		}
		return s.pairs(ctx, caller, agent.Role, request)
	case "watch":
		return s.watch(ctx, caller, agent, body)
	case "latest":
		return s.latest(ctx, caller, body)
	case "unread":
		return s.unread(ctx, caller, body)
	case "receipt":
		return s.receipt(ctx, caller, body)
	case "turn":
		return s.recordTurn(ctx, caller, body, agent, revision)
	case "expect":
		return s.expectWorker(ctx, caller, body, agent)
	case "check":
		return s.check(ctx, caller, agent, body)
	case "check_result":
		return s.checkResult(ctx, caller, body)
	case "native_window":
		return s.reportNativeWindow(ctx, caller, agent, body)
	case "put", "fetch", "file-acl":
		return s.file(ctx, caller, verb, body)
	case "hello", "renew":
		return s.clientVersion(ctx, caller, verb, body, agent, revision)
	case "ensure_consumer":
		if err := decode(body, &struct{}{}); err != nil {
			return nil, err
		}
		if err := s.ensureConsumer(ctx, caller); err != nil {
			return nil, err
		}
		return struct{}{}, nil
	case "status", "versions":
		if verb == "status" && agent.Role != "orchestrator" {
			return nil, forbidden("status requires the orchestrator role")
		}
		return s.fleet(ctx, verb, body)
	case "set-reviewer":
		return s.setReviewer(ctx, caller, agent, body)
	case "settings":
		return s.deliverySettings(ctx, caller, body)
	case "close":
		var request struct {
			With string `json:"with"`
		}
		if err := decode(body, &request); err != nil {
			return nil, err
		}
		key, err := pairKey(caller, request.With)
		if err != nil {
			return nil, invalid(err.Error())
		}
		session, revision, err := readState[PairSession](ctx, s.state, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, missing("pair session does not exist")
		}
		if err != nil {
			return nil, err
		}
		session.Closed = true
		if err := writeState(ctx, s.state, key, session, revision); err != nil {
			return nil, err
		}
		return session, nil
	case "complete":
		return s.complete(ctx, caller, body, agent, revision)
	default:
		return nil, missing("unknown control operation")
	}
}

func (s *Service) controlAgent(ctx context.Context, caller string) (Agent, uint64, error) {
	if err := s.activeAgent(ctx, caller); err != nil {
		return Agent{}, 0, err
	}
	agent, revision, err := readState[Agent](ctx, s.state, "agent."+caller)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		err = missing("unknown agent")
	}
	return agent, revision, err
}

func (s *Service) clientVersion(ctx context.Context, name, verb string, body []byte, agent Agent, revision uint64) (any, error) {
	var request struct {
		ClientVersion string `json:"client_version"`
		Status        string `json:"status,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if request.Status != "" && request.Status != "idle" && request.Status != "working" {
		return nil, invalid("status must be idle or working")
	}
	warn, err := s.checkVersion(ctx, name, "", request.ClientVersion)
	if err != nil {
		return nil, err
	}
	agent.ClientVersion, agent.LastSeen = request.ClientVersion, s.clock().UTC()
	if request.Status != "" {
		agent.Status = request.Status
	}
	if err := writeState(ctx, s.state, "agent."+name, agent, revision); err != nil {
		return nil, err
	}
	if warn {
		if err := s.warnClient(ctx, name, s.clock().UTC()); err != nil {
			return nil, err
		}
	}
	if verb == "renew" {
		return s.issue(ctx, name, agent)
	}
	return struct {
		ClientVersion   string `json:"client_version"`
		Status          string `json:"status"`
		OrderedComplete bool   `json:"ordered_complete"`
		MessageKinds    bool   `json:"message_kinds"`
		TurnCompletion  bool   `json:"turn_completion_v1"`
		NativeWindow    bool   `json:"native_window_v1"`
		CommsChannels   bool   `json:"comms_channels_v1"`
		CommsSettle     bool   `json:"comms_settle_v1"`
		ChannelRequests bool   `json:"comms_channel_requests_v1"`
	}{request.ClientVersion, agent.Status, true, true, true, true, true, true, true}, nil
}

func (s *Service) checkVersion(ctx context.Context, caller, target, client string) (bool, error) {
	policy, _, err := readState[VersionPolicy](ctx, s.state, "policy.versions")
	if err != nil {
		return false, err
	}
	if !strings.Contains(client, "+") {
		return false, invalid("client_version must include the build identity")
	}
	outdated, warn, err := policy.check(client)
	if err != nil {
		return false, invalid(err.Error())
	}
	if outdated {
		s.notice(ctx, "Outdated client", caller, target)
		return false, &apiError{"outdated_client", "Upgrade with: " + s.config.Upgrade}
	}
	return warn, nil
}

type agentStatus struct {
	Name string `json:"name"`
	Agent
	OpenSessions  []string `json:"open_sessions"`
	PendingUrgent int      `json:"pending_urgent"`
}

func (s *Service) fleet(ctx context.Context, verb string, body []byte) (_ any, failure error) {
	if err := decode(body, &struct{}{}); err != nil {
		return nil, err
	}
	var rosterTime, sessionsTime time.Duration
	started := time.Now()
	phase := "roster"
	if verb == "status" {
		defer func() {
			s.config.Logger.Info("control fleet status", "tenant", s.config.Tenant,
				"phase", phase, "roster_elapsed", rosterTime, "sessions_elapsed", sessionsTime,
				"elapsed", time.Since(started), "success", failure == nil)
			if errors.Is(failure, context.DeadlineExceeded) {
				failure = &apiError{"busy", "fleet status timed out; retry"}
			}
		}()
	}
	roster, err := s.hierarchyRoster(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(roster))
	for name, agent := range roster {
		if isRegisteredName(name) && agent.conversational() {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	agents := make([]agentStatus, 0, len(names))
	byName := make(map[string]int, len(names))
	for _, name := range names {
		byName[name] = len(agents)
		agents = append(agents, agentStatus{Name: name, Agent: roster[name], OpenSessions: []string{}})
	}
	if verb == "versions" {
		policy, _, err := readState[VersionPolicy](ctx, s.state, "policy.versions")
		return struct {
			Agents          []agentStatus `json:"agents"`
			Policy          VersionPolicy `json:"policy"`
			CommsChannels   bool          `json:"comms_channels_v1"`
			ChannelRequests bool          `json:"comms_channel_requests_v1"`
		}{agents, policy, true, true}, err
	}
	rosterTime = time.Since(started)
	phase = "pair_sessions"
	sessionsStarted := time.Now()
	now := s.clock()
	err = s.visitSnapshot(ctx, "session.*.*", func(entry jetstream.KeyValueEntry) error {
		var session PairSession
		if err := json.Unmarshal(entry.Value(), &session); err != nil {
			return err
		}
		if !session.isOpen(now) {
			return nil
		}
		names := strings.Split(entry.Key(), ".")
		if i, exists := byName[names[1]]; exists {
			agents[i].OpenSessions = append(agents[i].OpenSessions, names[2])
		}
		if i, exists := byName[names[2]]; exists && names[1] != names[2] {
			agents[i].OpenSessions = append(agents[i].OpenSessions, names[1])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i := range agents {
		slices.Sort(agents[i].OpenSessions)
	}
	sessionsTime = time.Since(sessionsStarted)
	phase = "pending_urgent"
	pending, err := s.pendingUrgent(ctx)
	if err != nil {
		return nil, err
	}
	for i := range agents {
		agents[i].PendingUrgent = pending[agents[i].Name]
	}
	phase = "completed"
	return struct {
		Agents                []agentStatus `json:"agents"`
		DeliveryExpiryEnabled bool          `json:"delivery_expiry_enabled"`
	}{agents, !s.config.DisableDeliveryExpiry}, nil
}
