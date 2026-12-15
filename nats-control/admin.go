package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

type adminRequest struct {
	Delegations *hierarchyPolicy `json:"delegations,omitempty"`

	Coordinators *[]string      `json:"coordinators,omitempty"`
	PairAction   string         `json:"pair_action,omitempty"`
	A            string         `json:"a,omitempty"`
	B            string         `json:"b,omitempty"`
	Pending      bool           `json:"pending,omitempty"`
	History      *hubHistoryRow `json:"history,omitempty"`
	ID           string         `json:"id,omitempty"`
	FromMachine  string         `json:"from_machine,omitempty"`
	Thread       string         `json:"thread,omitempty"`
	Transcript   string         `json:"transcript,omitempty"`
	Mode         string         `json:"mode,omitempty"`
	Until        time.Time      `json:"until,omitzero"`
	Force        bool           `json:"force,omitempty"`
	Offset       int64          `json:"offset,omitempty"`
	Allowed      []string       `json:"allowed,omitempty"`
	From         string         `json:"from,omitempty"`
	To           string         `json:"to,omitempty"`
	Action       string         `json:"action"`
	Tenant       string         `json:"tenant,omitempty"`
	After        string         `json:"after,omitempty"`
	NoticesTo    string         `json:"notices_to,omitempty"`
	Name         string         `json:"name,omitempty"`
	Machine      string         `json:"machine,omitempty"`
	CLI          string         `json:"cli,omitempty"`
	Role         string         `json:"role,omitempty"`
	Kind         string         `json:"kind,omitempty"`
	// PublicKey: a machine identity's own user key; register then returns only a JWT.
	PublicKey string          `json:"public_key,omitempty"`
	Binding   *RuntimeBinding `json:"binding,omitempty"`
	// forkedFrom is set only by fork and the delegated issue of a fork, never from the wire.
	forkedFrom    string
	Delivery      string `json:"delivery,omitempty"`
	Minimum       string `json:"minimum,omitempty"`
	Recommended   string `json:"recommended,omitempty"`
	Retention     int    `json:"retention,omitempty"`
	UrgentCap     int    `json:"urgent_cap,omitempty"`
	StorageBytes  int64  `json:"storage_bytes,omitempty"`
	FileBytes     int64  `json:"file_bytes,omitempty"`
	RatePerMinute int    `json:"rate_per_minute,omitempty"`
	Confirm       string `json:"confirm,omitempty"`
}

func (s *Service) admin(ctx context.Context, body []byte) (response any, err error) {
	var header struct{ Action string }
	if json.Unmarshal(body, &header) == nil {
		switch header.Action {
		case "comms-invite":
			return s.createCommsInvite(ctx, body, "owner")
		case "comms-reissue":
			return s.reissueCommsCredential(ctx, body)
		case "comms-channels":
			return s.channels(ctx, "owner", "", body)
		case "comms-settle":
			return s.settleRPC(ctx, "owner", "", body)
		case "machine-provision-issue":
			return s.issueMachineProvisionIdentity(ctx, body)
		}
	}
	return s.adminAs(ctx, body, "owner")
}

func (s *Service) adminAs(ctx context.Context, body []byte, actor string) (response any, err error) {
	var request adminRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	defer func() {
		s.config.Logger.Info("control admin action", "tenant", s.config.Tenant, "actor", actor,
			"action", request.Action, "agent", request.Name, "target_tenant", request.Tenant, "notices_to", request.NoticesTo, "success", err == nil, "at", s.clock().UTC())
	}()
	switch request.Action {
	case "comms-channel-check":
		return s.commsChannelCheck(ctx, request.From, request.To, request.ID)
	case "check":
		return s.performCheck(ctx, "owner", Agent{}, checkRequest{ID: request.ID, To: request.To, Machine: request.Machine})
	case "drain":
		return s.drainLease(ctx, request, actor)
	case "move-retain-findings":
		return s.recordMoveRetention(ctx, request, actor)
	case "delegations-show", "delegations-set":
		return s.delegations(ctx, request.Action, request.Delegations)
	case "pairs":
		return s.pairsAs(ctx, "owner", "", actor, pairRequest{Action: request.PairAction, A: request.A, B: request.B, Pending: request.Pending})
	case "set-coordinators":
		if request.Coordinators == nil {
			return nil, invalid("coordinators array is required")
		}
		updated, err := s.setCoordinators(ctx, request.Name, *request.Coordinators)
		if err != nil {
			return nil, err
		}
		// Like onboard: a worker and its coordinator can always talk.
		if err := s.coordinatorPairs(ctx, request.Name, *request.Coordinators, actor); err != nil {
			return nil, err
		}
		return updated, nil
	case "status":
		return s.fleet(ctx, "status", []byte("{}"))
	case "plan-hub-history", "import-hub-history":
		return s.importHubHistory(ctx, request.History, request.Action == "plan-hub-history")
	case "export":
		return s.export(ctx, request.Tenant, request.After)
	case "fetch", "file-acl":
		return s.performFileOperation(ctx, "owner", request.Action, fileRequest{
			ID: request.ID, Offset: request.Offset, Allowed: request.Allowed,
		})
	case "create-tenant":
		if s.config.CreateTenant == nil {
			return nil, forbidden("tenant provisioning is unavailable")
		}
		config, err := normalizedTenant(TenantRequest{request.Tenant, request.StorageBytes, request.FileBytes, request.RatePerMinute})
		if err != nil {
			return nil, err
		}
		return s.config.CreateTenant(ctx, config)
	case "erase-tenant":
		return s.eraseTenant(ctx, request.Tenant, request.Confirm)
	case "revoke":
		return s.revoke(ctx, request.Name)
	case "runtime-binding":
		return s.runtimeBinding(ctx, request)
	case "role":
		return s.changeRole(ctx, request.Name, request.Role)
	case "register":
		return s.register(ctx, request)
	case "versions":
		if request.Minimum == "" && request.Recommended == "" {
			return s.fleet(ctx, "versions", []byte("{}"))
		}
		policy := VersionPolicy{Minimum: request.Minimum, Recommended: request.Recommended}
		if _, _, err := policy.check(request.Minimum); err != nil {
			return nil, invalid(err.Error())
		}
		_, revision, err := readState[VersionPolicy](ctx, s.state, "policy.versions")
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, err
		}
		return policy, writeState(ctx, s.state, "policy.versions", policy, revision)
	case "allow", "deny":
		if s.config.VerifyPairs != nil {
			return nil, invalid("use action=pairs with pair_action=allow or deny for verified pair changes")
		}
		if !isRegisteredName(request.From) || !isRegisteredName(request.To) || request.From == request.To {
			return nil, invalid("two distinct agents are required")
		}
		if _, _, err := readState[Agent](ctx, s.state, "agent."+request.From); err != nil {
			return nil, missing("unknown sender")
		}
		if _, _, err := readState[Agent](ctx, s.state, "agent."+request.To); err != nil {
			return nil, missing("unknown recipient")
		}
		key := "pair." + request.From + "." + request.To
		_, revision, err := readState[bool](ctx, s.state, key)
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, err
		}
		return struct {
				Allowed bool `json:"allowed"`
			}{request.Action == "allow"},
			writeState(ctx, s.state, key, request.Action == "allow", revision)
	case "quotas":
		if _, err := s.deliveryPolicy(ctx); err != nil {
			return nil, err
		}
		if request.Retention < 1 || request.Retention > 10000 || request.UrgentCap < 1 {
			return nil, invalid("positive retention and urgent cap are required")
		}
		policy, revision, err := readState[tenantPolicy](ctx, s.state, "policy.delivery")
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, err
		}
		if request.FileBytes < 0 || request.FileBytes > maxFile || request.RatePerMinute < 0 {
			return nil, invalid("invalid file or message quota")
		}
		policy.Retention, policy.UrgentCap = request.Retention, request.UrgentCap
		if request.FileBytes > 0 {
			policy.FileBytes = request.FileBytes
		}
		if request.RatePerMinute > 0 {
			policy.RatePerMinute = request.RatePerMinute
		}
		return policy, writeState(ctx, s.state, "policy.delivery", policy, revision)
	case "settings":
		if request.NoticesTo != "" {
			if request.Name != "" || request.Role != "" || request.Delivery != "" {
				return nil, invalid("notice configuration is a tenant setting")
			}
			return s.setNoticeRecipient(ctx, request.NoticesTo)
		}
		return s.adminSettings(ctx, request)
	default:
		return nil, missing("unknown administrator operation")
	}
}

func (s *Service) register(ctx context.Context, request adminRequest) (any, error) {
	if _, err := s.deliveryPolicy(ctx); err != nil {
		return nil, err
	}
	agent := Agent{Role: request.Role, CLI: request.CLI, Machine: request.Machine,
		Delivery: defaultDelivery(request.Role), Status: "idle", Kind: storedKind(request.Kind),
		ForkedFrom: request.forkedFrom}
	if request.PublicKey != "" && (agent.Kind != KindMachine || !nkeys.IsValidPublicUserKey(request.PublicKey)) {
		return nil, invalid("public_key is for a machine identity's own user key")
	}
	if !agent.conversational() {
		agent.Delivery = ""
		if request.Coordinators != nil && len(*request.Coordinators) > 0 {
			return nil, invalid("runtime and machine identities have no coordinators")
		}
	}
	if !isRegisteredName(request.Name) || !validAgent(agent) {
		return nil, invalid("invalid agent registration")
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return nil, err
	}
	key := "agent." + request.Name
	existing, _, err := readState[Agent](ctx, s.state, key)
	if err == nil && (existing.Role != agent.Role || existing.CLI != agent.CLI || existing.Machine != agent.Machine ||
		existing.Kind != agent.Kind) {
		return nil, forbidden("agent already has a different registration")
	}
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if blocked, err := s.rebindBlocksIssuance(ctx, request.Name, existing); err != nil {
		return nil, err
	} else if blocked {
		return nil, forbidden("agent rebind is in progress")
	}
	if request.Coordinators != nil {
		if err := s.validateCoordinators(ctx, request.Name, *request.Coordinators); err != nil {
			return nil, err
		}
		agent.Coordinators = *request.Coordinators
	}
	if agent.conversational() {
		if _, err := s.stream.CreateOrUpdateConsumer(ctx, s.agentConsumerConfig(request.Name)); err != nil {
			return nil, err
		}
	}
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		agent.RegisteredAt = s.clock().UTC()
		s.invalidateHierarchy("roster_write", key)
		if err := writeState(ctx, s.state, key, agent, 0); err != nil {
			return nil, err
		}
	} else {
		agent = existing
		if request.Coordinators != nil {
			updated, err := s.setCoordinators(ctx, request.Name, *request.Coordinators)
			if err != nil {
				return nil, err
			}
			agent = updated
		}
	}
	if request.PublicKey != "" {
		return s.issueForKey(ctx, request.Name, agent, request.PublicKey)
	}
	return s.issue(ctx, request.Name, agent)
}

// issueForKey signs a credential for a key its holder made; only the JWT is
// returned, and the seed never leaves the holder's machine.
func (s *Service) issueForKey(ctx context.Context, name string, agent Agent, publicKey string) (any, error) {
	cred, err := signAgentCredential(s.config.Signer, s.config.Account, s.config.Tenant, name, agent, publicKey, s.clock(), s.config.Domains...)
	if err != nil {
		return nil, err
	}
	if _, err := s.writeExpiring(ctx, "credential_issued."+name+"."+publicKey, cred.IssuedAt, 0, credentialLifetime); err != nil {
		return nil, err
	}
	if _, err := s.writeExpiring(ctx, "credential."+name+"."+publicKey, cred.ExpiresAt, 0, credentialLifetime); err != nil {
		return nil, err
	}
	return cred, nil
}

func (s *Service) ensureConsumer(ctx context.Context, name string) error {
	config := s.agentConsumerConfig(name)
	if _, err := s.stream.Consumer(ctx, config.Durable); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return err
	}
	_, err := s.stream.CreateConsumer(ctx, config)
	return err
}

func (s *Service) agentConsumerConfig(name string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: "agent-" + name, FilterSubject: s.subject("agent." + name + ".inbox"),
		DeliverPolicy: jetstream.DeliverAllPolicy, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 5 * time.Minute, MaxDeliver: -1,
	}
}

func (s *Service) issue(ctx context.Context, name string, agent Agent) (any, error) {
	if blocked, err := s.rebindBlocksIssuance(ctx, name, agent); err != nil {
		return nil, err
	} else if blocked {
		return nil, forbidden("agent rebind is in progress")
	}
	cred, _, err := s.issueForAgent(ctx, name, agent)
	return cred, err
}

func (s *Service) issueForAgent(ctx context.Context, name string, agent Agent) (credentials, string, error) {
	cred, key, err := issueCredentials(s.config.Signer, s.config.Account, s.config.Tenant, name, agent, s.clock(), s.config.Domains...)
	if err != nil {
		return credentials{}, "", err
	}
	if _, err := s.writeExpiring(ctx, "credential_issued."+name+"."+key, cred.IssuedAt, 0, credentialLifetime); err != nil {
		return credentials{}, "", err
	}
	if _, err := s.writeExpiring(ctx, "credential."+name+"."+key, cred.ExpiresAt, 0, credentialLifetime); err != nil {
		return credentials{}, "", err
	}
	return cred, key, nil
}

func (s *Service) adminSettings(ctx context.Context, request adminRequest) (any, error) {
	if !isRegisteredName(request.Name) || (request.Role == "" && request.Delivery == "") {
		return nil, invalid("agent and at least one setting are required")
	}
	agent, revision, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("unknown agent")
	}
	if err != nil {
		return nil, err
	}
	if request.Role != "" {
		if request.Role != "worker" && request.Role != "orchestrator" {
			return nil, invalid("invalid agent role")
		}
		if agent.Role != request.Role {
			s.invalidateHierarchy("roster_write", "agent."+request.Name)
		}
		agent.Role = request.Role
	}
	if request.Delivery != "" {
		if _, err := deliveryInterval(request.Delivery); err != nil {
			return nil, invalid(err.Error())
		}
		agent.Delivery = request.Delivery
	}
	return agent, writeState(ctx, s.state, "agent."+request.Name, agent, revision)
}

// changeRole switches an agent between worker and orchestrator in place,
// keeping its identity, credential and mapping. Credentials carry the role
// only as a tag, renewed with the next issuance; authorization reads the
// agent record. An orchestrator that still coordinates agents is not
// demoted, so no team is left with an invalid coordinator.
func (s *Service) changeRole(ctx context.Context, name, role string) (any, error) {
	if role != "worker" && role != "orchestrator" {
		return nil, invalid("role must be worker or orchestrator")
	}
	if err := s.activeAgent(ctx, name); err != nil {
		return nil, err
	}
	agent, revision, err := readState[Agent](ctx, s.state, "agent."+name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("unknown agent")
	}
	if err != nil {
		return nil, err
	}
	if agent.Role == role {
		return agent, nil
	}
	if role == "worker" {
		team, err := s.coordinatedBy(ctx, name)
		if err != nil {
			return nil, err
		}
		if len(team) > 0 {
			return nil, forbidden("still coordinator of " + strings.Join(team, ", ") + "; change their coordinator first")
		}
	}
	// A delivery still at the old role's default follows the new role.
	if agent.Delivery == defaultDelivery(agent.Role) {
		agent.Delivery = defaultDelivery(role)
	}
	s.invalidateHierarchy("roster_write", "agent."+name)
	agent.Role = role
	return agent, writeState(ctx, s.state, "agent."+name, agent, revision)
}

func (s *Service) coordinatedBy(ctx context.Context, coordinator string) ([]string, error) {
	keys, err := stateKeys(ctx, s.state, "agent.*")
	if err != nil {
		return nil, err
	}
	var team []string
	for _, key := range keys {
		agent, _, err := readState[Agent](ctx, s.state, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		name := strings.TrimPrefix(key, "agent.")
		if slices.Contains(agent.Coordinators, coordinator) {
			if active, err := s.deliveryAgent(ctx, name); err != nil {
				return nil, err
			} else if active {
				team = append(team, name)
			}
		}
	}
	slices.Sort(team)
	return team, nil
}
