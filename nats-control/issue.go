package control

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go/jetstream"
)

type issueRequest struct {
	Action      string   `json:"action"`
	Name        string   `json:"name"`
	CLI         string   `json:"cli"`
	Machine     string   `json:"machine"`
	Role        string   `json:"role"`
	Delivery    string   `json:"delivery,omitempty"`
	Session     string   `json:"session,omitempty"`
	Thread      string   `json:"thread,omitempty"`
	Coordinator string   `json:"coordinator,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
	ID          string   `json:"id,omitempty"`
	// ForkedFrom marks a laptop fork (forked locally, then issued); it can only restrict.
	ForkedFrom string `json:"forked_from,omitempty"`
}

type issueResult struct {
	credentials
	TestID string `json:"test_id"`
}

func (s *Service) unprovisioned(machine string) bool {
	return slices.Contains(s.config.UnprovisionedMachines, machine)
}

// issueDelegated registers an agent on a machine without provisioning and
// returns its credential only in the reply to the owner delegate's private
// inbox. It also publishes the delivery test, which the agent ACKs once the
// caller has installed the credential; issue-check reads that state.
// Runs with the control lock held.
func (s *Service) issueDelegated(ctx context.Context, actor string, request issueRequest) (any, error) {
	session := request.Thread
	if session == "" {
		session = request.Session
	}
	if request.Thread != "" && request.Session != "" {
		return nil, invalid("give session or thread, not both")
	}
	if !provisionMachineName.MatchString(request.Machine) {
		return nil, invalid("invalid machine label")
	}
	if !s.unprovisioned(request.Machine) {
		return nil, forbidden("machine " + request.Machine + " has provisioning; use csl agents onboard " +
			request.Name + " --machine " + request.Machine)
	}
	if !messageID.MatchString(session) || (request.CLI != "codex" && request.CLI != "claude") {
		return nil, invalid("issue requires a supported CLI and a session UUID")
	}
	if request.Role != "worker" && request.Role != "orchestrator" {
		return nil, invalid("role must be worker or orchestrator")
	}
	if request.Delivery != "" {
		if _, err := deliveryInterval(request.Delivery); err != nil {
			return nil, invalid(err.Error())
		}
	}
	enrollment := enrollmentRequest{Name: request.Name, CLI: request.CLI, Machine: request.Machine,
		Thread: session, Coordinator: request.Coordinator, Pairs: request.Pairs}
	var coordinators *[]string
	if request.Coordinator != "" {
		if err := s.validateEnrollment(ctx, enrollment); err != nil {
			return nil, err
		}
		coordinators = &[]string{request.Coordinator}
	} else if len(request.Pairs) > 0 {
		return nil, invalid("pairs require a coordinator")
	}
	// New agents only: re-issuing an existing identity to the delegate
	// would let it act as that agent.
	_, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if err == nil {
		return nil, forbidden("agent " + request.Name + " is already registered; issue creates new agents only")
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return nil, err
	}
	owner, _, err := s.claimSession(ctx, session, request.Name)
	if err != nil {
		return nil, err
	}
	if owner != "" {
		return nil, invalid("session " + session + " already belongs to " + owner)
	}
	undo := func(err error) (any, error) {
		s.removeAgentRecord(ctx, request.Name)
		s.releaseSession(ctx, session, request.Name)
		return nil, err
	}
	result, err := s.register(ctx, adminRequest{Name: request.Name, CLI: request.CLI, Machine: request.Machine,
		Role: request.Role, Coordinators: coordinators, forkedFrom: request.ForkedFrom})
	if err != nil {
		return undo(err)
	}
	cred, ok := result.(credentials)
	if !ok {
		return undo(errors.New("registration returned no credential"))
	}
	if request.Delivery != "" {
		if _, err := s.adminSettings(ctx, adminRequest{Name: request.Name, Delivery: request.Delivery}); err != nil {
			return undo(err)
		}
	}
	if request.Coordinator != "" {
		for _, peer := range enrollmentPeers(enrollment) {
			if _, err := s.pairsAs(ctx, "owner", "", actor, pairRequest{Action: "allow", A: request.Name, B: peer}); err != nil {
				return undo(err)
			}
		}
	}
	claims, err := jwt.DecodeUserClaims(cred.JWT)
	if err != nil {
		return undo(err)
	}
	id := enrollmentTestID(request.Name, session, claims.Subject)
	if err := s.publishEnrollmentTest(ctx, id, request.Name, claims.Subject); err != nil {
		return undo(err)
	}
	return issueResult{credentials: cred, TestID: id}, nil
}

// issueCheck reports whether an issued agent ACKed its delivery test.
func (s *Service) issueCheck(ctx context.Context, request issueRequest) (any, error) {
	if !isRegisteredName(request.Name) || !messageID.MatchString(request.ID) {
		return nil, invalid("issue-check requires an agent and test ID")
	}
	record, _, err := readState[messageRecord](ctx, s.state, "message."+request.ID)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && (record.OnboardKey == "" || record.Envelope.To != request.Name)) {
		return nil, missing("unknown delivery test")
	}
	if err != nil {
		return nil, err
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+request.ID)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	result := "pending"
	if state.State == "acked" {
		result = "acked"
	} else if record.OnboardAbandoned || state.State == "dropped" {
		result = "abandoned"
	}
	return sendResult{ID: request.ID, State: result}, nil
}

// issueAbort undoes an issued agent whose install failed before it ACKed its
// delivery test: it revokes the issued key and removes the registration,
// pairs and session claim, so the name and session are free for a retry.
// An agent that ACKed its test is live and needs offboard instead.
func (s *Service) issueAbort(ctx context.Context, body []byte, actor string) (enrollmentResult, error) {
	var request issueRequest
	if err := decode(body, &request); err != nil {
		return enrollmentResult{}, err
	}
	session := request.Session
	if session == "" {
		session = request.Thread
	}
	if !isRegisteredName(request.Name) || !messageID.MatchString(request.ID) || !messageID.MatchString(session) {
		return enrollmentResult{}, invalid("issue-abort requires an agent, its session and its test ID")
	}
	if !s.lockEnrollment(ctx) {
		return enrollmentResult{State: "failed", Step: "enrollment_in_progress"}, nil
	}
	defer s.enrollmentMu.Unlock()
	s.mu.Lock()
	enrollment, key, err := s.abortableIssue(ctx, request.Name, session, request.ID)
	s.mu.Unlock()
	if err != nil {
		return enrollmentResult{}, err
	}
	complete := s.abandonKey(ctx, enrollment, key, s.clock().UTC())
	if complete {
		s.mu.Lock()
		s.releaseSession(ctx, session, request.Name)
		s.mu.Unlock()
	}
	s.config.Logger.Info("control issue aborted", "tenant", s.config.Tenant, "actor", actor,
		"agent", request.Name, "complete", complete)
	if !complete {
		return enrollmentResult{State: "failed", Step: "abandon"}, nil
	}
	return enrollmentResult{State: "aborted", Step: "complete"}, nil
}

// abortableIssue checks that name was issued to a machine without
// provisioning with test id for session, and has not ACKed it. Runs with
// the control lock held.
func (s *Service) abortableIssue(ctx context.Context, name, session, id string) (enrollmentRequest, string, error) {
	agent, _, err := readState[Agent](ctx, s.state, "agent."+name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return enrollmentRequest{}, "", missing("unknown agent")
	}
	if err != nil {
		return enrollmentRequest{}, "", err
	}
	if !s.unprovisioned(agent.Machine) {
		return enrollmentRequest{}, "", forbidden("issue-abort is only for agents issued to a machine without provisioning")
	}
	record, _, err := readState[messageRecord](ctx, s.state, "message."+id)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && (record.OnboardKey == "" ||
		record.Envelope.To != name || enrollmentTestID(name, session, record.OnboardKey) != id)) {
		return enrollmentRequest{}, "", missing("unknown delivery test")
	}
	if err != nil {
		return enrollmentRequest{}, "", err
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+id)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return enrollmentRequest{}, "", err
	}
	if state.State == "acked" {
		return enrollmentRequest{}, "", forbidden("agent " + name + " ACKed its delivery test; use offboard")
	}
	keys, err := stateKeys(ctx, s.state, "pair."+name+".*")
	if err != nil {
		return enrollmentRequest{}, "", err
	}
	request := enrollmentRequest{Name: name, CLI: agent.CLI, Machine: agent.Machine, Thread: session}
	for _, key := range keys {
		request.Pairs = append(request.Pairs, strings.TrimPrefix(key, "pair."+name+"."))
	}
	return request, record.OnboardKey, nil
}

func issueAuditMachine(action string, body []byte) string {
	if action != "issue" {
		return ""
	}
	var request issueRequest
	if decode(body, &request) != nil {
		return ""
	}
	return strings.TrimSpace(request.Machine)
}
