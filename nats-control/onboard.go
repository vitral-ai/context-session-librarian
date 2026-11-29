package control

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

var provisionMachineName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

type enrollmentRequest struct {
	Action      string   `json:"action,omitempty"`
	Name        string   `json:"name"`
	CLI         string   `json:"cli,omitempty"`
	Machine     string   `json:"machine,omitempty"`
	Thread      string   `json:"thread,omitempty"`
	Coordinator string   `json:"coordinator,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
}

type enrollmentResult struct {
	ID               string `json:"id,omitempty"`
	SourceResumeSafe bool   `json:"source_resume_safe,omitempty"`
	State            string `json:"state"`
	Step             string `json:"step"`
	ApprovalLine     string `json:"approval_line,omitempty"`
	Hierarchy        string `json:"hierarchy,omitempty"`
}

type provisionRequest struct {
	Action string `json:"action"`
	Name   string `json:"name"`
	CLI    string `json:"cli,omitempty"`
	Thread string `json:"thread,omitempty"`
	JWT    string `json:"jwt,omitempty"`
	Seed   string `json:"seed,omitempty"`
}

func (s *Service) validateEnrollment(ctx context.Context, request enrollmentRequest) error {
	if !isRegisteredName(request.Name) || !messageID.MatchString(request.Thread) ||
		!provisionMachineName.MatchString(request.Machine) ||
		(request.CLI != "codex" && request.CLI != "claude") {
		return invalid("onboard requires a worker name, supported CLI, machine label and session UUID")
	}
	if err := s.validateCoordinators(ctx, request.Name, []string{request.Coordinator}); err != nil {
		return err
	}
	for _, name := range request.Pairs {
		if !isRegisteredName(name) || name == request.Name {
			return invalid("onboard pairs require distinct agent names")
		}
		active, err := s.deliveryAgent(ctx, name)
		if err != nil {
			return err
		}
		if !active {
			return missing("onboard pair endpoint is unavailable")
		}
	}
	return nil
}

func (s *Service) requestEnrollment(ctx context.Context, caller string, agent Agent, body []byte) (any, error) {
	var request enrollmentRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if agent.Role != "orchestrator" || caller != request.Coordinator {
		return nil, forbidden("coordinators may request onboarding only for their own team")
	}
	if request.Action != "" && request.Action != "onboard" {
		return nil, invalid("invalid coordinator onboarding action")
	}
	if err := s.validateEnrollment(ctx, request); err != nil {
		return nil, err
	}
	record, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if err == nil && (record.Role != "worker" || !slices.Contains(record.Coordinators, caller)) {
		return nil, forbidden("the worker is outside the caller's coordinator scope")
	}
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	line := fmt.Sprintf("csl agents onboard %s --cli %s --machine %s --thread %s --coordinator %s",
		request.Name, request.CLI, request.Machine, request.Thread, caller)
	pairs := slices.Clone(request.Pairs)
	slices.Sort(pairs)
	pairs = slices.Compact(pairs)
	if len(pairs) > 0 {
		line += " --pairs " + strings.Join(pairs, ",")
	}
	ok, err := s.sendOwnerNotice(ctx, "onboard."+line, line, s.clock().UTC())
	if err != nil {
		return nil, err
	}
	if !ok {
		return enrollmentResult{State: "failed", Step: "owner_approval"}, nil
	}
	return enrollmentResult{State: "pending_approval", Step: "owner_approval", ApprovalLine: line}, nil
}

func (s *Service) provision(ctx context.Context, machine string, request provisionRequest) bool {
	if s.config.ProvisionConn == nil || !provisionMachineName.MatchString(machine) {
		return false
	}
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	body, err := json.Marshal(request)
	if err != nil {
		return false
	}
	defer clear(body)
	response, err := s.config.ProvisionConn.RequestWithContext(call, s.subject("adapter."+machine+".provision"), body)
	if err != nil {
		return false
	}
	var result struct{ State string }
	return json.Unmarshal(response.Data, &result) == nil && result.State == "ready"
}

func (s *Service) enrollment(ctx context.Context, body []byte) (enrollmentResult, error) {
	return s.enrollmentAs(ctx, body, "owner")
}

func (s *Service) enrollmentAs(ctx context.Context, body []byte, actor string) (enrollmentResult, error) {
	request := enrollmentRequest{}
	if err := decode(body, &request); err != nil {
		return enrollmentResult{}, err
	}
	failed := func(step string) enrollmentResult { return enrollmentResult{State: "failed", Step: step} }
	if s.config.ProvisionConn == nil {
		return failed("machine_adapter"), nil
	}
	if !s.enrollmentMu.TryLock() {
		return failed("enrollment_in_progress"), nil
	}
	defer s.enrollmentMu.Unlock()
	if request.Action == "offboard" {
		if !isRegisteredName(request.Name) {
			return failed("validate"), nil
		}
		s.mu.Lock()
		agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
		if err == nil {
			_, err = s.revoke(ctx, request.Name)
		}
		s.mu.Unlock()
		if err != nil {
			return failed("revoke"), nil
		}
		if !s.provision(ctx, agent.Machine, provisionRequest{Action: "offboard", Name: request.Name, CLI: agent.CLI}) {
			return failed("remove_mapping"), nil
		}
		if !awaitEnrollment(ctx, func() (bool, error) {
			record, _, err := readState[revocation](ctx, s.state, "revoked."+request.Name)
			return record.Done, err
		}) {
			return failed("broker_revocation"), nil
		}
		return enrollmentResult{State: "offboarded", Step: "complete"}, nil
	}
	cred, step := s.registerEnrollment(ctx, request, actor)
	if step != "" {
		return failed(step), nil
	}
	if !s.provision(ctx, request.Machine, provisionRequest{
		Action: "onboard", Name: request.Name, CLI: request.CLI, Thread: request.Thread, JWT: cred.JWT, Seed: cred.Seed,
	}) {
		return failed("install_mapping"), nil
	}
	// Each issuance has its own witness. An ACK from an older installation
	// cannot satisfy a retried enrollment.
	issued, err := jwt.DecodeUserClaims(cred.JWT)
	if err != nil {
		return failed("register"), nil
	}
	id := enrollmentTestID(request.Name, request.Thread, issued.Subject)
	s.mu.Lock()
	err = s.activeAgent(ctx, request.Name)
	if err == nil {
		err = s.publishEnrollmentTest(ctx, id, request.Name, issued.Subject)
	}
	s.mu.Unlock()
	if err != nil {
		return failed("delivery_test"), nil
	}
	if !awaitEnrollment(ctx, func() (bool, error) {
		state, _, err := readState[messageState](ctx, s.state, "msg."+id)
		return state.State == "acked", err
	}) {
		return failed("delivery_ack"), nil
	}
	return enrollmentResult{State: "onboarded", Step: "complete", Hierarchy: "~/agent-notes/AGENTS-HIERARCHY.md"}, nil
}

func enrollmentTestID(name, thread, key string) string {
	return stableID("onboard." + name + "." + thread + "." + key)
}

func (s *Service) publishEnrollmentTest(ctx context.Context, id, name, key string) error {
	now := s.clock().UTC()
	env := serviceEnvelope(id, name, "system", "CSL onboarding delivery test.", now)
	record := messageRecord{Envelope: env, AcceptedAt: now, ReadyAt: now, OnboardKey: key}
	revision, err := s.writeExpiring(ctx, "message."+id, record, 0, messageAge)
	if err != nil {
		return err
	}
	if err := s.ensureMessageState(ctx, record); err != nil {
		return err
	}
	return s.publishRecord(ctx, record, revision)
}

func (s *Service) enrollmentWitness(ctx context.Context, caller string, body []byte) (any, error) {
	var request struct {
		ID string `json:"id"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if !messageID.MatchString(request.ID) {
		return nil, invalid("invalid enrollment witness ID")
	}
	record, _, err := readState[messageRecord](ctx, s.state, "message."+request.ID)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("enrollment witness unavailable")
	}
	if err != nil {
		return nil, err
	}
	if record.OnboardKey == "" || record.Envelope.To != caller {
		return nil, missing("enrollment witness unavailable")
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+request.ID)
	if err != nil {
		return nil, err
	}
	result := "active"
	if record.OnboardAbandoned || state.State == "dropped" {
		result = "abandoned"
	}
	return sendResult{ID: request.ID, State: result}, nil
}

func verifyEnrollmentACK(record messageRecord, proof string) bool {
	key, err := nkeys.FromPublicKey(record.OnboardKey)
	if err != nil {
		return false
	}
	signature, err := base64.StdEncoding.DecodeString(proof)
	return err == nil && key.Verify([]byte("csl-onboard:"+record.Envelope.ID), signature) == nil
}

func awaitEnrollment(ctx context.Context, check func() (bool, error)) bool {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready, err := check()
		if err != nil || ctx.Err() != nil {
			return false
		}
		if ready {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func (s *Service) registerEnrollment(ctx context.Context, request enrollmentRequest, actor string) (credentials, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validateEnrollment(ctx, request); err != nil {
		return credentials{}, "validate"
	}
	peers := slices.Clone(request.Pairs)
	slices.Sort(peers)
	peers = slices.Compact(peers)
	if len(peers) > 0 && (s.config.VerifyPairs == nil || s.config.VerifyPairs(ctx, nil) != nil) {
		return credentials{}, "pair_readback"
	}
	coordinators := []string{request.Coordinator}
	result, err := s.register(ctx, adminRequest{
		Name: request.Name, CLI: request.CLI, Machine: request.Machine, Role: "worker", Coordinators: &coordinators,
	})
	if err != nil {
		return credentials{}, "register"
	}
	for _, peer := range peers {
		if _, err := s.pairsAs(ctx, "owner", "", actor, pairRequest{Action: "allow", A: request.Name, B: peer}); err != nil {
			return credentials{}, "pair_readback"
		}
	}
	cred, ok := result.(credentials)
	if !ok {
		return credentials{}, "register"
	}
	return cred, ""
}
