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
	"github.com/nats-io/nats.go"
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
	// Role is worker (default) or orchestrator, so a team lead can be onboarded
	// as the coordinator of the agents onboarded after it.
	Role       string `json:"role,omitempty"`
	forkedFrom string
}

type enrollmentResult struct {
	ID                string   `json:"id,omitempty"`
	SourceResumeSafe  bool     `json:"source_resume_safe,omitempty"`
	State             string   `json:"state"`
	Step              string   `json:"step"`
	Detail            string   `json:"detail,omitempty"`
	ApprovalLine      string   `json:"approval_line,omitempty"`
	Hierarchy         string   `json:"hierarchy,omitempty"`
	BlockingIDs       []string `json:"blocking_ids,omitempty"`
	BlockersTruncated bool     `json:"blockers_truncated,omitempty"`
}

type provisionRequest struct {
	Action      string `json:"action"`
	Name        string `json:"name"`
	CLI         string `json:"cli,omitempty"`
	Thread      string `json:"thread,omitempty"`
	JWT         string `json:"jwt,omitempty"`
	Seed        string `json:"seed,omitempty"`
	OperationID string `json:"operation_id,omitempty"`
	FromThread  string `json:"from_thread,omitempty"`
}

type provisionResult struct {
	State             string   `json:"state"`
	Step              string   `json:"step"`
	OperationID       string   `json:"operation_id"`
	BlockingIDs       []string `json:"blocking_ids,omitempty"`
	BlockersTruncated bool     `json:"blockers_truncated,omitempty"`
}

func (s *Service) validateEnrollment(ctx context.Context, request enrollmentRequest) error {
	if !isRegisteredName(request.Name) || !messageID.MatchString(request.Thread) ||
		!provisionMachineName.MatchString(request.Machine) ||
		(request.CLI != "codex" && request.CLI != "claude") {
		return invalid("onboard requires a worker name, supported CLI, machine label and session UUID")
	}
	if request.Role != "" && request.Role != "worker" && request.Role != "orchestrator" {
		return invalid("onboard role is worker or orchestrator")
	}
	if request.Coordinator != "" && request.Coordinator != "none" {
		if err := s.validateCoordinators(ctx, request.Name, []string{request.Coordinator}); err != nil {
			return err
		}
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
	if agent.Role != "orchestrator" || caller != request.Coordinator || request.Coordinator == "none" {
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
	ok, _ := s.provisionStep(ctx, machine, request)
	return ok
}

// provisionStep sends one request to the machine adapter and returns the
// machine's own failure step, so a failed enrollment names it.
func (s *Service) provisionStep(ctx context.Context, machine string, request provisionRequest) (bool, string) {
	result := s.exchangeProvision(ctx, machine, request)
	return result.State == "ready", result.Step
}

func (s *Service) exchangeProvision(ctx context.Context, machine string, request provisionRequest) provisionResult {
	if s.config.ProvisionConn == nil || !provisionMachineName.MatchString(machine) {
		return provisionResult{Step: "machine_adapter"}
	}
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	body, err := json.Marshal(request)
	if err != nil {
		return provisionResult{Step: "encode"}
	}
	defer clear(body)
	response, err := s.config.ProvisionConn.RequestWithContext(call, s.subject("adapter."+machine+".provision"), body)
	if errors.Is(err, nats.ErrNoResponders) {
		return provisionResult{Step: "machine_unreachable"}
	}
	if err != nil {
		return provisionResult{Step: "provisioning_unconfirmed"}
	}
	var result provisionResult
	if json.Unmarshal(response.Data, &result) != nil {
		return provisionResult{Step: "machine_reply"}
	}
	return result
}

// Machine replies that mean "not now": the adapter is still applying an
// earlier request, its reply was lost, or its subscription is reconnecting.
// Requests are idempotent for the same name, session and credential.
var transientProvisionSteps = map[string]bool{
	"machine_busy": true, "provisioning_unconfirmed": true, "machine_unreachable": true,
}

const provisionRetryDelay = 500 * time.Millisecond

// A machine with no provision subscriber at all is retried only long enough
// to cover the adapter's resubscribe delay.
const unreachableRetryWindow = 5 * time.Second

func (s *Service) provisionRetry(ctx context.Context, machine string, request provisionRequest) (bool, string) {
	ok, step, _ := s.provisionAttempts(ctx, machine, request)
	return ok, step
}

// provisionAttempts also reports whether any attempt may have reached the
// machine, so a rollback knows whether a mapping can exist there.
func (s *Service) provisionAttempts(ctx context.Context, machine string, request provisionRequest) (bool, string, bool) {
	unreachableSince := time.Time{}
	reached := false
	for {
		ok, step := s.provisionStep(ctx, machine, request)
		// The hook preflight refusal is emitted before touching any local
		// binding. Preserve uncertainty from any earlier attempt.
		reached = reached || (step != "machine_unreachable" && step != "claude_hook_preflight")
		if ok || !transientProvisionSteps[step] {
			return ok, step, reached
		}
		if step != "machine_unreachable" {
			unreachableSince = time.Time{}
		} else if unreachableSince.IsZero() {
			unreachableSince = time.Now()
		} else if time.Since(unreachableSince) > unreachableRetryWindow {
			return false, step, reached
		}
		select {
		case <-ctx.Done():
			return false, step, reached
		case <-time.After(provisionRetryDelay):
		}
	}
}

// lockEnrollment waits for the enrollment lock instead of refusing, so
// several onboards in a row need no spacing by the caller.
func (s *Service) lockEnrollment(ctx context.Context) bool {
	for !s.enrollmentMu.TryLock() {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
	return true
}

// rollbackReserve is kept out of the step deadline so a failed enrollment
// can still be undone before the caller's request times out.
const rollbackReserve = 15 * time.Second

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
	if !s.lockEnrollment(ctx) {
		return failed("enrollment_in_progress"), nil
	}
	defer s.enrollmentMu.Unlock()
	if isRegisteredName(request.Name) {
		if err := s.requireNoLocalRebind(ctx, request.Name); err != nil {
			return enrollmentResult{}, err
		}
	}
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
		// A machine without provisioning removes its own mapping (CLI side).
		if !s.unprovisioned(agent.Machine) {
			if ok, step := s.provisionRetry(ctx, agent.Machine, provisionRequest{Action: "offboard", Name: request.Name, CLI: agent.CLI}); !ok {
				return enrollmentResult{State: "failed", Step: "remove_mapping", Detail: step}, nil
			}
		}
		if !awaitEnrollment(ctx, func() (bool, error) {
			record, _, err := readState[revocation](ctx, s.state, "revoked."+request.Name)
			return record.Done, err
		}) {
			return failed("broker_revocation"), nil
		}
		return enrollmentResult{State: "offboarded", Step: "complete"}, nil
	}
	return s.enrollLocked(ctx, request, actor)
}

// enrollLocked runs one onboarding with the enrollment lock held: register,
// install, delivery test, pairs; any failure undoes a new registration.
func (s *Service) enrollLocked(ctx context.Context, request enrollmentRequest, actor string) (enrollmentResult, error) {
	failed := func(step string) enrollmentResult { return enrollmentResult{State: "failed", Step: step} }
	s.mu.Lock()
	owner, claimed, err := s.claimSession(ctx, request.Thread, request.Name)
	s.mu.Unlock()
	if err != nil {
		return failed("validate"), nil
	}
	if owner != "" {
		return enrollmentResult{State: "failed", Step: "session_owned", Detail: owner}, nil
	}
	succeeded := false
	defer func() {
		if claimed && !succeeded {
			s.mu.Lock()
			s.releaseSession(context.WithoutCancel(ctx), request.Thread, request.Name)
			s.mu.Unlock()
		}
	}()
	work, cancel := context.WithCancel(ctx)
	if deadline, ok := ctx.Deadline(); ok {
		work, cancel = context.WithDeadline(ctx, deadline.Add(-rollbackReserve))
	}
	defer cancel()
	cred, created, step := s.registerEnrollment(work, request)
	if step != "" {
		return failed(step), nil
	}
	installed := false
	fail := func(step, detail string) (enrollmentResult, error) {
		result := enrollmentResult{State: "failed", Step: step, Detail: detail}
		if created {
			undo, stop := context.WithTimeout(context.WithoutCancel(ctx), rollbackReserve)
			defer stop()
			if !s.abandonEnrollment(undo, request, cred, installed) {
				result.Detail = strings.TrimPrefix(detail+"; rollback incomplete", "; ")
			}
		}
		return result, nil
	}
	ok, detail, reached := s.provisionAttempts(work, request.Machine, provisionRequest{
		Action: "onboard", Name: request.Name, CLI: request.CLI, Thread: request.Thread, JWT: cred.JWT, Seed: cred.Seed,
	})
	// A machine that no attempt reached has nothing to remove.
	installed = reached
	if !ok {
		return fail("install_mapping", detail)
	}
	// Each issuance has its own witness. An ACK from an older installation
	// cannot satisfy a retried enrollment.
	issued, err := jwt.DecodeUserClaims(cred.JWT)
	if err != nil {
		return fail("register", "")
	}
	id := enrollmentTestID(request.Name, request.Thread, issued.Subject)
	s.mu.Lock()
	err = s.activeAgent(work, request.Name)
	if err == nil {
		err = s.publishEnrollmentTest(work, id, request.Name, issued.Subject)
	}
	s.mu.Unlock()
	if err != nil {
		return fail("delivery_test", "")
	}
	if !awaitEnrollment(work, func() (bool, error) {
		state, _, err := readState[messageState](work, s.state, "msg."+id)
		return state.State == "acked", err
	}) {
		return fail("delivery_ack", "")
	}
	if step := s.enrollmentPairs(work, request, actor); step != "" {
		return fail(step, "")
	}
	succeeded = true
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

// registerEnrollment writes the agent record and issues its credential.
// created reports a new record, which a later failure removes again.
func (s *Service) registerEnrollment(ctx context.Context, request enrollmentRequest) (credentials, bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validateEnrollment(ctx, request); err != nil {
		return credentials{}, false, "validate"
	}
	if len(s.missingPairs(ctx, request)) > 0 && (s.config.VerifyPairs == nil || s.config.VerifyPairs(ctx, nil) != nil) {
		return credentials{}, false, "pair_readback"
	}
	existing, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return credentials{}, false, "register"
	}
	created := errors.Is(err, jetstream.ErrKeyNotFound)
	var coordinators *[]string
	role := enrollmentRole(request)
	if created {
		if request.Coordinator != "" && request.Coordinator != "none" {
			coordinators = &[]string{request.Coordinator}
		}
	} else {
		if request.Role == "" {
			role = existing.Role
		}
		switch request.Coordinator {
		case "":
		case "none":
			if len(existing.Coordinators) != 0 {
				return credentials{}, false, "coordinator_conflict"
			}
		default:
			if !slices.Contains(existing.Coordinators, request.Coordinator) {
				return credentials{}, false, "coordinator_conflict"
			}
		}
	}
	result, err := s.register(ctx, adminRequest{
		Name: request.Name, CLI: request.CLI, Machine: request.Machine, Role: role, Coordinators: coordinators,
		forkedFrom: request.forkedFrom,
	})
	cred, ok := result.(credentials)
	if err != nil || !ok {
		if created {
			s.removeAgentRecord(ctx, request.Name)
		}
		return credentials{}, false, "register"
	}
	return cred, created, ""
}

// enrollmentPeers is the requested pairs plus the coordinator pair, which
// every enrolled worker needs and so is always allowed.
func enrollmentPeers(request enrollmentRequest) []string {
	peers := slices.Clone(request.Pairs)
	if request.Coordinator != "" && request.Coordinator != "none" {
		peers = append(peers, request.Coordinator)
	}
	slices.Sort(peers)
	return slices.Compact(peers)
}

func (s *Service) missingPairs(ctx context.Context, request enrollmentRequest) []string {
	var missing []string
	for _, peer := range enrollmentPeers(request) {
		there, _, _, err := s.pairAllowed(ctx, request.Name, peer)
		back, _, _, errBack := s.pairAllowed(ctx, peer, request.Name)
		if err != nil || errBack != nil || !there || !back {
			missing = append(missing, peer)
		}
	}
	return missing
}

// coordinatorPairs allows each coordinator pair that is missing after a
// coordinator change; the caller holds s.mu. Without pair mirror verification
// no pair can be allowed, so the coordinator change stands on its own.
func (s *Service) coordinatorPairs(ctx context.Context, name string, coordinators []string, actor string) error {
	if s.config.VerifyPairs == nil {
		return nil
	}
	for _, coordinator := range coordinators {
		for _, peer := range s.missingPairs(ctx, enrollmentRequest{Name: name, Coordinator: coordinator}) {
			if _, err := s.pairsAs(ctx, "owner", "", actor, pairRequest{Action: "allow", A: name, B: peer}); err != nil {
				return err
			}
		}
	}
	return nil
}

// enrollmentPairs runs after the delivery ACK, so a failed install or test
// never leaves pairs for an agent that does not exist.
func (s *Service) enrollmentPairs(ctx context.Context, request enrollmentRequest, actor string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, peer := range s.missingPairs(ctx, request) {
		if _, err := s.pairsAs(ctx, "owner", "", actor, pairRequest{Action: "allow", A: request.Name, B: peer}); err != nil {
			return "pair_readback"
		}
	}
	return ""
}

// abandonEnrollment undoes a new registration whose later step failed: the
// machine mapping, the issued credential, any pairs, and the agent record.
// The name stays usable for a retry; it is not added to revoked.*.
func (s *Service) abandonEnrollment(ctx context.Context, request enrollmentRequest, cred credentials, installed bool) bool {
	complete := true
	if installed {
		if ok, _ := s.provisionRetry(ctx, request.Machine, provisionRequest{Action: "offboard", Name: request.Name, CLI: request.CLI}); !ok {
			complete = false
		}
	}
	issued, err := jwt.DecodeUserClaims(cred.JWT)
	if err != nil {
		return false
	}
	return s.abandonKey(ctx, request, issued.Subject, time.Unix(issued.IssuedAt, 0).UTC()) && complete
}

// abandonKey revokes key (credentials issued before cutoff), then removes the
// delivery test, pairs, credential records and agent record of request.
func (s *Service) abandonKey(ctx context.Context, request enrollmentRequest, key string, cutoff time.Time) bool {
	complete := true
	if s.config.RevokeUsers == nil || s.revokeBatch(ctx, []string{key}, cutoff) != nil {
		// Keep the credential records so the owner can still revoke the key.
		s.config.Logger.Warn("abandoned enrollment credential not revoked", "tenant", s.config.Tenant, "agent", request.Name)
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.abandonEnrollmentTest(ctx, enrollmentTestID(request.Name, request.Thread, key)) {
		complete = false
	}
	for _, peer := range enrollmentPeers(request) {
		if peer == "" {
			continue
		}
		for _, pair := range []string{"pair." + request.Name + "." + peer, "pair." + peer + "." + request.Name, pairWriteKey(request.Name, peer)} {
			if err := s.state.Delete(ctx, pair); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				complete = false
			}
		}
	}
	for _, record := range []string{"credential." + request.Name + "." + key, "credential_issued." + request.Name + "." + key} {
		if err := s.state.Delete(ctx, record); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			complete = false
		}
	}
	if !s.removeAgentRecord(ctx, request.Name) {
		complete = false
	}
	s.config.Logger.Info("control enrollment abandoned", "tenant", s.config.Tenant, "agent", request.Name, "complete", complete)
	return complete
}

// abandonEnrollmentTest retires an unacknowledged delivery test, so it is
// neither redelivered nor usable as a witness later.
func (s *Service) abandonEnrollmentTest(ctx context.Context, id string) bool {
	record, revision, err := readState[messageRecord](ctx, s.state, "message."+id)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return true
	}
	if err != nil {
		return false
	}
	if !record.OnboardAbandoned {
		record.OnboardAbandoned = true
		if _, err := s.writeExpiring(ctx, "message."+id, record, revision, messageAge); err != nil {
			return false
		}
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+id)
	if err == nil && state.State != "acked" && state.State != "dropped" {
		return s.markDropped(ctx, id, s.clock().UTC()) == nil
	}
	return err == nil || errors.Is(err, jetstream.ErrKeyNotFound)
}

func (s *Service) removeAgentRecord(ctx context.Context, name string) bool {
	ok := true
	if err := s.stream.DeleteConsumer(ctx, "agent-"+name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		ok = false
	}
	s.invalidateHierarchy("roster_delete", "agent."+name)
	if err := s.state.Delete(ctx, "agent."+name); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		ok = false
	}
	return ok
}

// One native session or thread belongs to at most one active agent.
// claimSession takes session.<id> for name atomically (KV create, or a
// revision-checked update when the previous owner is gone), so concurrent
// onboard and issue requests cannot both bind it. It returns the active
// owner when someone else holds it, and whether this call took the claim.
func (s *Service) claimSession(ctx context.Context, session, name string) (string, bool, error) {
	if !messageID.MatchString(session) {
		return "", false, invalid("invalid session")
	}
	owner, revision, err := readState[string](ctx, s.state, "session."+session)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return "", false, err
	}
	if err == nil {
		if owner == name {
			return "", false, nil
		}
		active, err := s.deliveryAgent(ctx, owner)
		if err != nil {
			return "", false, err
		}
		if _, _, missingErr := readState[Agent](ctx, s.state, "agent."+owner); active && missingErr == nil {
			return owner, false, nil
		}
	}
	if err := writeState(ctx, s.state, "session."+session, name, revision); err != nil {
		// Lost a race: report whoever holds it now.
		current, _, readErr := readState[string](ctx, s.state, "session."+session)
		if readErr == nil && current != name {
			return current, false, nil
		}
		return "", false, err
	}
	return "", true, nil
}

// releaseSession drops a claim this enrollment took, if it still holds it.
func (s *Service) releaseSession(ctx context.Context, session, name string) {
	owner, revision, err := readState[string](ctx, s.state, "session."+session)
	if err == nil && owner == name {
		_ = s.state.Delete(ctx, "session."+session, jetstream.LastRevision(revision))
	}
}

func enrollmentRole(request enrollmentRequest) string {
	if request.Role == "" {
		return "worker"
	}
	return request.Role
}
