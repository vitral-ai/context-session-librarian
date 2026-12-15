package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type rebindRequest struct {
	Action      string `json:"action"`
	ID          string `json:"id"`
	Name        string `json:"name"`
	FromMachine string `json:"from_machine"`
	FromThread  string `json:"from_thread,omitempty"`
	Machine     string `json:"machine"`
	Thread      string `json:"thread"`
}

type rebindOperation struct {
	Request    rebindRequest `json:"request"`
	Phase      string        `json:"phase"`
	Cutoff     time.Time     `json:"cutoff,omitzero"`
	Cursor     string        `json:"cursor,omitempty"`
	Batch      []string      `json:"batch,omitempty"`
	Key        string        `json:"key,omitempty"`
	KeyExpires time.Time     `json:"key_expires,omitzero"`
	KeyCutoff  time.Time     `json:"key_cutoff,omitzero"`
}

func (a Agent) matchesHistoryMachine(machine string) bool {
	return machine != "" && (a.Machine == machine || slices.Contains(a.HistoryPins, machine))
}

func (s *Service) requestMove(ctx context.Context, caller string, agent Agent, body []byte) (any, error) {
	var request struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		To        string `json:"to"`
		NowIfIdle bool   `json:"now_if_idle,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if !messageID.MatchString(request.ID) || !isRegisteredName(request.Name) || !provisionMachineName.MatchString(request.To) {
		return nil, invalid("move requires an operation UUID, agent and destination machine")
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return nil, err
	}
	target, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("unknown agent")
	}
	if err != nil {
		return nil, err
	}
	if agent.Role != "orchestrator" || !slices.Contains(target.Coordinators, caller) {
		return nil, forbidden("coordinators may request moves only for their own team")
	}
	if target.Machine == request.To {
		return nil, invalid("move requires different source and destination machines")
	}
	line := fmt.Sprintf("csl agents move %s --to %s --id %s", request.Name, request.To, request.ID)
	if request.NowIfIdle {
		line += " --now-if-idle"
	}
	ok, err := s.sendOwnerNotice(ctx, "move."+caller+"."+line, line, s.clock().UTC())
	if err != nil {
		return nil, err
	}
	if !ok {
		return enrollmentResult{ID: request.ID, State: "failed", Step: "owner_approval"}, nil
	}
	return enrollmentResult{ID: request.ID, State: "pending_approval", Step: "owner_approval", ApprovalLine: line}, nil
}

func (s *Service) runEnrollment(ctx context.Context, action string, body []byte, actor string) (enrollmentResult, error) {
	if action == "fork" {
		return s.forkAgent(ctx, body, actor)
	}
	if action == "issue-abort" {
		return s.issueAbort(ctx, body, actor)
	}
	if action != "rebind" {
		return s.enrollmentAs(ctx, body, actor)
	}
	var request rebindRequest
	if err := decode(body, &request); err != nil {
		return enrollmentResult{}, err
	}
	if !messageID.MatchString(request.ID) || !messageID.MatchString(request.Thread) ||
		!isRegisteredName(request.Name) ||
		!provisionMachineName.MatchString(request.FromMachine) || !provisionMachineName.MatchString(request.Machine) {
		return enrollmentResult{}, invalid("rebind requires operation and thread UUIDs, an agent and machine labels")
	}
	local := request.FromMachine == request.Machine
	if local && (!messageID.MatchString(request.FromThread) || request.FromThread == request.Thread) ||
		!local && request.FromThread != "" {
		return enrollmentResult{}, invalid("same-machine rebind requires distinct source and target threads")
	}
	if !s.enrollmentMu.TryLock() {
		return enrollmentResult{ID: request.ID, State: "pending", Step: "enrollment_in_progress"}, nil
	}
	defer s.enrollmentMu.Unlock()

	var result enrollmentResult
	var err error
	if local {
		result, err = s.localRebind(ctx, request)
	} else {
		if err := s.requireNoLocalRebind(ctx, request.Name); err != nil {
			return enrollmentResult{}, err
		}
		result, err = s.rebind(ctx, request)
	}
	s.config.Logger.Info("control rebind", "tenant", s.config.Tenant, "actor", actor,
		"agent", request.Name, "operation_id", request.ID, "state", result.State, "step", result.Step)
	return result, err
}

func (s *Service) readRebind(ctx context.Context, key string) (rebindOperation, uint64, time.Time, error) {
	var op rebindOperation
	entry, err := s.state.Get(ctx, key)
	if err != nil {
		return op, 0, time.Time{}, err
	}
	err = json.Unmarshal(entry.Value(), &op)
	return op, entry.Revision(), entry.Created(), err
}

func rebindReleased(op rebindOperation, committedAt time.Time) bool {
	return op.Phase == "released" && !committedAt.IsZero() && committedAt.Before(op.KeyExpires)
}

func (s *Service) rebindBlocksIssuance(ctx context.Context, name string, agent Agent) (bool, error) {
	if agent.RebindID == "" {
		return false, nil
	}
	op, _, committedAt, err := s.readRebind(ctx, "rebind."+agent.RebindID)
	if err != nil {
		return true, err
	}
	return op.Request.Name != name || op.Request.Machine != agent.Machine ||
		!rebindReleased(op, committedAt), nil
}

func (s *Service) rebind(ctx context.Context, request rebindRequest) (enrollmentResult, error) {
	pending := func(step string) enrollmentResult {
		return enrollmentResult{ID: request.ID, State: "pending", Step: step}
	}
	key := "rebind." + request.ID
	op, revision, committedAt, err := s.readRebind(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		err = s.startRebind(ctx, key, request)
		if err != nil {
			return pending("preflight"), err
		}
		op, revision, committedAt, err = s.readRebind(ctx, key)
	}
	if err != nil {
		return pending("operation_read"), err
	}
	if op.Request != request {
		return enrollmentResult{}, invalid("rebind operation ID is bound to different inputs")
	}
	if op.Phase == "aborted" {
		return enrollmentResult{ID: request.ID, State: "failed", Step: "pre_fence", SourceResumeSafe: true}, nil
	}
	if rebindReleased(op, committedAt) {
		return enrollmentResult{ID: request.ID, State: "rebound", Step: "complete"}, nil
	}
	if op.Phase == "released" || op.Phase == "retiring" {
		return s.finishRebind(ctx, key, op, revision, false)
	}
	if s.config.ProvisionConn == nil || s.config.RevokeUsers == nil ||
		!slices.Contains(s.config.RebindMachines, request.Machine) {
		return pending("configuration"), nil
	}
	if op.Phase == "fence" {
		// Check the exact source pause before writing an issuance fence or
		// revoking any credential. Recheck while retrying the fence phase.
		if blocked, err := s.crossHostSourceGuard(ctx, request); blocked.Step != "" || err != nil {
			return blocked, err
		}
		if err := s.fenceRebind(ctx, key, &op, &revision); err != nil {
			return pending("broker_revocation"), nil
		}
	}
	if op.Phase == "target" {
		if !s.installRebind(ctx, key, &op, revision) {
			return pending("install_mapping"), nil
		}
		op, revision, err = readState[rebindOperation](ctx, s.state, key)
		if err != nil {
			return pending("operation_read"), err
		}
	}
	if op.Phase != "witness" {
		return pending("operation_read"), errors.New("unknown rebind phase")
	}
	if !s.clock().Before(op.KeyExpires) {
		return s.finishRebind(ctx, key, op, revision, false)
	}
	id := enrollmentTestID(request.Name, request.Thread, op.Key)
	if err := s.ensureRebindWitness(ctx, id, op); err != nil {
		return pending("delivery_test"), nil
	}
	if !awaitEnrollment(ctx, func() (bool, error) {
		state, _, err := readState[messageState](ctx, s.state, "msg."+id)
		return state.State == "acked", err
	}) {
		return pending("delivery_ack"), nil
	}
	return s.finishRebind(ctx, key, op, revision, true)
}

const sourceBlockerLimit = 128

func (s *Service) crossHostSourceGuard(ctx context.Context, request rebindRequest) (enrollmentResult, error) {
	blocked := enrollmentResult{ID: request.ID, State: "pending", Step: "source_guard"}
	agent, _, err := s.rebindAgent(ctx, request)
	if err != nil {
		return blocked, err
	}
	if agent.Machine != request.FromMachine {
		return blocked, forbidden("agent source binding changed")
	}
	if agent.CLI != "codex" {
		return enrollmentResult{}, nil
	}
	result := s.exchangeProvision(ctx, request.FromMachine, provisionRequest{
		Action: "rebind-source-check", Name: request.Name, OperationID: request.ID,
	})
	if result.OperationID != request.ID {
		return blocked, nil
	}
	switch result.State {
	case "ready":
		if result.Step == "source_guard" && len(result.BlockingIDs) == 0 && !result.BlockersTruncated {
			return enrollmentResult{}, nil
		}
	case "busy":
		switch result.Step {
		case "source_inflight":
			ids := slices.Compact(slices.Sorted(slices.Values(result.BlockingIDs)))
			if len(ids) != 0 && len(ids) == len(result.BlockingIDs) && len(ids) <= sourceBlockerLimit {
				for _, id := range ids {
					if !messageID.MatchString(id) {
						return blocked, nil
					}
				}
				blocked.Step, blocked.BlockingIDs, blocked.BlockersTruncated = result.Step, ids, result.BlockersTruncated
			}
		case "source_not_paused", "source_idle":
			blocked.Step = result.Step
		}
	}
	return blocked, nil
}

func (s *Service) finishRebind(ctx context.Context, key string, op rebindOperation, revision uint64, verified bool) (enrollmentResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request := op.Request
	pending := func(step string) enrollmentResult {
		return enrollmentResult{ID: request.ID, State: "pending", Step: step}
	}
	complete := enrollmentResult{ID: request.ID, State: "rebound", Step: "complete"}
	agentKey := "agent." + request.Name
	agent, _, err := readState[Agent](ctx, s.state, agentKey)
	if err != nil {
		return pending("registry"), err
	}
	if agent.RebindID != request.ID || agent.Machine != request.Machine {
		return pending("registry"), forbidden("agent rebind fence changed")
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return pending("registry"), err
	}
	if verified && s.clock().Before(op.KeyExpires) {
		op.Phase = "released"
		if err := s.saveRebind(ctx, key, op, &revision); err != nil {
			return pending("operation_write"), err
		}
		// The registry points to this immutable operation. This write
		// releases the issuance fence only if the broker committed it
		// before expiry. A lost response is reconciled the same way.
		stored, storedRevision, committedAt, err := s.readRebind(ctx, key)
		if err != nil || storedRevision != revision {
			return pending("operation_read"), err
		}
		if rebindReleased(stored, committedAt) {
			return complete, nil
		}
	}
	if op.Phase != "retiring" {
		op.Phase = "retiring"
		if err := s.saveRebind(ctx, key, op, &revision); err != nil {
			return pending("operation_write"), err
		}
	}
	if err := s.abandonExpiredWitness(ctx, key, &op, &revision); err != nil {
		return pending("reconcile_witness"), err
	}
	return pending("replace_expired_key"), nil
}

func (s *Service) startRebind(ctx context.Context, key string, request rebindRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := rebindOperation{Request: request, Phase: "fence"}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if blocked, err := s.rebindBlocksIssuance(ctx, request.Name, agent); err != nil {
		return err
	} else if blocked {
		return forbidden("another rebind already fences this agent")
	}
	if s.config.ProvisionConn == nil || s.config.RevokeUsers == nil ||
		!slices.Contains(s.config.RebindMachines, request.Machine) ||
		agent.Machine != request.FromMachine {
		op.Phase = "aborted"
	} else if err := s.activeAgent(ctx, request.Name); err != nil {
		return err
	}
	return writeState(ctx, s.state, key, op, 0)
}

func (s *Service) rebindAgent(ctx context.Context, request rebindRequest) (Agent, uint64, error) {
	agent, revision, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if err != nil {
		return agent, revision, err
	}
	return agent, revision, s.activeAgent(ctx, request.Name)
}

func (s *Service) fenceRebind(ctx context.Context, key string, op *rebindOperation, revision *uint64) error {
	request := op.Request
	// Shut off issuance before enumerating the credentials to fence.
	s.mu.Lock()
	agent, agentRevision, err := s.rebindAgent(ctx, request)
	if err == nil && agent.Machine != request.FromMachine {
		err = forbidden("agent source binding changed")
	}
	if err == nil && agent.RebindID != request.ID {
		blocked, checkErr := s.rebindBlocksIssuance(ctx, request.Name, agent)
		switch {
		case checkErr != nil:
			err = checkErr
		case blocked:
			err = forbidden("another rebind already fences this agent")
		default:
			agent.RebindID = request.ID
			err = writeState(ctx, s.state, "agent."+request.Name, agent, agentRevision)
		}
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	prefix := "credential." + request.Name + "."
	keys, err := stateKeys(ctx, s.state, prefix+"*")
	if err != nil {
		return err
	}
	slices.Sort(keys)
	for {
		if len(op.Batch) == 0 {
			for _, key := range keys {
				public := strings.TrimPrefix(key, prefix)
				if public > op.Cursor {
					op.Batch = append(op.Batch, public)
					if len(op.Batch) == revokeBatchLimit {
						break
					}
				}
			}
			if len(op.Batch) == 0 {
				op.Phase = "target"
				return s.saveRebind(ctx, key, *op, revision)
			}
			op.Cutoff, err = s.rebindBatchCutoff(ctx, request.Name, op.Batch)
			if err != nil {
				return err
			}
			if err := s.saveRebind(ctx, key, *op, revision); err != nil {
				return err
			}
		}
		if err := s.revokeBatch(ctx, op.Batch, op.Cutoff); err != nil {
			return err
		}
		op.Cursor = op.Batch[len(op.Batch)-1]
		op.Batch = nil
		if err := s.saveRebind(ctx, key, *op, revision); err != nil {
			return err
		}
	}
}

// Legacy records have only the expiry. Use the latest RFC3339 time for
// those individual keys: secure cutoff must survive an unknown issuance clock.
func (s *Service) rebindBatchCutoff(ctx context.Context, name string, batch []string) (time.Time, error) {
	var cutoff time.Time
	for _, public := range batch {
		issued, _, err := readState[time.Time](ctx, s.state, "credential_issued."+name+"."+public)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			issued = time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)
		} else if err != nil {
			return time.Time{}, err
		}
		if issued.IsZero() {
			return time.Time{}, errors.New("credential issuance timestamp is missing")
		}
		if issued.After(cutoff) {
			cutoff = issued
		}
	}
	return cutoff, nil
}

// abandonExpiredWitness runs with the control lock and retains any signed ACK
// as history. Neither a historical ACK nor an unacknowledged abandoned probe
// can complete the move. The replacement key gets a different witness ID.
func (s *Service) abandonExpiredWitness(ctx context.Context, key string, op *rebindOperation, revision *uint64) error {
	id := enrollmentTestID(op.Request.Name, op.Request.Thread, op.Key)
	record, messageRevision, err := readState[messageRecord](ctx, s.state, "message."+id)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if err == nil && !record.OnboardAbandoned {
		record.OnboardAbandoned = true
		if _, err := s.writeExpiring(ctx, "message."+id, record, messageRevision, messageAge); err != nil {
			return err
		}
	}
	state, _, err := readState[messageState](ctx, s.state, "msg."+id)
	if err == nil && state.State != "acked" && state.State != "dropped" {
		if err := s.markDropped(ctx, id, s.clock().UTC()); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	op.Phase = "target"
	return s.saveRebind(ctx, key, *op, revision)
}

func (s *Service) saveRebind(ctx context.Context, key string, op rebindOperation, revision *uint64) error {
	next, err := s.writeExpiring(ctx, key, op, *revision, 0)
	if err == nil {
		*revision = next
	}
	return err
}

func (s *Service) installRebind(ctx context.Context, key string, op *rebindOperation, revision uint64) bool {
	// A crash or timeout may have exposed this candidate to the handler.
	// Its seed is held only for the original request. Fence the key before
	// issuing another candidate, even if the first handler result was lost.
	if op.Key != "" && s.revokeBatch(ctx, []string{op.Key}, op.KeyCutoff) != nil {
		return false
	}
	cred, cli, err := s.issueRebind(ctx, key, op, &revision)
	if err != nil {
		return false
	}
	request := op.Request
	if !s.provision(ctx, request.Machine, provisionRequest{
		Action: "onboard", Name: request.Name, CLI: cli, Thread: request.Thread, JWT: cred.JWT, Seed: cred.Seed,
	}) {
		return false
	}
	op.Phase = "witness"
	return s.saveRebind(ctx, key, *op, &revision) == nil
}

func (s *Service) issueRebind(ctx context.Context, key string, op *rebindOperation, revision *uint64) (credentials, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request := op.Request
	agent, agentRevision, err := s.rebindAgent(ctx, request)
	if err != nil {
		return credentials{}, "", err
	}
	if agent.RebindID != request.ID || agent.Machine != request.FromMachine && agent.Machine != request.Machine {
		return credentials{}, "", forbidden("agent rebind fence changed")
	}
	if agent.Machine != request.Machine {
		if !slices.Contains(agent.HistoryPins, agent.Machine) {
			agent.HistoryPins = append(agent.HistoryPins, agent.Machine)
		}
		agent.Machine = request.Machine
		s.invalidateHierarchy("roster_write", "agent."+request.Name)
		if err := writeState(ctx, s.state, "agent."+request.Name, agent, agentRevision); err != nil {
			return credentials{}, "", err
		}
	}
	cred, public, err := s.issueForAgent(ctx, request.Name, agent)
	if err != nil {
		return credentials{}, "", err
	}
	op.Key, op.KeyCutoff, op.KeyExpires = public, cred.IssuedAt, cred.ExpiresAt
	if err := s.saveRebind(ctx, key, *op, revision); err != nil {
		return credentials{}, "", err
	}
	return cred, agent.CLI, nil
}

func (s *Service) ensureRebindWitness(ctx context.Context, id string, op rebindOperation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	agent, _, err := s.rebindAgent(ctx, op.Request)
	if err != nil {
		return err
	}
	if agent.RebindID != op.Request.ID || agent.Machine != op.Request.Machine {
		return forbidden("agent rebind fence changed")
	}
	record, revision, err := readState[messageRecord](ctx, s.state, "message."+id)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return s.publishEnrollmentTest(ctx, id, op.Request.Name, op.Key)
	}
	if err != nil {
		return err
	}
	if record.OnboardKey != op.Key {
		return forbidden("credential proof does not match the rebind")
	}
	if record.Sequence != 0 {
		return nil
	}
	if err := s.ensureMessageState(ctx, record); err != nil {
		return err
	}
	if sequence, err := s.recoverPublication(ctx, messageEntry{record, revision}); sequence != 0 || err != nil {
		return err
	}
	return s.publishRecord(ctx, record, revision)
}
