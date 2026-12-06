package control

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type localRebindOperation struct {
	Request      rebindRequest `json:"request"`
	Phase        string        `json:"phase"`
	FailureStep  string        `json:"failure_step,omitempty"`
	DropTarget   bool          `json:"drop_target,omitempty"`
	RegisteredAt time.Time     `json:"registered_at"`
	RebindID     string        `json:"rebind_id,omitempty"`
}

func (s *Service) requireNoLocalRebind(ctx context.Context, name string) error {
	id, _, err := readState[string](ctx, s.state, "local-rebind-agent."+name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	op, _, err := readState[localRebindOperation](ctx, s.state, "local-rebind."+id)
	if err == nil && op.Phase != "complete" && op.Phase != "aborted" {
		return forbidden("a same-machine rebind is in progress")
	}
	return err
}

// localRebind holds enrollmentMu. The machine stages a route before the
// controller claims the new thread. An unconfirmed commit retains both claims
// until the machine can confirm the outcome of the exact operation.
func (s *Service) localRebind(ctx context.Context, request rebindRequest) (enrollmentResult, error) {
	result := func(state, step string) enrollmentResult {
		return enrollmentResult{ID: request.ID, State: state, Step: step}
	}
	if s.config.ProvisionConn == nil || !slices.Contains(s.config.RebindMachines, request.Machine) ||
		s.unprovisioned(request.Machine) {
		return result("failed", "machine_adapter"), nil
	}

	key := "local-rebind." + request.ID
	op, revision, err := readState[localRebindOperation](ctx, s.state, key)
	if err == nil && op.Request != request {
		return enrollmentResult{}, invalid("rebind operation ID is bound to different inputs")
	}
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return enrollmentResult{}, err
	}
	if op.Phase == "complete" {
		return result("rebound", "complete"), nil
	}
	if op.Phase == "aborted" {
		return result("failed", op.FailureStep), nil
	}
	s.mu.Lock()
	agent, _, agentErr := s.rebindAgent(ctx, request)
	if agentErr == nil && (agent.CLI != "codex" || agent.Machine != request.Machine) {
		agentErr = forbidden("local rebind requires a Codex agent on the target machine")
	}
	if agentErr == nil {
		var blocked bool
		blocked, agentErr = s.rebindBlocksIssuance(ctx, request.Name, agent)
		if agentErr == nil && blocked {
			agentErr = forbidden("a cross-machine rebind is in progress")
		}
	}
	if agentErr == nil && revision == 0 {
		oldOwner, _, err := readState[string](ctx, s.state, "session."+request.FromThread)
		if err == nil && oldOwner != request.Name {
			agentErr = forbidden("source thread belongs to another agent")
		} else if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			agentErr = err
		}
		if agentErr == nil {
			targetOwner, _, err := readState[string](ctx, s.state, "session."+request.Thread)
			if err == nil && targetOwner == request.Name {
				agentErr = forbidden("target thread already belongs to this agent")
			} else if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				agentErr = err
			}
		}
	}
	s.mu.Unlock()
	if agentErr != nil {
		return enrollmentResult{}, agentErr
	}

	activeKey := "local-rebind-agent." + request.Name
	active, activeRevision, err := readState[string](ctx, s.state, activeKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return enrollmentResult{}, err
	}
	if active != request.ID {
		if err := s.requireNoLocalRebind(ctx, request.Name); err != nil {
			return enrollmentResult{}, err
		}
		if revision == 0 {
			op = localRebindOperation{Request: request, Phase: "preparing", RegisteredAt: agent.RegisteredAt, RebindID: agent.RebindID}
			if err := writeState(ctx, s.state, key, op, 0); err != nil {
				return enrollmentResult{}, err
			}
			op, revision, err = readState[localRebindOperation](ctx, s.state, key)
			if err != nil {
				return enrollmentResult{}, err
			}
		}
		if err := writeState(ctx, s.state, activeKey, request.ID, activeRevision); err != nil {
			return enrollmentResult{}, err
		}
	}
	if !agent.RegisteredAt.Equal(op.RegisteredAt) || agent.RebindID != op.RebindID {
		return enrollmentResult{}, forbidden("agent registration changed during local rebind")
	}

	save := func(phase string) error {
		op.Phase = phase
		var err error
		revision, err = s.writeExpiring(ctx, key, op, revision, 0)
		return err
	}
	machine := func(action string) provisionResult {
		return s.exchangeProvision(ctx, request.Machine, provisionRequest{
			Action: action, Name: request.Name, CLI: "codex", OperationID: request.ID,
			FromThread: request.FromThread, Thread: request.Thread,
		})
	}
	if op.Phase == "preparing" {
		response := machine("rebind-prepare")
		if response.OperationID != request.ID {
			return result("pending", "rebind_prepare"), nil
		}
		if response.State == "failed" {
			op.FailureStep = response.Step
			if op.FailureStep == "" {
				op.FailureStep = "rebind_prepare"
			}
			return result("failed", op.FailureStep), save("aborted")
		}
		if response.State != "prepared" {
			return result("pending", "rebind_prepare"), nil
		}
		if err := save("prepared"); err != nil {
			return enrollmentResult{}, err
		}
	}
	if op.Phase == "prepared" {
		s.mu.Lock()
		owner, _, err := s.claimSession(ctx, request.Thread, request.Name)
		s.mu.Unlock()
		if err != nil {
			return enrollmentResult{}, err
		}
		if owner != "" {
			op.FailureStep = "session_owned"
			if err := save("aborting"); err != nil {
				return enrollmentResult{}, err
			}
		} else if err := save("claimed"); err != nil {
			return enrollmentResult{}, err
		}
	}
	if op.Phase == "claimed" {
		response := machine("rebind-commit")
		switch {
		case response.OperationID != request.ID:
			return result("pending", "rebind_commit"), nil
		case response.State == "ready":
			if err := save("committed"); err != nil {
				return enrollmentResult{}, err
			}
		case response.State == "failed" && response.Step == "native_thread_not_loaded":
			op.FailureStep, op.DropTarget = response.Step, true
			if err := save("aborting"); err != nil {
				return enrollmentResult{}, err
			}
		default:
			return result("pending", "rebind_commit"), nil
		}
	}
	if op.Phase == "aborting" {
		response := machine("rebind-abort")
		if response.OperationID == request.ID && response.State == "failed" && response.Step == "already_committed" {
			// A lost commit reply may precede a target disconnect. Only
			// verified readiness can finish the already switched route.
			return result("pending", "rebind_commit"), save("claimed")
		}
		if response.OperationID != request.ID || response.State != "aborted" {
			return result("pending", "rebind_abort"), nil
		}
		if op.DropTarget {
			if err := s.releaseLocalRebindClaim(ctx, request.Thread, request.Name); err != nil {
				return enrollmentResult{}, err
			}
		}
		return result("failed", op.FailureStep), save("aborted")
	}
	if op.Phase != "committed" {
		return enrollmentResult{}, errors.New("invalid local rebind phase")
	}

	if err := s.releaseLocalRebindClaim(ctx, request.FromThread, request.Name); err != nil {
		return enrollmentResult{}, err
	}
	return result("rebound", "complete"), save("complete")
}

func (s *Service) releaseLocalRebindClaim(ctx context.Context, thread, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := "session." + thread
	owner, revision, err := readState[string](ctx, s.state, key)
	if err == nil && owner == name {
		err = s.state.Delete(ctx, key, jetstream.LastRevision(revision))
	}
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	return err
}
