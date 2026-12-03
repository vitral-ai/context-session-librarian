package control

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/nats-io/nats.go/jetstream"
)

type forkRequest struct {
	Action      string   `json:"action"`
	Source      string   `json:"source"`
	Name        string   `json:"name"`
	Coordinator string   `json:"coordinator,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
	Machine     string   `json:"machine,omitempty"`
}

// forkAgent forks the source agent's session on its machine and onboards
// the fork as a new agent, all under one enrollment lock. The result is
// "forked" with the new session only after the delivery ACK; a failure
// names its step and leaves no registration behind.
func (s *Service) forkAgent(ctx context.Context, body []byte, actor string) (enrollmentResult, error) {
	var request forkRequest
	if err := decode(body, &request); err != nil {
		return enrollmentResult{}, err
	}
	failed := func(step, detail string) (enrollmentResult, error) {
		return enrollmentResult{State: "failed", Step: step, Detail: detail}, nil
	}
	if !isRegisteredName(request.Source) || !isRegisteredName(request.Name) || request.Source == request.Name {
		return failed("validate", "fork needs a source agent and a distinct new name")
	}
	if s.config.ProvisionConn == nil {
		return failed("machine_adapter", "")
	}
	if !s.lockEnrollment(ctx) {
		return failed("enrollment_in_progress", "")
	}
	defer s.enrollmentMu.Unlock()
	s.mu.Lock()
	source, _, err := readState[Agent](ctx, s.state, "agent."+request.Source)
	if err == nil {
		err = s.activeAgent(ctx, request.Source)
	}
	_, _, existing := readState[Agent](ctx, s.state, "agent."+request.Name)
	s.mu.Unlock()
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return failed("validate", "unknown source agent")
	}
	if err != nil {
		return failed("validate", "source agent is not active")
	}
	if !errors.Is(existing, jetstream.ErrKeyNotFound) {
		return failed("validate", "agent "+request.Name+" already exists; a fork is a new agent")
	}
	if request.Machine != "" && request.Machine != source.Machine {
		return failed("validate", "a fork is created on the source machine "+source.Machine)
	}
	if s.unprovisioned(source.Machine) {
		return failed("unprovisioned_machine", "fork on "+source.Machine+" runs locally with the owner delegate's issue")
	}
	coordinator := request.Coordinator
	if coordinator == "" && len(source.Coordinators) > 0 {
		coordinator = source.Coordinators[0]
	}
	enrollment := enrollmentRequest{Action: "onboard", Name: request.Name, CLI: source.CLI, Machine: source.Machine,
		Thread: "00000000-0000-4000-8000-000000000000", Coordinator: coordinator, Pairs: request.Pairs,
		forkedFrom: request.Source}
	s.mu.Lock()
	err = s.validateEnrollment(ctx, enrollment)
	s.mu.Unlock()
	if err != nil {
		return failed("validate", "coordinator or pairs are invalid")
	}
	reply, step := s.machineCall(ctx, source.Machine, map[string]string{"action": "fork", "name": request.Source, "as": request.Name})
	if reply == nil {
		return failed("native_fork", step)
	}
	var session string
	if json.Unmarshal(reply["session"], &session) != nil || !messageID.MatchString(session) {
		return failed("native_fork", "machine_reply")
	}
	enrollment.Thread = session
	result, err := s.enrollLocked(ctx, enrollment, actor)
	if err != nil || result.State != "onboarded" {
		// The enrollment rolled back; drop the native fork too (its session and transcript).
		s.machineCall(context.WithoutCancel(ctx), source.Machine, map[string]string{
			"action": "fork_discard", "name": request.Name, "session": session})
		return result, err
	}
	result.State, result.ID = "forked", session
	return result, nil
}
