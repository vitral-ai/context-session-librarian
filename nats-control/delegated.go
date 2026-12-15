package control

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func (s *Service) handleDelegated(msg *nats.Msg) {
	caller := s.config.OwnerDelegate
	if caller == "" || msg.Subject != s.subject("delegated."+caller) ||
		!strings.HasPrefix(msg.Reply, "_INBOX.csl."+s.config.Tenant+".delegated."+caller+".") {
		return
	}
	rpc := controlRPC{caller: caller, operation: "delegated", started: time.Now()}
	var header struct{ Action, Name string }
	if err := json.Unmarshal(msg.Data, &header); err != nil {
		s.respond(msg, rpc, nil, invalid("invalid delegated request"))
		return
	}
	actor := caller + " for owner"
	if isInspection(header.Action) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		s.mu.Lock()
		agent, err := s.delegatedAgent(ctx, caller)
		s.mu.Unlock()
		var response any
		if err == nil {
			response, err = s.runInspection(ctx, header.Action, msg.Data)
		}
		if err == nil {
			s.mu.Lock()
			var current Agent
			current, err = s.delegatedAgent(ctx, caller)
			if err == nil && (!current.RegisteredAt.Equal(agent.RegisteredAt) || current.RebindID != agent.RebindID) {
				err = forbidden("delegate identity changed during read")
			}
			s.respond(msg, rpc, response, err)
			s.mu.Unlock()
		} else {
			s.respond(msg, rpc, nil, err)
		}
		s.auditDelegated(actor, header.Action, header.Name, "", err == nil)
		return
	}
	async := header.Action == "onboard" || header.Action == "offboard" || header.Action == "rebind" || header.Action == "fork" ||
		header.Action == "issue-abort"
	timeout := 10 * time.Second
	if async {
		timeout = 75 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	s.mu.Lock()
	err := s.delegatedAuthority(ctx, caller)
	if err != nil {
		s.mu.Unlock()
		s.auditDelegated(actor, header.Action, header.Name, "", false)
		s.respond(msg, rpc, nil, err)
		return
	}
	var response any
	var ok bool
	var step string
	if async {
		s.mu.Unlock()
		var result enrollmentResult
		result, err = s.runEnrollment(ctx, header.Action, msg.Data, actor)
		step = result.Step
		response, ok = result, err == nil && (result.State == "onboarded" || result.State == "offboarded" ||
			result.State == "rebound" || result.State == "forked" || result.State == "aborted")
	} else {
		response, err = s.delegatedOperation(ctx, actor, header.Action, msg.Data)
		s.mu.Unlock()
		ok = err == nil
	}
	s.auditDelegated(actor, header.Action, header.Name, step, ok, issueAuditMachine(header.Action, msg.Data))
	s.respond(msg, rpc, response, err)
}

func (s *Service) auditDelegated(actor, action, agent, step string, success bool, machine ...string) {
	args := []any{"tenant", s.config.Tenant, "actor", actor, "action", action, "agent", agent, "step", step, "success", success}
	if len(machine) > 0 && machine[0] != "" {
		args = append(args, "machine", machine[0])
	}
	s.config.Logger.Info("control delegated action", args...)
}

func (s *Service) delegatedAuthority(ctx context.Context, caller string) error {
	_, err := s.delegatedAgent(ctx, caller)
	return err
}

func (s *Service) delegatedAgent(ctx context.Context, caller string) (Agent, error) {
	if err := s.activeAgent(ctx, caller); err != nil {
		return Agent{}, err
	}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+caller)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && agent.Role != "orchestrator") {
		return Agent{}, forbidden("delegated actions require an active orchestrator")
	}
	return agent, err
}

func (s *Service) delegatedOperation(ctx context.Context, actor, action string, body []byte) (any, error) {
	switch action {
	case "comms-reissue":
		delegate, err := s.delegatedAgent(ctx, s.config.OwnerDelegate)
		if err != nil {
			return nil, err
		}
		if !machineName.MatchString(delegate.Machine) {
			return nil, forbidden("credential recovery requires a registered delegate machine")
		}
		return s.reissueCommsCredentialAs(ctx, body, actor, delegate.Machine)
	case "comms-invite":
		return s.createCommsInvite(ctx, body, actor)
	case "delivery":
		return s.deliverySettings(ctx, "owner", body)
	case "pairs", "set-coordinators", "versions", "revoke", "move-retain-findings", "drain", "check", "comms-channel-check", "role", "status":
		var request adminRequest
		if err := decode(body, &request); err != nil {
			return nil, err
		}
		if action == "pairs" && request.PairAction != "allow" && request.PairAction != "deny" {
			return nil, forbidden("delegated pairs may be allowed or denied")
		}
		if action == "revoke" && !strings.HasPrefix(request.Name, "nats-smoke-") {
			return nil, forbidden("delegated revoke requires a test identity")
		}
		if action == "versions" && (request.Minimum == "" || request.Recommended == "") {
			return nil, invalid("delegated version policy requires both versions")
		}
		return s.adminAs(ctx, body, actor)
	case "issue", "issue-check":
		var request issueRequest
		if err := decode(body, &request); err != nil {
			return nil, err
		}
		if action == "issue" {
			return s.issueDelegated(ctx, actor, request)
		}
		return s.issueCheck(ctx, request)
	case "set-reviewer":
		var request struct {
			Action      string `json:"action"`
			Name        string `json:"name"`
			Coordinator string `json:"coordinator"`
		}
		if err := decode(body, &request); err != nil {
			return nil, err
		}
		if err := s.delegatedAuthority(ctx, request.Coordinator); err != nil {
			return nil, err
		}
		coordinator, _, err := readState[Agent](ctx, s.state, "agent."+request.Coordinator)
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(map[string]string{"name": request.Name})
		if err != nil {
			return nil, err
		}
		return s.setReviewer(ctx, request.Coordinator, coordinator, payload)
	default:
		return nil, forbidden("action is outside the owner's delegation")
	}
}
