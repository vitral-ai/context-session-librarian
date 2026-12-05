package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type finding struct {
	Check  string `json:"check"`
	State  string `json:"state"`
	Detail string `json:"detail"`
}

type inspection struct {
	Name     string          `json:"name"`
	Machine  string          `json:"machine"`
	CLI      string          `json:"cli"`
	Inspect  json.RawMessage `json:"inspect,omitempty"`
	Findings []finding       `json:"findings,omitempty"`
}

func isInspection(action string) bool {
	return action == "inspect" || action == "doctor" || action == "comms-status"
}

// runInspection asks the agent's machine adapter for local facts (inspect) or
// for safe fixes plus findings (doctor). It holds the control lock only to
// read the record, never during the machine call.
func (s *Service) runInspection(ctx context.Context, action string, body []byte) (any, error) {
	if action == "comms-status" {
		return s.commsStatus(ctx, body)
	}
	var request struct {
		Action string `json:"action"`
		Name   string `json:"name"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if !isRegisteredName(request.Name) {
		return nil, invalid("an agent name is required")
	}
	s.mu.Lock()
	agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	s.mu.Unlock()
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("unknown agent")
	}
	if err != nil {
		return nil, err
	}
	result := inspection{Name: request.Name, Machine: agent.Machine, CLI: agent.CLI}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		if action == "doctor" {
			result.Findings = []finding{{"registration", "needs_person", "credentials are revoked; onboard again"}}
		}
		return result, nil
	}
	reply, step := s.machineCall(ctx, agent.Machine, map[string]string{"action": action, "name": request.Name})
	if reply == nil {
		detail := "connector on " + agent.Machine + " is not answering (" + step + "); start its csl connector"
		if action == "doctor" {
			result.Findings = []finding{{"connector", "needs_person", detail}}
		} else {
			result.Inspect = json.RawMessage(`{"adapter":"connector_down"}`)
		}
		return result, nil
	}
	if action == "inspect" {
		result.Inspect = reply["inspect"]
		return result, nil
	}
	var report struct {
		Inspect  json.RawMessage `json:"inspect"`
		Findings []finding       `json:"findings"`
	}
	if err := json.Unmarshal(reply["doctor"], &report); err != nil {
		return nil, errors.New("invalid machine doctor reply")
	}
	result.Inspect, result.Findings = report.Inspect, report.Findings
	return result, nil
}

// machineCall sends one request to a machine adapter and returns its reply
// fields when it answered ready, or the failure step.
func (s *Service) machineCall(ctx context.Context, machine string, request any) (map[string]json.RawMessage, string) {
	if s.config.ProvisionConn == nil || !provisionMachineName.MatchString(machine) {
		return nil, "machine_adapter"
	}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, "encode"
	}
	for {
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		response, err := s.config.ProvisionConn.RequestWithContext(call, s.subject("adapter."+machine+".provision"), body)
		cancel()
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, "machine_unreachable"
		}
		if err != nil {
			return nil, "provisioning_unconfirmed"
		}
		var reply map[string]json.RawMessage
		var state struct{ State, Step string }
		if json.Unmarshal(response.Data, &reply) != nil || json.Unmarshal(response.Data, &state) != nil {
			return nil, "machine_reply"
		}
		if state.State == "ready" {
			return reply, ""
		}
		if state.Step != "machine_busy" {
			return nil, state.Step
		}
		select {
		case <-ctx.Done():
			return nil, "machine_busy"
		case <-time.After(500 * time.Millisecond):
		}
	}
}
