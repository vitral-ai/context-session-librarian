package control

import (
	"context"
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

type moveRetentionReceipt struct {
	ID    string `json:"id"`
	State string `json:"state"`
	Actor string `json:"actor"`
	Audit string `json:"audit"`
}

type moveRetentionAudit struct {
	moveRetentionReceipt
	Name        string `json:"name"`
	FromMachine string `json:"from_machine"`
	Machine     string `json:"machine"`
}

// recordMoveRetention runs under the control lock, before any transcript export.
func (s *Service) recordMoveRetention(ctx context.Context, request adminRequest, actor string) (moveRetentionReceipt, error) {
	var empty moveRetentionReceipt
	if !messageID.MatchString(request.ID) || !isRegisteredName(request.Name) {
		return empty, invalid("move retention requires an operation UUID and agent")
	}
	// The direct move operator supports only these two locally configured SSH endpoints.
	ownedMachines := []string{"laptop", "threadripper"}
	if request.FromMachine == request.Machine || !slices.Contains(ownedMachines, request.FromMachine) ||
		!slices.Contains(ownedMachines, request.Machine) {
		return empty, forbidden("move retention requires distinct owned machines")
	}
	if s.config.ProvisionConn == nil || s.config.RevokeUsers == nil || !slices.Contains(s.config.RebindMachines, request.Machine) {
		return empty, forbidden("move destination is not enabled for rebind")
	}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && agent.Machine != request.FromMachine) {
		return empty, forbidden("agent is not enrolled on the move source")
	}
	if err != nil {
		return empty, err
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return empty, err
	}
	if blocked, err := s.rebindBlocksIssuance(ctx, request.Name, agent); err != nil {
		return empty, err
	} else if blocked {
		return empty, forbidden("another rebind already fences this agent")
	}
	if _, err := s.state.Get(ctx, "rebind."+request.ID); err == nil {
		return empty, invalid("move operation already reached rebind")
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return empty, err
	}

	receipt := moveRetentionReceipt{ID: request.ID, State: "recorded", Actor: actor, Audit: "retain-secret-findings by " + actor}
	record := moveRetentionAudit{moveRetentionReceipt: receipt, Name: request.Name,
		FromMachine: request.FromMachine, Machine: request.Machine}
	key := "move-retention." + request.ID
	existing, _, err := readState[moveRetentionAudit](ctx, s.state, key)
	replay := err == nil
	switch {
	case replay && existing != record:
		return empty, invalid("move retention operation ID is bound to different inputs")
	case errors.Is(err, jetstream.ErrKeyNotFound):
		if err := writeState(ctx, s.state, key, record, 0); err != nil {
			return empty, err
		}
	case err != nil:
		return empty, err
	}
	s.config.Logger.Info(record.Audit, "tenant", s.config.Tenant, "actor", actor,
		"agent", record.Name, "operation_id", record.ID, "from_machine", record.FromMachine,
		"machine", record.Machine, "replay", replay)
	return receipt, nil
}
