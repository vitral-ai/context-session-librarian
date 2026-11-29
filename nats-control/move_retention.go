package control

import (
	"context"
	"errors"
	"regexp"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

var moveTranscriptHash = regexp.MustCompile(`^[0-9a-f]{64}$`)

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
	Thread      string `json:"thread"`
	Transcript  string `json:"transcript"`
}

// recordMoveRetention runs under the control lock, before any transcript export.
func (s *Service) recordMoveRetention(ctx context.Context, request adminRequest, actor string) (moveRetentionReceipt, error) {
	var empty moveRetentionReceipt
	if !messageID.MatchString(request.ID) || !isRegisteredName(request.Name) ||
		!messageID.MatchString(request.Thread) || !moveTranscriptHash.MatchString(request.Transcript) {
		return empty, invalid("move retention requires operation and thread UUIDs, an agent and a transcript fingerprint")
	}
	agent, _, err := readState[Agent](ctx, s.state, "agent."+request.Name)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return empty, forbidden("agent is not enrolled on the move source")
	}
	if err != nil {
		return empty, err
	}
	if err := s.activeAgent(ctx, request.Name); err != nil {
		return empty, err
	}
	receipt := moveRetentionReceipt{ID: request.ID, State: "recorded", Actor: actor, Audit: "retain-secret-findings by " + actor}
	record := moveRetentionAudit{moveRetentionReceipt: receipt, Name: request.Name,
		FromMachine: request.FromMachine, Machine: request.Machine, Thread: request.Thread, Transcript: request.Transcript}
	if err := s.validateMoveRetention(ctx, agent, record); err != nil {
		return empty, err
	}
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

func (s *Service) moveRetention(ctx context.Context, caller string, agent Agent, body []byte) (moveRetentionAudit, error) {
	var request struct {
		ID string `json:"id"`
	}
	var empty moveRetentionAudit
	if err := decode(body, &request); err != nil {
		return empty, err
	}
	if !messageID.MatchString(request.ID) {
		return empty, invalid("move retention requires an operation UUID")
	}
	record, _, err := readState[moveRetentionAudit](ctx, s.state, "move-retention."+request.ID)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && record.Name != caller) {
		return empty, missing("move retention audit not found")
	}
	if err != nil {
		return empty, err
	}
	if err := s.validateMoveRetention(ctx, agent, record); err != nil {
		return empty, err
	}
	return record, nil
}

func (s *Service) validateMoveRetention(ctx context.Context, agent Agent, record moveRetentionAudit) error {
	// The direct move operator supports only these two locally configured SSH endpoints.
	ownedMachines := []string{"laptop", "threadripper"}
	if record.FromMachine == record.Machine || !slices.Contains(ownedMachines, record.FromMachine) ||
		!slices.Contains(ownedMachines, record.Machine) {
		return forbidden("move retention requires distinct owned machines")
	}
	if s.config.ProvisionConn == nil || s.config.RevokeUsers == nil || !slices.Contains(s.config.RebindMachines, record.Machine) {
		return forbidden("move destination is not enabled for rebind")
	}
	if agent.Machine != record.FromMachine {
		return forbidden("agent is not enrolled on the move source")
	}
	if blocked, err := s.rebindBlocksIssuance(ctx, record.Name, agent); err != nil {
		return err
	} else if blocked {
		return forbidden("another rebind already fences this agent")
	}
	if _, err := s.state.Get(ctx, "rebind."+record.ID); err == nil {
		return invalid("move operation already reached rebind")
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	return nil
}
