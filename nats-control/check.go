package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type checkRequest struct {
	ID           string `json:"id,omitempty"`
	To           string `json:"to,omitempty"`
	Machine      string `json:"machine,omitempty"`
	pairRevision uint64
}

type checkReceipt struct {
	deliveryReceipt
	Step string `json:"step,omitempty"`
}

func (s *Service) check(ctx context.Context, caller string, agent Agent, body []byte) (any, error) {
	var request checkRequest
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	return s.performCheck(ctx, caller, agent, request)
}

func (s *Service) checkScope(ctx context.Context, caller string, agent Agent, name string, target Agent) (bool, error) {
	if caller == "owner" || caller == name || (agent.Role == "orchestrator" && slices.Contains(target.Coordinators, caller)) {
		return true, nil
	}
	allowed, _, _, err := s.pairAllowed(ctx, caller, name)
	return allowed, err
}

func (s *Service) performCheck(ctx context.Context, caller string, agent Agent, req checkRequest) (any, error) {
	if req.ID == "" {
		if req.To != "" || (req.Machine != "" && !machineName.MatchString(req.Machine)) {
			return nil, invalid("check discovery accepts an optional machine")
		}
		type endpoint struct {
			Name    string `json:"name"`
			Machine string `json:"machine"`
		}
		agents := make([]endpoint, 0)
		err := s.visitSnapshot(ctx, "agent.*", func(entry jetstream.KeyValueEntry) error {
			var target Agent
			if err := json.Unmarshal(entry.Value(), &target); err != nil {
				return err
			}
			if req.Machine != "" && target.Machine != req.Machine {
				return nil
			}
			name := strings.TrimPrefix(entry.Key(), "agent.")
			active, err := s.deliveryAgent(ctx, name)
			if err != nil || !active {
				return err
			}
			allowed, err := s.checkScope(ctx, caller, agent, name, target)
			if allowed {
				agents = append(agents, endpoint{name, target.Machine})
			}
			return err
		})
		slices.SortFunc(agents, func(a, b endpoint) int { return strings.Compare(a.Name, b.Name) })
		return struct {
			Agents []endpoint `json:"agents"`
		}{agents}, err
	}
	if req.Machine != "" || !messageID.MatchString(req.ID) || (req.To != "" && !isRegisteredName(req.To)) {
		return nil, invalid("check requires a message ID and optional registered target")
	}
	key := "message." + req.ID
	record, revision, err := readState[messageRecord](ctx, s.state, key)
	switch {
	case err == nil:
		if record.CheckCaller != caller || record.CheckPairRevision != req.pairRevision ||
			(req.To != "" && req.To != record.Envelope.To) {
			return nil, missing("check unavailable")
		}
	case !errors.Is(err, jetstream.ErrKeyNotFound):
		return nil, err
	case req.To == "":
		return nil, missing("check unavailable")
	default:
		target, _, err := readState[Agent](ctx, s.state, "agent."+req.To)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				return nil, missing("check target unavailable")
			}
			return nil, err
		}
		if err := s.activeAgent(ctx, req.To); err != nil {
			return nil, err
		}
		scopeCaller := caller
		if req.pairRevision != 0 {
			// The owner path already validated the exact directional grant.
			scopeCaller = "owner"
		}
		allowed, err := s.checkScope(ctx, scopeCaller, agent, req.To, target)
		if err != nil {
			return nil, err
		}
		if !allowed {
			return nil, forbidden("check target is outside your scope")
		}
		if err := s.checkArchiveID(ctx, req.ID); err != nil {
			return nil, err
		}
		now := s.acceptanceTime()
		if err := s.admitRate(ctx, now); err != nil {
			return nil, err
		}
		env := serviceEnvelope(req.ID, req.To, "check", "CSL delivery check.", now)
		record = messageRecord{Envelope: env, AcceptedAt: now, ReadyAt: now,
			CheckCaller: caller, CheckPairRevision: req.pairRevision}
		if req.pairRevision != 0 {
			// Older writers skip future-ready records. Only a writer that
			// understands the exact pair fence may recover this publication.
			record.ReadyAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
		}
		revision, err = s.writeExpiring(ctx, key, record, 0, messageAge)
		if err != nil {
			return nil, err
		}
	}
	if record.Sequence == 0 {
		if req.pairRevision != 0 {
			state, _, err := readState[messageState](ctx, s.state, "msg."+req.ID)
			if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return nil, err
			}
			if state.State == "dropped" || state.State == "refused" {
				return s.readCheckReceipt(ctx, record)
			}
		}
		if err := s.activeAgent(ctx, record.Envelope.To); err != nil {
			return nil, err
		}
		if err := s.ensureMessageState(ctx, record); err != nil {
			return nil, err
		}
		sequence, err := s.recoverPublication(ctx, messageEntry{record, revision})
		if err != nil {
			return nil, err
		}
		if sequence == 0 {
			if err := s.publishRecord(ctx, record, revision); err != nil {
				return nil, err
			}
		}
	}
	return s.readCheckReceipt(ctx, record)
}

const channelCheckPrefix = "comms-channel:"

// commsChannelCheck runs under the owner control mutex and uses the normal
// directional pair record before sending a model-free check to the recipient.
func (s *Service) commsChannelCheck(ctx context.Context, from, to, id string) (any, error) {
	if !isRegisteredName(from) || !isRegisteredName(to) || from == to {
		return nil, invalid("channel check requires distinct agents")
	}
	var unavailable error
	for _, name := range []string{from, to} {
		agent, _, err := s.controlAgent(ctx, name)
		if err == nil && !agent.conversational() {
			err = forbidden("channel endpoint is not a conversational agent")
		}
		if err != nil {
			var rejection *apiError
			if id != "" || !errors.As(err, &rejection) {
				return nil, err
			}
			unavailable = err
			break
		}
	}
	allowed, revision, pending, err := s.pairAllowed(ctx, from, to)
	if err != nil {
		return nil, err
	}
	if unavailable != nil {
		// The owner CLI verifies removals after the mirrored pair write.
		// Report a denial for an inactive endpoint only when the persisted
		// channel is closed and the direction is actually denied.
		if allowed || pending {
			return nil, unavailable
		}
		channel, _, err := readState[channelRecord](ctx, s.state, channelKey(from, to))
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, unavailable
		}
		if err != nil {
			return nil, err
		}
		if channel.State != "closed" {
			return nil, unavailable
		}
	}
	if id == "" {
		return struct {
			From    string `json:"from"`
			To      string `json:"to"`
			Allowed bool   `json:"allowed"`
			Pending bool   `json:"pending"`
		}{from, to, allowed, pending}, nil
	}
	if !allowed || pending || revision == 0 {
		return nil, forbidden("channel direction is not allowed")
	}
	return s.performCheck(ctx, channelCheckPrefix+from, Agent{}, checkRequest{ID: id, To: to, pairRevision: revision})
}

func (s *Service) readCheckReceipt(ctx context.Context, record messageRecord) (checkReceipt, error) {
	id := record.Envelope.ID
	state, _, err := readState[messageState](ctx, s.state, "msg."+id)
	if err != nil {
		return checkReceipt{}, err
	}
	step, _, err := readState[string](ctx, s.state, "check-failed."+id)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return checkReceipt{}, err
	}
	result := checkReceipt{record.receipt(state.State, state.timestamps(record.AcceptedAt)), step}
	if step != "" {
		result.State = "failed"
	}
	return result, nil
}

func (s *Service) checkResult(ctx context.Context, caller string, body []byte) (any, error) {
	var req struct {
		ID    string `json:"id"`
		State string `json:"state"`
		Step  string `json:"step,omitempty"`
	}
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	isFailureStep := req.Step == "agent_not_loaded" || req.Step == "adapter_down" ||
		req.Step == "no_reply" || req.Step == "hierarchy_instructions_missing" ||
		req.Step == windowDuplicate || req.Step == windowMissing || req.Step == "reopen_required"
	if !messageID.MatchString(req.ID) ||
		!((req.State == "replied" && req.Step == "") || (req.State == "failed" && isFailureStep)) {
		return nil, invalid("invalid delivery check outcome")
	}
	record, _, err := readState[messageRecord](ctx, s.state, "message."+req.ID)
	if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && (record.CheckCaller == "" || record.Envelope.To != caller || record.Sequence == 0)) {
		return nil, missing("check unavailable")
	}
	if err != nil {
		return nil, err
	}
	result, err := s.readCheckReceipt(ctx, record)
	if err != nil || result.State == "failed" || result.State == "replied" {
		return result, err
	}
	if result.Times["delivered"].IsZero() {
		return nil, invalid("check must be delivered before reporting an outcome")
	}
	if result.Times["acked"].IsZero() {
		return nil, invalid("check must be acknowledged before reporting an outcome")
	}
	if req.State == "replied" {
		return s.recordMessageProgress(ctx, record, "replied", s.clock().UTC())
	}
	ttl := max(time.Second, record.AcceptedAt.Add(messageAge).Sub(s.clock()))
	if _, err := s.writeExpiring(ctx, "check-failed."+req.ID, req.Step, 0, ttl); err != nil {
		return nil, err
	}
	result.State, result.Step = "failed", req.Step
	return result, nil
}
