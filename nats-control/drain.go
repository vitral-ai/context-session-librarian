package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	drainKey = "drain.leases"
	maxDrain = 30 * time.Minute
)

type drainRecord struct {
	ID            string    `json:"id"`
	AcquiredUntil time.Time `json:"acquired_until"`
	ExpiresAt     time.Time `json:"expires_at"`
	Released      bool      `json:"released,omitempty"`
}

func (r drainRecord) active(now time.Time) bool {
	return r.ID != "" && !r.Released && now.Before(r.ExpiresAt)
}

type drainState struct {
	Machines   map[string]drainRecord `json:"machines"`
	Retired    map[string]time.Time   `json:"retired,omitempty"`
	ObservedAt time.Time              `json:"observed_at,omitzero"`
}

type leaseClock struct {
	wall   time.Time
	steady time.Time
}

// Preserve elapsed time across a local wall-clock rollback and restore the
// durable lower bound on restart before making another lease decision.
func (s *Service) drainTime(floor time.Time) time.Time {
	wall, steady := s.clock().UTC(), time.Now()
	anchor := s.drainClock
	if wall.Before(anchor.wall) {
		wall = anchor.wall.Add(steady.Sub(anchor.steady))
	}
	if wall.Before(floor) {
		wall = floor
	}
	if wall.After(anchor.wall) || anchor.steady.IsZero() {
		s.drainClock = leaseClock{wall, steady}
	}
	return wall
}

type drainReceipt struct {
	Machine   string    `json:"machine"`
	ID        string    `json:"id,omitempty"`
	State     string    `json:"state"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
	Now       time.Time `json:"now"`
}

func (r drainRecord) receipt(machine string, now time.Time) drainReceipt {
	state := "idle"
	switch {
	case r.active(now):
		state = "active"
	case r.Released:
		state = "released"
	case r.ID != "":
		state = "expired"
	}
	return drainReceipt{machine, r.ID, state, r.ExpiresAt, now}
}

func (s *Service) readDrains(ctx context.Context) (drainState, uint64, error) {
	state, revision, err := readState[drainState](ctx, s.state, drainKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		err = nil
	}
	return state, revision, err
}

func (s *Service) writeDrains(ctx context.Context, state drainState, revision uint64) (uint64, error) {
	value, err := json.Marshal(state)
	if err != nil {
		return 0, err
	}
	if revision == 0 {
		return s.state.Create(ctx, drainKey, value)
	}
	return s.state.Update(ctx, drainKey, value, revision)
}

// A status read normally writes nothing. Before exposing the first terminal
// expiry it commits its observation, so a restart cannot resurrect the lease.
func (s *Service) observeDrainTime(ctx context.Context, state *drainState, revision *uint64) (time.Time, error) {
	now := s.drainTime(state.ObservedAt)
	for _, record := range state.Machines {
		if record.active(state.ObservedAt) && !record.active(now) {
			state.ObservedAt = now
			var err error
			*revision, err = s.writeDrains(ctx, *state, *revision)
			return now, err
		}
	}
	return now, nil
}

// Both machines share a CAS record and all mutations run under the control lock.
func (s *Service) drainLease(ctx context.Context, request adminRequest, actor string) (drainReceipt, error) {
	var empty drainReceipt
	if request.Machine != "laptop" && request.Machine != "threadripper" {
		return empty, invalid("a known connector machine is required")
	}
	if request.Force && actor != "owner" {
		return empty, forbidden("only the owner may force a drain")
	}
	switch request.Mode {
	case "status", "release":
		if !request.Until.IsZero() || request.Force || (request.Mode == "status" && request.ID != "") {
			return empty, invalid("unexpected drain status or release fields")
		}
	case "acquire", "renew":
		if request.Until.IsZero() {
			return empty, invalid("a fixed drain deadline is required")
		}
	default:
		return empty, invalid("unsupported drain mode")
	}
	if request.Mode != "status" && !messageID.MatchString(request.ID) {
		return empty, invalid("an exact drain lease UUID is required")
	}

	state, revision, err := s.readDrains(ctx)
	if err != nil {
		return empty, err
	}
	now, err := s.observeDrainTime(ctx, &state, &revision)
	if err != nil {
		return empty, err
	}
	record := state.Machines[request.Machine]
	if request.Mode == "status" {
		return record.receipt(request.Machine, now), nil
	}
	if request.Mode == "release" {
		if record.ID != request.ID {
			return empty, forbidden("drain lease no longer matches this machine")
		}
		if record.Released {
			return record.receipt(request.Machine, now), nil
		}
		record.Released = true
		return s.saveDrain(ctx, request, actor, record, state, revision, now)
	}

	until := request.Until.UTC()
	switch request.Mode {
	case "acquire":
		if record.ID == request.ID {
			if !record.AcquiredUntil.Equal(until) {
				return empty, invalid("drain lease ID is bound to a different deadline")
			}
			return record.receipt(request.Machine, now), nil
		}
		if record.active(now) {
			return empty, forbidden("this machine already has an active drain lease")
		}
		if _, retired := state.Retired[request.ID]; retired {
			return empty, forbidden("drain lease ID has been superseded")
		}
	case "renew":
		if record.ID != request.ID || !record.active(now) {
			return empty, forbidden("an active exact drain lease is required to renew")
		}
		if record.ExpiresAt.Equal(until) {
			return record.receipt(request.Machine, now), nil
		}
		if !until.After(record.ExpiresAt) {
			return empty, invalid("drain renewal must extend the lease")
		}
	}
	if !until.After(now) || until.After(now.Add(maxDrain)) {
		return empty, invalid("drain deadline must be in the next 30 minutes")
	}
	for machine, other := range state.Machines {
		if machine == request.Machine {
			continue
		}
		if other.ID == request.ID {
			return empty, invalid("drain lease ID is bound to a different machine")
		}
		if other.active(now) && !request.Force {
			return empty, forbidden("another machine has an active drain lease: " + machine)
		}
	}
	if request.Mode == "acquire" {
		if record.ID != "" && now.Before(record.AcquiredUntil) {
			if state.Retired == nil {
				state.Retired = make(map[string]time.Time)
			}
			state.Retired[record.ID] = record.AcquiredUntil
		}
		record = drainRecord{ID: request.ID, AcquiredUntil: until}
	}
	record.ExpiresAt = until
	return s.saveDrain(ctx, request, actor, record, state, revision, now)
}

func (s *Service) saveDrain(ctx context.Context, request adminRequest, actor string, record drainRecord, state drainState, revision uint64, now time.Time) (drainReceipt, error) {
	if state.Machines == nil {
		state.Machines = make(map[string]drainRecord)
	}
	state.Machines[request.Machine] = record
	for id, until := range state.Retired {
		if !now.Before(until) {
			delete(state.Retired, id)
		}
	}
	state.ObservedAt = now
	revision, err := s.writeDrains(ctx, state, revision)
	if err != nil {
		return drainReceipt{}, err
	}
	s.config.Logger.Info("control drain lease", "tenant", s.config.Tenant, "actor", actor,
		"action", request.Mode, "machine", request.Machine, "lease_id", record.ID, "force", request.Force,
		"expires_at", record.ExpiresAt)
	observed, err := s.observeDrainTime(ctx, &state, &revision)
	if err != nil {
		return drainReceipt{}, err
	}
	return record.receipt(request.Machine, observed), nil
}
