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
	Clock      leaseStamp             `json:"clock,omitzero"`
	Quarantine leaseStamp             `json:"quarantine,omitzero"`
}

type leaseStamp struct {
	Epoch   string        `json:"epoch"`
	Elapsed time.Duration `json:"elapsed_ns"`
}

func (s *Service) leaseStamp() (leaseStamp, error) {
	if s.leaseClock != nil {
		return s.leaseClock()
	}
	return runtimeLeaseStamp()
}

type drainObservation struct {
	at        time.Time
	stamp     leaseStamp
	uncertain bool
}

// An elapsed-clock epoch survives a control restart but changes across boots.
// Where elapsed time is unknown, no new stop or extension is authorized.
func (s *Service) observeLease(ctx context.Context, state *drainState, revision *uint64) (drainObservation, error) {
	stamp, err := s.leaseStamp()
	if err != nil {
		return drainObservation{}, err
	}
	if state.Clock.Epoch == stamp.Epoch && stamp.Elapsed >= state.Clock.Elapsed {
		return drainObservation{at: state.ObservedAt.Add(stamp.Elapsed - state.Clock.Elapsed), stamp: stamp}, nil
	}
	for _, record := range state.Machines {
		if !record.active(state.ObservedAt) {
			continue
		}
		if state.Quarantine.Epoch != stamp.Epoch || stamp.Elapsed < state.Quarantine.Elapsed {
			state.Quarantine = stamp
			*revision, err = s.writeDrains(ctx, *state, *revision)
			if err != nil {
				return drainObservation{}, err
			}
		}
		if stamp.Elapsed-state.Quarantine.Elapsed < maxDrain {
			return drainObservation{at: state.ObservedAt, stamp: state.Clock, uncertain: true}, nil
		}
		// Even a lease granted immediately before the clock changed
		// has now had its full local restart window.
		return drainObservation{at: later(s.clock().UTC(), state.ObservedAt.Add(maxDrain)), stamp: stamp}, nil
	}
	return drainObservation{at: later(s.clock().UTC(), state.ObservedAt), stamp: stamp}, nil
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

// A receipt must never expose an observation that a restarted control could
// forget. Checkpoint time only for a fleet that has a recorded lease.
func (s *Service) drainReply(ctx context.Context, state drainState, revision uint64, machine string, observed drainObservation) (drainReceipt, error) {
	if len(state.Machines) != 0 && (observed.at.After(state.ObservedAt) || observed.stamp != state.Clock) {
		state.ObservedAt, state.Clock = observed.at, observed.stamp
		state.Quarantine = leaseStamp{}
		if _, err := s.writeDrains(ctx, state, revision); err != nil {
			return drainReceipt{}, err
		}
	}
	return state.Machines[machine].receipt(machine, observed.at), nil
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
	observed, err := s.observeLease(ctx, &state, &revision)
	if err != nil {
		return empty, err
	}
	if observed.uncertain && request.Mode != "release" {
		return empty, &apiError{"clock_uncertain", "drain expiry cannot be verified after the elapsed clock changed"}
	}
	now := observed.at
	record := state.Machines[request.Machine]
	if request.Mode == "status" {
		return s.drainReply(ctx, state, revision, request.Machine, observed)
	}
	if request.Mode == "release" {
		if record.ID != request.ID {
			return empty, forbidden("drain lease no longer matches this machine")
		}
		if record.Released {
			return s.drainReply(ctx, state, revision, request.Machine, observed)
		}
		record.Released = true
		return s.saveDrain(ctx, request, actor, record, state, revision, observed)
	}

	until := request.Until.UTC()
	switch request.Mode {
	case "acquire":
		if record.ID == request.ID {
			if !record.AcquiredUntil.Equal(until) {
				return empty, invalid("drain lease ID is bound to a different deadline")
			}
			return s.drainReply(ctx, state, revision, request.Machine, observed)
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
			return s.drainReply(ctx, state, revision, request.Machine, observed)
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
	return s.saveDrain(ctx, request, actor, record, state, revision, observed)
}

func (s *Service) saveDrain(ctx context.Context, request adminRequest, actor string, record drainRecord, state drainState, revision uint64, observed drainObservation) (drainReceipt, error) {
	if state.Machines == nil {
		state.Machines = make(map[string]drainRecord)
	}
	state.Machines[request.Machine] = record
	for id, until := range state.Retired {
		if !observed.at.Before(until) {
			delete(state.Retired, id)
		}
	}
	state.ObservedAt, state.Clock = observed.at, observed.stamp
	if !observed.uncertain {
		state.Quarantine = leaseStamp{}
	}
	revision, err := s.writeDrains(ctx, state, revision)
	if err != nil {
		return drainReceipt{}, err
	}
	s.config.Logger.Info("control drain lease", "tenant", s.config.Tenant, "actor", actor,
		"action", request.Mode, "machine", request.Machine, "lease_id", record.ID, "force", request.Force,
		"expires_at", record.ExpiresAt)
	if observed.uncertain {
		return record.receipt(request.Machine, observed.at), nil
	}
	current, err := s.observeLease(ctx, &state, &revision)
	if err != nil {
		return drainReceipt{}, err
	}
	if current.uncertain {
		return drainReceipt{}, &apiError{"clock_uncertain", "drain elapsed clock changed during the request"}
	}
	return s.drainReply(ctx, state, revision, request.Machine, current)
}
