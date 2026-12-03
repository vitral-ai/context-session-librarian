package control

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const machineSeenKey = "telemetry.machine-seen"

type MachineAge struct {
	Machine    string  `json:"machine"`
	AgeMinutes float64 `json:"age_minutes"`
}

type machineSeenState struct {
	Seen       map[string]time.Time `json:"seen"`
	ObservedAt time.Time            `json:"observed_at"`
	WallAt     time.Time            `json:"wall_at"`
	Clock      leaseStamp           `json:"clock"`
}

type receiverActivity struct {
	waiting bool
	last    time.Time
}

type MachineTelemetry struct {
	Machines     []MachineAge    `json:"machines"`
	Outages      []MachineOutage `json:"outages,omitempty"`
	OutageEvents []OutageEvent   `json:"outage_events,omitempty"`
}

func (s *Service) SampleMachineTelemetry(ctx context.Context, now time.Time) (MachineTelemetry, error) {
	defer s.lockScheduled("telemetry_sample")()

	var state outageState
	var revision uint64
	var latchErr error
	if s.config.EnableOutageLatch {
		state, revision, latchErr = s.readOutages(ctx)
	}
	ages, pulls, ageErr := s.machineAges(ctx, now)
	sample := MachineTelemetry{Machines: ages}
	if !s.config.EnableOutageLatch || latchErr != nil {
		return sample, errors.Join(ageErr, latchErr)
	}
	if ageErr == nil && state.observe(ages, pulls, now) {
		if err := writeState(ctx, s.state, machineOutagesKey, state, revision); err != nil {
			// Read back after an ambiguous write. Never publish an assumed
			// transition or a stale healthy state after a committed write.
			persisted, _, readErr := s.readOutages(ctx)
			if readErr == nil {
				sample.Outages, sample.OutageEvents = persisted.projection()
			}
			return sample, errors.Join(err, readErr)
		}
	}
	sample.Outages, sample.OutageEvents = state.projection()
	return sample, ageErr
}

// Receiver activity is independent of ordinary sender traffic and the worker
// status synthesized for coordinator digests.
func (s *Service) machineAges(ctx context.Context, now time.Time) ([]MachineAge, map[string]bool, error) {
	active := make(map[string]string)
	err := s.visitSnapshot(ctx, "agent.*", func(entry jetstream.KeyValueEntry) error {
		var agent Agent
		if err := json.Unmarshal(entry.Value(), &agent); err != nil {
			return err
		}
		name := strings.TrimPrefix(entry.Key(), "agent.")
		machine := agent.Machine
		if mapped := s.config.TelemetryPlacement[name]; mapped != "" {
			machine = mapped
		}
		if machine != "laptop" && machine != "threadripper" {
			return nil
		}
		eligible, err := s.deliveryAgent(ctx, name)
		if eligible {
			active[name] = machine
		}
		return err
	})
	if err != nil {
		return nil, nil, err
	}

	current := make(map[string]receiverActivity)
	consumers := s.stream.ListConsumers(ctx)
	for info := range consumers.Info() {
		name := strings.TrimPrefix(info.Name, "agent-")
		machine := active[name]
		if machine == "" || info.Name != "agent-"+name ||
			info.Config.FilterSubject != s.subject("agent."+name+".inbox") {
			continue
		}
		observation := current[machine]
		observation.waiting = observation.waiting || info.NumWaiting > 0
		for _, last := range []*time.Time{info.Delivered.Last, info.AckFloor.Last} {
			if last != nil && !last.After(now) {
				observation.last = later(observation.last, *last)
			}
		}
		current[machine] = observation
	}
	if err := consumers.Err(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	drains, drainRevision, err := s.readDrains(ctx)
	if err != nil {
		return nil, nil, err
	}
	var drainAt time.Time
	if len(drains.Machines) != 0 {
		observation, err := s.observeLease(ctx, &drains, &drainRevision)
		if err != nil {
			return nil, nil, err
		}
		drainAt = observation.at
	}
	state, revision, err := readState[machineSeenState](ctx, s.state, machineSeenKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, nil, err
	}
	if state.Seen == nil {
		state.Seen = make(map[string]time.Time)
	}
	stamp, err := s.leaseStamp()
	if err != nil {
		return nil, nil, err
	}
	// Advance through wall corrections on the same boot. Across boots, keep
	// the durable floor and start counting elapsed time from the new sample.
	at := later(now, state.ObservedAt)
	if stamp.Epoch == state.Clock.Epoch && stamp.Elapsed >= state.Clock.Elapsed {
		at = state.ObservedAt.Add(stamp.Elapsed - state.Clock.Elapsed)
	}
	ages := make([]MachineAge, 0, 2)
	pulls := make(map[string]bool)
	for _, machine := range []string{"laptop", "threadripper"} {
		next := state.Seen[machine]
		activity := current[machine]
		switch {
		case activity.waiting:
			next = at
		case activity.last.After(state.WallAt):
			// A historical broker timestamp at or behind our last wall
			// observation cannot clear an age after a clock correction.
			next = later(next, at.Add(-now.Sub(activity.last)))
		}
		if next.IsZero() {
			next = at
		}
		state.Seen[machine] = next
		if !drains.Machines[machine].active(drainAt) {
			ages = append(ages, MachineAge{machine, at.Sub(next).Minutes()})
			pulls[machine] = activity.waiting
		}
	}
	state.ObservedAt, state.WallAt, state.Clock = at, later(state.WallAt, now), stamp
	if err := writeState(ctx, s.state, machineSeenKey, state, revision); err != nil {
		return nil, nil, err
	}
	return ages, pulls, nil
}
