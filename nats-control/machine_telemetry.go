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

// MachineAges measures receiver activity, independent of ordinary sender
// traffic and the worker status synthesized for coordinator digests.
func (s *Service) MachineAges(ctx context.Context, now time.Time) ([]MachineAge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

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
		return nil, err
	}

	current := make(map[string]time.Time)
	consumers := s.stream.ListConsumers(ctx)
	for info := range consumers.Info() {
		name := strings.TrimPrefix(info.Name, "agent-")
		machine := active[name]
		if machine == "" || info.Name != "agent-"+name ||
			info.Config.FilterSubject != s.subject("agent."+name+".inbox") {
			continue
		}
		if info.NumWaiting > 0 {
			current[machine] = now
			continue
		}
		for _, last := range []*time.Time{info.Delivered.Last, info.AckFloor.Last} {
			if last != nil {
				current[machine] = later(current[machine], *last)
			}
		}
	}
	if err := consumers.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	drains, drainRevision, err := s.readDrains(ctx)
	if err != nil {
		return nil, err
	}
	var drainAt time.Time
	if len(drains.Machines) != 0 {
		observation, err := s.observeLease(ctx, &drains, &drainRevision)
		if err != nil {
			return nil, err
		}
		drainAt = observation.at
	}
	seen, revision, err := readState[map[string]time.Time](ctx, s.state, machineSeenKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if seen == nil {
		seen = make(map[string]time.Time)
	}
	var changed bool
	ages := make([]MachineAge, 0, 2)
	for _, machine := range []string{"laptop", "threadripper"} {
		next := later(seen[machine], current[machine])
		if next.IsZero() {
			next = now
		}
		if !next.Equal(seen[machine]) {
			seen[machine], changed = next, true
		}
		if !drains.Machines[machine].active(drainAt) {
			ages = append(ages, MachineAge{machine, max(0, now.Sub(next).Minutes())})
		}
	}
	if changed {
		if err := writeState(ctx, s.state, machineSeenKey, seen, revision); err != nil {
			return nil, err
		}
	}
	return ages, nil
}
