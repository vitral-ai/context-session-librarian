package control

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const machineOutagesKey = "telemetry.machine-outages"

type MachineOutage struct {
	Machine string `json:"machine"`
	Latched int    `json:"latched"`
}

type OutageEvent struct {
	ID         string    `json:"id"`
	Machine    string    `json:"machine"`
	Generation uint64    `json:"generation"`
	State      string    `json:"state"`
	OccurredAt time.Time `json:"occurred_at"`
}

type outageRecord struct {
	Latched    bool          `json:"latched"`
	Generation uint64        `json:"generation"`
	Pending    []OutageEvent `json:"pending,omitempty"`
}

type outageState map[string]outageRecord

func (state outageState) observe(ages []MachineAge, pulls map[string]bool, now time.Time) bool {
	changed := false
	for _, age := range ages {
		record, exists := state[age.Machine]
		if !exists {
			changed = true
		}
		var transition string
		switch {
		case !record.Latched && age.AgeMinutes >= 5:
			record.Latched = true
			record.Generation++
			transition = "offline"
		case record.Latched && pulls[age.Machine]:
			record.Latched = false
			transition = "recovered"
		}
		if transition != "" {
			record.Pending = append(record.Pending, OutageEvent{
				ID: randomID(), Machine: age.Machine, Generation: record.Generation,
				State: transition, OccurredAt: now.UTC(),
			})
			changed = true
		}
		state[age.Machine] = record
	}
	return changed
}

func (state outageState) projection() ([]MachineOutage, []OutageEvent) {
	var outages []MachineOutage
	var events []OutageEvent
	for _, machine := range []string{"laptop", "threadripper"} {
		record, exists := state[machine]
		if !exists {
			continue
		}
		reading := MachineOutage{Machine: machine}
		if record.Latched {
			reading.Latched = 1
		}
		outages = append(outages, reading)
		if len(record.Pending) != 0 {
			events = append(events, record.Pending[0])
		}
	}
	return outages, events
}

func (s *Service) readOutages(ctx context.Context) (outageState, uint64, error) {
	state, revision, err := readState[outageState](ctx, s.state, machineOutagesKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		err = nil
	}
	if state == nil {
		state = make(outageState)
	}
	return state, revision, err
}

// AcknowledgeOutageEvents advances only the exact per-machine head after the
// publisher confirms ingestion. Lost acknowledgements replay the same UUID.
func (s *Service) AcknowledgeOutageEvents(ctx context.Context, events []OutageEvent) error {
	if len(events) == 0 {
		return nil
	}
	defer s.lockScheduled("outage_ack")()
	state, revision, err := s.readOutages(ctx)
	if err != nil {
		return err
	}
	changed := false
	for _, event := range events {
		record := state[event.Machine]
		if len(record.Pending) != 0 && record.Pending[0].ID == event.ID {
			record.Pending = record.Pending[1:]
			state[event.Machine] = record
			changed = true
		}
	}
	if changed {
		return writeState(ctx, s.state, machineOutagesKey, state, revision)
	}
	return nil
}
