package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	control "github.com/vitral-ai/context-session-librarian/nats-control"
)

func TestMachineTelemetryHeartbeatOnReadFailure(t *testing.T) {
	dir := t.TempDir()
	helper := filepath.Join(dir, "metrics-helper")
	failure := errors.New("read failed")
	event := control.OutageEvent{ID: "00000000-0000-4000-8000-000000000001", Machine: "laptop",
		Generation: 1, State: "offline", OccurredAt: time.Now().UTC().Truncate(time.Second)}
	collect := func(context.Context, time.Time) (control.MachineTelemetry, error) {
		return control.MachineTelemetry{
			Outages:      []control.MachineOutage{{Machine: "laptop", Latched: 1}},
			OutageEvents: []control.OutageEvent{event},
		}, failure
	}
	var ackCount int
	acknowledge := func(_ context.Context, events []control.OutageEvent) error {
		if len(events) != 1 || events[0] != event {
			t.Fatalf("wrong acknowledgement: %#v", events)
		}
		ackCount++
		return nil
	}
	for _, script := range []struct {
		body string
		acks int
	}{{"exit 1", 0}, {"cat > \"$0.json\"", 1}} {
		if err := os.WriteFile(helper, []byte("#!/bin/sh\n"+script.body+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
		err := publishMachineTelemetry(context.Background(), helper, collect, acknowledge)
		if !errors.Is(err, failure) || ackCount != script.acks {
			t.Fatalf("expected collection error and %d acknowledgements, got %v and %d", script.acks, err, ackCount)
		}
	}
	body, err := os.ReadFile(helper + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var sample machineTelemetry
	if err := json.Unmarshal(body, &sample); err != nil {
		t.Fatal(err)
	}
	if sample.Heartbeat != 1 || sample.ObservedAt.IsZero() || sample.Machines == nil || len(sample.Machines) != 0 ||
		len(sample.Outages) != 1 || sample.Outages[0].Latched != 1 ||
		len(sample.OutageEvents) != 1 || sample.OutageEvents[0] != event {
		t.Fatalf("unexpected heartbeat batch: %s", body)
	}
}
