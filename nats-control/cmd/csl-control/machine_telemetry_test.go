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
	if err := os.WriteFile(helper, []byte("#!/bin/sh\ncat > \"$0.json\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("read failed")
	err := publishMachineTelemetry(context.Background(), helper, func(_ context.Context, _ time.Time) ([]control.MachineAge, error) {
		return []control.MachineAge{{Machine: "laptop", AgeMinutes: 0}}, failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("expected collection error, got %v", err)
	}
	body, err := os.ReadFile(helper + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var sample machineTelemetry
	if err := json.Unmarshal(body, &sample); err != nil {
		t.Fatal(err)
	}
	if sample.Heartbeat != 1 || sample.ObservedAt.IsZero() || sample.Machines == nil || len(sample.Machines) != 0 {
		t.Fatalf("unexpected heartbeat batch: %s", body)
	}
}
