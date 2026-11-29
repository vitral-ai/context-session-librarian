package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"regexp"
	"strings"
	"time"

	control "github.com/vitral-ai/context-session-librarian/nats-control"
)

var telemetryAgent = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

func parseTelemetryPlacement(raw string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	placement := make(map[string]string)
	for _, entry := range strings.Split(raw, ",") {
		agent, host, _ := strings.Cut(entry, "=")
		if !telemetryAgent.MatchString(agent) || (host != "laptop" && host != "threadripper") ||
			placement[agent] != "" {
			return nil, errors.New("invalid machine telemetry placement")
		}
		placement[agent] = host
	}
	return placement, nil
}

type machineTelemetry struct {
	ObservedAt time.Time            `json:"observed_at"`
	Machines   []control.MachineAge `json:"machines"`
	Heartbeat  int                  `json:"heartbeat"`
}

func publishMachineTelemetry(ctx context.Context, helper string,
	collect func(context.Context, time.Time) ([]control.MachineAge, error)) error {
	at := time.Now().UTC()
	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	ages, readErr := collect(readCtx, at)
	cancelRead()
	// A collector failure must not turn into either a healthy age or a
	// missing publisher heartbeat. Always emit a sample batch.
	if readErr != nil || ages == nil {
		ages = []control.MachineAge{}
	}
	body, err := json.Marshal(machineTelemetry{at, ages, 1})
	if err != nil {
		return errors.Join(readErr, err)
	}
	sendCtx, cancelSend := context.WithTimeout(ctx, 8*time.Second)
	defer cancelSend()
	command := exec.CommandContext(sendCtx, helper)
	command.Stdin = bytes.NewReader(body)
	return errors.Join(readErr, command.Run())
}
