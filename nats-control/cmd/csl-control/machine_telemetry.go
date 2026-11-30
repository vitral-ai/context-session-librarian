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
	ObservedAt time.Time `json:"observed_at"`
	control.MachineTelemetry
	Heartbeat int `json:"heartbeat"`
}

func publishMachineTelemetry(ctx context.Context, helper string,
	collect func(context.Context, time.Time) (control.MachineTelemetry, error),
	acknowledge func(context.Context, []control.OutageEvent) error) error {
	at := time.Now().UTC()
	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	sample, readErr := collect(readCtx, at)
	cancelRead()
	// Age collection failures omit ages; keep any independently read
	// durable state and the publisher heartbeat.
	if sample.Machines == nil {
		sample.Machines = []control.MachineAge{}
	}
	body, err := json.Marshal(machineTelemetry{at, sample, 1})
	if err != nil {
		return errors.Join(readErr, err)
	}
	sendCtx, cancelSend := context.WithTimeout(ctx, 8*time.Second)
	command := exec.CommandContext(sendCtx, helper)
	command.Stdin = bytes.NewReader(body)
	sendErr := command.Run()
	cancelSend()
	if sendErr != nil || len(sample.OutageEvents) == 0 {
		return errors.Join(readErr, sendErr)
	}
	ackCtx, cancelAck := context.WithTimeout(ctx, 5*time.Second)
	defer cancelAck()
	return errors.Join(readErr, acknowledge(ackCtx, sample.OutageEvents))
}
