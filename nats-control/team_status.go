package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const teamOfflineAfter = 10 * time.Minute

type teamWorker struct {
	name     string
	agent    Agent
	revision uint64
}

type teamConversation struct {
	sent, received messageRecord
}

func later(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (s *Service) teamStatus(ctx context.Context, entries []messageEntry, groups map[string][]messageEntry, now time.Time) ([]string, error) {
	coordinators := make(map[string]Agent)
	var workers []teamWorker
	err := s.visitSnapshot(ctx, "agent.*", func(entry jetstream.KeyValueEntry) error {
		var agent Agent
		if err := json.Unmarshal(entry.Value(), &agent); err != nil {
			return err
		}
		name := strings.TrimPrefix(entry.Key(), "agent.")
		switch {
		case agent.Role == "orchestrator":
			coordinators[name] = agent
		case agent.Role == "worker" && len(agent.Coordinators) != 0:
			workers = append(workers, teamWorker{name, agent, entry.Revision()})
		}
		return nil
	})
	if err != nil || len(workers) == 0 {
		return nil, err
	}
	broker := s.stream.ListConsumers(ctx)
	activity := make(map[string]time.Time)
	for info := range broker.Info() {
		if !strings.HasPrefix(info.Name, "agent-") {
			continue
		}
		name := strings.TrimPrefix(info.Name, "agent-")
		if info.NumWaiting != 0 {
			activity[name] = now
			continue
		}
		for _, last := range []*time.Time{info.Delivered.Last, info.AckFloor.Last} {
			if last != nil {
				activity[name] = later(activity[name], *last)
			}
		}
	}
	if err := broker.Err(); err != nil {
		return nil, err
	}
	teams := make(map[string][]teamWorker)
	member := make(map[[2]string]bool)
	for _, worker := range workers {
		active, err := s.deliveryAgent(ctx, worker.name)
		if err != nil {
			return nil, err
		}
		if !active {
			continue
		}
		agent := worker.agent
		seen := activity[worker.name]
		if seen.IsZero() && agent.AdapterSeen.IsZero() {
			seen = now
		}
		if seen.After(agent.AdapterSeen.Add(time.Minute)) {
			agent.AdapterSeen = seen
			if err := writeState(ctx, s.state, "agent."+worker.name, agent, worker.revision); err != nil {
				return nil, err
			}
		}
		worker.agent = agent
		for _, coordinator := range agent.Coordinators {
			if _, ok := coordinators[coordinator]; ok {
				teams[coordinator] = append(teams[coordinator], worker)
				member[[2]string{worker.name, coordinator}] = true
			}
		}
	}
	conversations := make(map[[2]string]teamConversation)
	previous := make(map[string]messageRecord)
	grouped := make(map[string]bool)
	for _, group := range groups {
		for _, entry := range group {
			grouped[entry.record.Envelope.ID] = true
		}
	}
	for _, entry := range entries {
		r := entry.record
		env := r.Envelope
		if !r.TeamSlot.IsZero() && r.TeamSlot.After(previous[env.To].TeamSlot) {
			previous[env.To] = r
		}
		if (r.Sequence == 0 && !grouped[env.ID]) || (env.Kind != "message" && env.Kind != "reply") {
			continue
		}
		pair := [2]string{env.From, env.To}
		if member[pair] {
			c := conversations[pair]
			if r.AcceptedAt.After(c.sent.AcceptedAt) {
				c.sent = r
				conversations[pair] = c
			}
		}
		pair = [2]string{env.To, env.From}
		if member[pair] {
			c := conversations[pair]
			if r.AcceptedAt.After(c.received.AcceptedAt) {
				c.received = r
				conversations[pair] = c
			}
		}
	}

	var recipients []string
	for name, team := range teams {
		interval, err := deliveryInterval(coordinators[name].Delivery)
		if err != nil {
			return nil, err
		}
		immediate := interval == 0
		if immediate {
			interval = 15 * time.Minute
		}
		slot := now.Truncate(interval)
		last := previous[name]
		if !slot.After(last.TeamSlot) || (!last.TeamSlot.IsZero() && last.Sequence == 0) {
			continue
		}
		active, err := s.deliveryAgent(ctx, name)
		if err != nil {
			return nil, err
		}
		if !active {
			continue
		}
		body, noteworthy := renderTeamStatus(name, team, conversations, last.TeamSlot, slot, now)
		if !noteworthy && (immediate || len(groups[name]) == 0) {
			continue
		}
		env := serviceEnvelope(stableID("team-status."+name+"."+slot.Format(time.RFC3339)), name, "system", body, now)
		// Preserve the chosen section before publishing. An interrupted grouped
		// send is recovered with the same member by the normal digest path.
		ready := now
		if immediate {
			ready = slot.Add(-time.Nanosecond)
		}
		record := messageRecord{Envelope: env, AcceptedAt: slot.Add(-time.Nanosecond), ReadyAt: ready, TeamSlot: slot}
		revision, err := s.writeExpiring(ctx, "message."+env.ID, record, 0, messageAge)
		if err != nil {
			return nil, err
		}
		if immediate {
			if err := s.recordServiceMessage(ctx, env); err != nil {
				return nil, err
			}
			continue
		}
		if err := s.ensureMessageState(ctx, record); err != nil {
			return nil, err
		}
		if len(groups[name]) == 0 {
			recipients = append(recipients, name)
		}
		groups[name] = append(groups[name], messageEntry{record, revision})
	}
	return recipients, nil
}

func renderTeamStatus(coordinator string, workers []teamWorker, conversations map[[2]string]teamConversation, previous, slot, now time.Time) (string, bool) {
	sort.Slice(workers, func(i, j int) bool { return workers[i].name < workers[j].name })
	lines := []string{"Team status"}
	var still []string
	noteworthy := false
	for _, worker := range workers {
		name, agent := worker.name, worker.agent
		conversation := conversations[[2]string{name, coordinator}]
		sent := conversation.sent
		waiting := sent.Envelope.ID != "" && sent.AcceptedAt.After(conversation.received.AcceptedAt)
		eligibleIdle := agent.TurnState == "idle" && !agent.TurnRecorded.After(slot)
		since := agent.TurnSince.UTC().Format(time.RFC3339)
		switch {
		case !now.Before(agent.AdapterSeen.Add(teamOfflineAfter)):
			lines = append(lines, name+": offline")
			noteworthy = noteworthy || !slot.Before(agent.AdapterSeen.Add(teamOfflineAfter))
		case !agent.TeamFreeAt.IsZero():
			if agent.TeamFreeAt.After(previous) && !agent.TeamFreeAt.After(slot) {
				lines = append(lines, name+": free (complete)")
				noteworthy = true
			}
		case eligibleIdle && agent.TurnRecorded.After(previous):
			line := name + ": idle (new) since " + since
			if sent.Envelope.ID != "" {
				preview := []rune(strings.Join(strings.Fields(sent.Envelope.Body), " "))
				line += fmt.Sprintf(" — %s (%s)", string(preview[:min(len(preview), 120)]), sent.Envelope.ID[:8])
				if waiting && teamMessageAsks(sent.Envelope.Body) {
					line += " (asked you)"
				}
			}
			lines = append(lines, line)
			noteworthy = true
		case eligibleIdle && waiting:
			lines = append(lines, name+": waiting on you (since "+since+")")
			noteworthy = true
		case eligibleIdle:
			still = append(still, name+" (since "+since+")")
		}
	}
	if len(still) > 0 {
		lines = append(lines, "still idle: "+strings.Join(still, ", "))
	}
	return strings.Join(lines, "\n"), noteworthy
}

func teamMessageAsks(body string) bool {
	if strings.Contains(body, "?") {
		return true
	}
	for _, prefix := range []string{"please ", "need ", "request ", "could you ", "can you ", "would you "} {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(body)), prefix) {
			return true
		}
	}
	return false
}
