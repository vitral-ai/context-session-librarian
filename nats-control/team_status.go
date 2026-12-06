package control

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const teamOfflineAfter = 10 * time.Minute

type teamReport struct {
	ObservedAt   time.Time            `json:"observed_at,omitzero"`
	StillContent string               `json:"still_content,omitempty"`
	Slot         time.Time            `json:"slot"`
	StillOnlyAt  time.Time            `json:"still_only_at,omitzero"`
	Offline      map[string]time.Time `json:"offline,omitempty"`
}

type teamSection struct {
	body       string
	noteworthy bool
	still      bool
	offline    map[string]time.Time
}

type teamWorker struct {
	name     string
	agent    Agent
	revision uint64
}

func later(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (s *Service) deliveryActivity(ctx context.Context, now time.Time) (map[string]time.Time, error) {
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
	return activity, nil
}

func (s *Service) teamReportSnapshot(ctx context.Context) (map[string]teamReport, error) {
	reports := make(map[string]teamReport)
	err := s.visitSnapshot(ctx, "team-report.*", func(entry jetstream.KeyValueEntry) error {
		var report teamReport
		if err := json.Unmarshal(entry.Value(), &report); err != nil {
			return err
		}
		reports[strings.TrimPrefix(entry.Key(), "team-report.")] = report
		return nil
	})
	return reports, err
}

func (s *Service) teamStatus(ctx context.Context, entries []messageEntry, groups map[string][]messageEntry, now time.Time) ([]string, error) {
	activity, err := s.deliveryActivity(ctx, now)
	if err != nil {
		return nil, err
	}
	return s.teamStatusWithActivity(ctx, entries, groups, now, activity)
}

func (s *Service) teamStatusWithActivity(ctx context.Context, entries []messageEntry, groups map[string][]messageEntry,
	now time.Time, activity map[string]time.Time) ([]string, error) {
	agents := make(map[string]Agent)
	var workers []teamWorker
	blocked := make(map[string]bool)
	expectations := make(map[string]teamExpectation)
	err := s.visitStateSnapshot(ctx, []string{"agent.*", "revoked.*", "team-expect.*.*"}, func(entry jetstream.KeyValueEntry) error {
		kind, name, _ := strings.Cut(entry.Key(), ".")
		switch kind {
		case "agent":
			var agent Agent
			if err := json.Unmarshal(entry.Value(), &agent); err != nil {
				return err
			}
			agents[name] = agent
			if agent.Role == "worker" && len(agent.Coordinators) != 0 {
				workers = append(workers, teamWorker{name, agent, entry.Revision()})
			}
		case "revoked":
			var value revocation
			if err := json.Unmarshal(entry.Value(), &value); err != nil {
				return err
			}
			blocked[name] = value.Blocked
		case "team-expect":
			var expectation teamExpectation
			if err := json.Unmarshal(entry.Value(), &expectation); err != nil {
				return err
			}
			expectations[entry.Key()] = expectation
		}
		return nil
	}, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	teams := make(map[string][]teamWorker)
	member := make(map[[2]string]bool)
	for _, worker := range workers {
		if blocked[worker.name] || !isRegisteredName(worker.name) || !worker.agent.conversational() {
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
			if agents[coordinator].Role == "orchestrator" && !expectations[teamExpectationKey(coordinator, worker.name)].active(agent, now) {
				teams[coordinator] = append(teams[coordinator], worker)
				member[[2]string{worker.name, coordinator}] = true
			}
		}
	}
	lastSent := make(map[[2]string]messageRecord)
	latestOutgoing := make(map[string]messageRecord)
	replied := make(map[[3]string]bool)
	sections := make(map[string][]messageRecord)
	grouped := make(map[string]bool)
	helds := make(map[string]map[string]time.Time)
	for _, group := range groups {
		for _, entry := range group {
			grouped[entry.record.Envelope.ID] = true
		}
	}
	for _, entry := range entries {
		r := entry.record
		env := r.Envelope
		if !r.TeamSlot.IsZero() {
			sections[env.To] = append(sections[env.To], r)
		}
		if now.Before(r.HeldUntil) {
			state, _, err := readState[messageState](ctx, s.state, "msg."+env.ID)
			if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return nil, err
			}
			if agent, enrolled := agents[env.From]; state.State == "pending_pair" && enrolled && agent.conversational() {
				if holds := helds[env.From]; holds == nil {
					helds[env.From] = make(map[string]time.Time)
					if _, ok := teams[env.From]; !ok {
						teams[env.From] = nil
					}
				}
				since := helds[env.From][env.To]
				if since.IsZero() || r.AcceptedAt.Before(since) {
					helds[env.From][env.To] = r.AcceptedAt
				}
			}
		}
		if env.Kind != "message" && env.Kind != "reply" {
			continue
		}
		prior := latestOutgoing[env.From]
		if r.AcceptedAt.After(prior.AcceptedAt) || (r.AcceptedAt.Equal(prior.AcceptedAt) && env.ID > prior.Envelope.ID) {
			latestOutgoing[env.From] = r
		}
		if r.Sequence == 0 && !grouped[env.ID] {
			continue
		}
		pair := [2]string{env.From, env.To}
		if env.MessageKind != "dialog" && member[pair] && r.AcceptedAt.After(lastSent[pair].AcceptedAt) {
			lastSent[pair] = r
		}
		pair = [2]string{env.To, env.From}
		if member[pair] && env.Kind == "reply" && env.ReplyTo != nil {
			replied[[3]string{env.To, env.From, *env.ReplyTo}] = true
		}
	}

	notActing, err := s.teamNotActing(ctx, entries, member)
	if err != nil {
		return nil, err
	}
	var recipients []string
	for name, team := range teams {
		interval, err := deliveryInterval(agents[name].Delivery)
		if err != nil {
			return nil, err
		}
		immediate := interval == 0
		if immediate {
			interval = 15 * time.Minute
		}
		slot := now.Truncate(interval)
		report, pending, err := s.teamReport(ctx, name, sections[name])
		if err != nil {
			return nil, err
		}
		for _, worker := range team {
			sent := lastSent[[2]string{worker.name, name}]
			if sent.Envelope.ID != "" && !replied[[3]string{worker.name, name, sent.Envelope.ID}] &&
				!s.messageIndex.hasPublished(stableID("team.waiting."+name+"."+worker.name+"."+sent.Envelope.ID)) {
				last := newTeamMessage(sent)
				if err := s.notifyTeamWaiting(ctx, worker.name, name, worker.agent, last, now); err != nil {
					return nil, err
				}
			}
		}
		if !slot.After(report.Slot) || pending {
			continue
		}
		active, err := s.deliveryAgent(ctx, name)
		if err != nil {
			return nil, err
		}
		if !active {
			continue
		}
		section := renderTeamStatus(name, team, lastSent, latestOutgoing, replied, report, slot, now, notActing[name])
		for _, recipient := range slices.Sorted(maps.Keys(helds[name])) {
			section.body += fmt.Sprintf("\n  held  %s  since %s", recipient, teamTime(helds[name][recipient]))
			section.noteworthy = true
		}
		stillOnly := !section.noteworthy && section.still && len(groups[name]) == 0
		if len(groups[name]) == 0 && !section.noteworthy {
			if !stillOnly || now.Before(report.StillOnlyAt.Add(time.Hour)) || stillContent(section.body) == report.StillContent {
				continue
			}
		}
		env := serviceEnvelope(stableID("team-status."+name+"."+slot.Format(time.RFC3339)), name, "system", section.body, now)
		// Preserve the chosen section before publishing. An interrupted grouped
		// send is recovered with the same member by the normal digest path.
		ready := now
		if immediate {
			ready = slot.Add(-time.Nanosecond)
		}
		record := messageRecord{Envelope: env, AcceptedAt: slot.Add(-time.Nanosecond), ReadyAt: ready, TeamSlot: slot, TeamOffline: section.offline, TeamStillOnly: stillOnly}
		for _, item := range notActing[name] {
			record.TeamNotActing = append(record.TeamNotActing, item.id)
		}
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

func (s *Service) teamReport(ctx context.Context, coordinator string, sections []messageRecord) (teamReport, bool, error) {
	key := "team-report." + coordinator
	report, revision, err := readState[teamReport](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return report, false, err
	}
	sort.Slice(sections, func(i, j int) bool { return sections[i].TeamSlot.Before(sections[j].TeamSlot) })
	prior := report
	pending := false
	for _, section := range sections {
		if !section.TeamSlot.After(report.Slot) {
			// A report from before content tracking can use its retained section.
			if report.StillContent == "" && report.ObservedAt.IsZero() && section.TeamSlot.Equal(report.Slot) && section.Sequence != 0 && section.TeamStillOnly {
				report.StillContent = stillContent(section.Envelope.Body)
			}
			continue
		}
		if section.Sequence == 0 {
			pending = true
			continue
		}
		if report.Offline == nil {
			report.Offline = make(map[string]time.Time)
		}
		for name, since := range section.TeamOffline {
			report.Offline[name] = since
		}
		report.ObservedAt = section.Envelope.CreatedAt
		report.StillContent = ""
		if section.TeamStillOnly {
			report.StillOnlyAt = section.Envelope.CreatedAt
			report.StillContent = stillContent(section.Envelope.Body)
		}
		report.Slot, pending = section.TeamSlot, false
	}
	if !report.Slot.Equal(prior.Slot) || report.StillContent != prior.StillContent {
		err = writeState(ctx, s.state, key, report, revision)
	} else {
		err = nil
	}
	return report, pending, err
}

func stillContent(body string) string {
	header, lines, _ := strings.Cut(body, "\n")
	_, count, _ := strings.Cut(header, ") — ")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(count+"\n"+lines)))
}

func teamTime(at time.Time) string {
	return at.UTC().Format("15:04Z")
}

func teamPreview(body string) string {
	preview := []rune(strings.Join(strings.Fields(body), " "))
	return string(preview[:min(len(preview), 60)])
}

func teamQuote(body, id string) string {
	if id == "" {
		return ""
	}
	return strconv.Quote(teamPreview(body)) + " (" + id[:8] + ")"
}

func renderTeamStatus(coordinator string, workers []teamWorker, lastSent map[[2]string]messageRecord, latestOutgoing map[string]messageRecord, replied map[[3]string]bool, report teamReport, slot, now time.Time, notActing []teamNotActing) teamSection {
	sort.Slice(workers, func(i, j int) bool { return workers[i].name < workers[j].name })
	var waiting, idle, offline, free, still []string
	working := 0
	newOffline := make(map[string]time.Time)
	observedAt := later(report.ObservedAt, report.Slot)
	for _, worker := range workers {
		name, agent := worker.name, worker.agent
		sent := lastSent[[2]string{name, coordinator}].Envelope
		unanswered := sent.ID != "" && teamNeedsAnswer(sent.Body) && !replied[[3]string{name, coordinator, sent.ID}]
		eligibleIdle := agent.TurnState == "idle" && !agent.TurnRecorded.After(now)
		outgoing := latestOutgoing[name].Envelope
		quote := teamQuote(outgoing.Body, outgoing.ID)
		offlineAt := agent.AdapterSeen.Add(teamOfflineAfter)
		switch {
		case !now.Before(offlineAt):
			if !slot.Before(offlineAt) && !agent.AdapterSeen.Equal(report.Offline[name]) {
				offline = append(offline, fmt.Sprintf("  offline  %s  %s  (adapter not seen)", name, teamTime(offlineAt)))
				newOffline[name] = agent.AdapterSeen
			}
		case !agent.TeamFreeAt.IsZero():
			if agent.TeamFreeAt.After(report.Slot) && !agent.TeamFreeAt.After(slot) {
				free = append(free, teamLine("free", name, agent.TeamFreeAt, quote))
			}
		case agent.TurnState == "running":
			working++
		case eligibleIdle && unanswered:
			waiting = append(waiting, teamLine("waiting on you", name, lastSent[[2]string{name, coordinator}].AcceptedAt, teamQuote(sent.Body, sent.ID)))
		case eligibleIdle && agent.TurnRecorded.After(observedAt):
			if quote != "" {
				quote = "last: " + quote
			}
			idle = append(idle, teamLine("idle", name, agent.TurnRecorded, quote))
		case eligibleIdle:
			still = append(still, strings.TrimSpace(name+" "+teamTime(agent.TurnRecorded)+" "+quote))
		}
	}
	lines := []string{fmt.Sprintf("Team status (%s, %s) — %d working:", coordinator, teamTime(slot), working)}
	lines = append(lines, waiting...)
	for _, item := range notActing {
		lines = append(lines, item.line)
	}
	for _, group := range [][]string{idle, offline, free} {
		lines = append(lines, group...)
	}
	noteworthy := len(lines) > 1
	if len(still) > 0 {
		lines = append(lines, "  still idle: "+strings.Join(still, ", "))
	}
	return teamSection{strings.Join(lines, "\n"), noteworthy, len(still) > 0, newOffline}
}

func teamLine(state, name string, at time.Time, quote string) string {
	return strings.TrimRight(fmt.Sprintf("  %s  %s  %s  %s", state, name, teamTime(at), quote), " ")
}
