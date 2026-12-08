package control

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type commsStatusAgent struct {
	Name                 string                 `json:"name"`
	Machine              string                 `json:"machine"`
	CLI                  string                 `json:"cli"`
	Role                 string                 `json:"role"`
	Kind                 string                 `json:"kind"`
	Sessions             []string               `json:"sessions"`
	NativeWindows        []nativeWindowEvidence `json:"native_windows,omitempty"`
	LegacyNativeWindow   *nativeWindowEvidence  `json:"legacy_native_window,omitempty"`
	CredentialState      string                 `json:"credential_state"`
	LatestIssuedExpiry   time.Time              `json:"latest_issued_expiry,omitzero"`
	ConsumerPresent      bool                   `json:"consumer_present"`
	WaitingPulls         int                    `json:"waiting_pulls"`
	LastConsumerActivity time.Time              `json:"last_consumer_activity,omitzero"`
}

type commsStatusResult struct {
	ObservedAt time.Time          `json:"observed_at"`
	Agents     []commsStatusAgent `json:"agents"`
	expiring   map[string]time.Time
	registry   map[string]Agent
}

// commsStatus returns broker evidence. A valid issuance can exist before
// installation, and a consumer pull does not prove the native window is open.
func (s *Service) commsStatus(ctx context.Context, body []byte) (*commsStatusResult, error) {
	var request struct {
		Action  string `json:"action"`
		Machine string `json:"machine,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if request.Machine != "" && !machineName.MatchString(request.Machine) {
		return nil, invalid("invalid status machine")
	}
	now := s.clock().UTC()
	agents := make(map[string]Agent)
	revoked := make(map[string]bool)
	expiry := make(map[string]time.Time)
	expiring := make(map[string]time.Time)
	sessions := make(map[string][]string)
	sessionOwners := make(map[string]string)
	windows := make(map[string]nativeWindowRecord)
	err := s.visitStateSnapshot(ctx, []string{"agent.*", "revoked.*", "credential.*.*", "session.*", "native-window.*.*"},
		func(entry jetstream.KeyValueEntry) error {
			kind, name, _ := strings.Cut(entry.Key(), ".")
			switch kind {
			case "agent":
				var agent Agent
				if err := json.Unmarshal(entry.Value(), &agent); err != nil {
					return err
				}
				if request.Machine == "" || request.Machine == agent.Machine {
					agents[name] = agent
				}
			case "revoked":
				var record revocation
				if err := json.Unmarshal(entry.Value(), &record); err != nil {
					return err
				}
				revoked[name] = record.Blocked
			case "credential":
				name, _, _ = strings.Cut(name, ".")
				var expires time.Time
				if err := json.Unmarshal(entry.Value(), &expires); err != nil {
					return err
				}
				expiry[name] = later(expiry[name], expires)
				// A rotation leaves overlapping issuances. Keep the nearing
				// deadline even when the replacement was already issued.
				if expires.After(now) && !expires.After(now.Add(credentialRenewalWindow)) &&
					(expiring[name].IsZero() || expires.Before(expiring[name])) {
					expiring[name] = expires
				}
			case "native-window":
				var window nativeWindowRecord
				if err := json.Unmarshal(entry.Value(), &window); err != nil {
					return err
				}
				if name == window.Agent+"."+window.Session || (window.Legacy && name == window.Agent+".legacy") {
					windows[name] = window
				}
			case "session":
				if !messageID.MatchString(name) {
					return nil
				}
				var agent string
				if err := json.Unmarshal(entry.Value(), &agent); err != nil {
					return err
				}
				sessions[agent] = append(sessions[agent], name)
				sessionOwners[name] = agent
			}
			return nil
		}, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	consumers := make(map[string]*jetstream.ConsumerInfo)
	list := s.stream.ListConsumers(ctx)
	for info := range list.Info() {
		if name, ok := strings.CutPrefix(info.Name, "agent-"); ok {
			consumers[name] = info
		}
	}
	if err := list.Err(); err != nil {
		return nil, err
	}
	rows := make([]commsStatusAgent, 0, len(agents))
	for name, agent := range agents {
		row := commsStatusAgent{Name: name, Machine: agent.Machine, CLI: agent.CLI, Role: agent.Role,
			Kind: agent.kind(), Sessions: sessions[name], LatestIssuedExpiry: expiry[name],
			CredentialState: "no_current_issuance"}
		if row.Sessions == nil {
			row.Sessions = []string{}
		}
		slices.Sort(row.Sessions)
		if revoked[name] {
			row.CredentialState = "revoked"
		} else {
			if expiry[name].After(now) {
				row.CredentialState = "current_issuance"
			}
			for _, session := range row.Sessions {
				if window := windows[name+"."+session]; window.matches(name, agent) {
					row.NativeWindows = append(row.NativeWindows, window.nativeWindowEvidence)
				}
			}
			if window := windows[name+".legacy"]; window.matches(name, agent) && sessionOwners[window.Session] == "" {
				row.LegacyNativeWindow = &window.nativeWindowEvidence
			}
		}
		if info := consumers[name]; info != nil {
			row.ConsumerPresent, row.WaitingPulls = true, info.NumWaiting
			for _, last := range []*time.Time{info.Delivered.Last, info.AckFloor.Last} {
				if last != nil {
					row.LastConsumerActivity = later(row.LastConsumerActivity, *last)
				}
			}
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b commsStatusAgent) int { return strings.Compare(a.Name, b.Name) })
	return &commsStatusResult{ObservedAt: now, Agents: rows, expiring: expiring, registry: agents}, nil
}
