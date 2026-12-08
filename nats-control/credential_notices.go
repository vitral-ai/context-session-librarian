package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	credentialRenewalWindow = 4 * time.Hour
	// Renewals run asynchronously after the four-hour window opens.
	credentialRenewalGrace = 5 * time.Minute
)

func credentialExpiryNoticeDue(now, expiry time.Time) bool {
	return expiry.After(now) && !expiry.After(now.Add(credentialRenewalWindow-credentialRenewalGrace))
}

func expiryNoticeRecipient(name string, coordinators []string, configured, delegate string, rows []commsStatusAgent, now time.Time, canRelay func(string) bool) (string, bool) {
	live := func(target string) bool {
		return target != name && slices.ContainsFunc(rows, func(row commsStatusAgent) bool {
			return row.Name == target && row.CLI != "none" && row.CredentialState == "current_issuance" &&
				row.LatestIssuedExpiry.After(now) && row.WaitingPulls > 0
		})
	}
	for _, candidate := range coordinators {
		if live(candidate) {
			return candidate, false
		}
	}
	if live(delegate) {
		return delegate, false
	}
	if live(configured) && canRelay(configured) {
		return configured, true
	}
	for _, row := range rows {
		if row.Role == "orchestrator" && live(row.Name) && canRelay(row.Name) {
			return row.Name, true
		}
	}
	for _, row := range rows {
		if live(row.Name) && canRelay(row.Name) {
			return row.Name, true
		}
	}
	return "", false
}

func (s *Service) credentialExpiryNotices(ctx context.Context) error {
	if !s.credentialNoticeMu.TryLock() {
		return nil
	}
	defer s.credentialNoticeMu.Unlock()
	now := s.clock().UTC()
	if now.Before(s.credentialNoticeNext) {
		return nil
	}
	s.credentialNoticeNext = now.Add(time.Minute)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	status, err := s.commsStatus(ctx, []byte("{}"))
	if err != nil {
		return err
	}
	configured, _, err := readState[string](ctx, s.state, noticeRecipientKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	var failures []error
	fallback := s.config.OwnerDelegate
	if fallback == "" {
		fallback = "comms-orchestrator"
	}
	relays := make(map[string]bool)
	canRelay := func(agent string) bool {
		if permitted, found := relays[agent]; found {
			return permitted
		}
		permitted, _, _, err := s.pairAllowed(ctx, agent, fallback)
		if err != nil {
			failures = append(failures, err)
		}
		relays[agent] = permitted && err == nil
		return relays[agent]
	}
	for _, row := range status.Agents {
		deadline := row.LatestIssuedExpiry
		if row.CLI == "none" || row.CredentialState != "current_issuance" ||
			!credentialExpiryNoticeDue(now, deadline) {
			continue
		}
		recipient, relay := expiryNoticeRecipient(row.Name, status.registry[row.Name].Coordinators,
			configured, fallback, status.Agents, now, canRelay)
		if recipient == "" {
			continue // Reconsider when an eligible receiver comes back.
		}
		id := stableID("credential-expiry." + row.Name + "." + deadline.Format(time.RFC3339Nano) + "." + recipient)
		body := "The latest CSL credential for " + row.Name + " expires at " + deadline.Format(time.RFC3339) + "."
		if relay {
			body += " Please relay this notice to " + fallback + "."
		}
		notice := serviceEnvelope(id, recipient, "system", body, now)
		notice.Urgency = "urgent"
		if err := s.recordCredentialExpiryNotice(ctx, row.Name, deadline, notice); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// Revalidate the candidate after acquiring the same lock as issuance. A
// renewal can finish between the fleet snapshot and publication.
func (s *Service) recordCredentialExpiryNotice(ctx context.Context, name string, deadline time.Time, notice Envelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var latest time.Time
	err := s.visitStateSnapshot(ctx, []string{"credential." + name + ".*"}, func(entry jetstream.KeyValueEntry) error {
		var expires time.Time
		if err := json.Unmarshal(entry.Value(), &expires); err != nil {
			return err
		}
		latest = later(latest, expires)
		return nil
	}, jetstream.IgnoreDeletes())
	if err != nil || !latest.Equal(deadline) || !credentialExpiryNoticeDue(s.clock().UTC(), latest) {
		return err
	}
	return s.recordServiceMessage(ctx, notice)
}
