package control

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const credentialRenewalWindow = 4 * time.Hour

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
		deadline := status.expiring[row.Name]
		if row.CLI == "none" || row.CredentialState != "current_issuance" || deadline.IsZero() {
			continue
		}
		recipient, relay := expiryNoticeRecipient(row.Name, status.registry[row.Name].Coordinators,
			configured, fallback, status.Agents, now, canRelay)
		if recipient == "" {
			continue // Reconsider when an eligible receiver comes back.
		}
		id := stableID("credential-expiry." + row.Name + "." + deadline.Format(time.RFC3339Nano) + "." + recipient)
		body := "A CSL credential for " + row.Name + " expires at " + deadline.Format(time.RFC3339) + "."
		if relay {
			body += " Please relay this notice to " + fallback + "."
		}
		notice := serviceEnvelope(id, recipient, "system", body, now)
		notice.Urgency = "urgent"
		s.mu.Lock()
		err := s.recordServiceMessage(ctx, notice)
		s.mu.Unlock()
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
