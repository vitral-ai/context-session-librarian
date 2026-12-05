package control

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	windowReady          = "ready"
	windowDuplicate      = "duplicate_session"
	windowMissing        = "no_live_window"
	windowNoticeLimit    = 4
	windowNoticeInterval = 5 * time.Minute
)

var nativeWindowTTY = regexp.MustCompile(`^(?:(?:/dev/)?(?:pts/[0-9]{1,9}|tty[S]?[0-9]{1,9})|tmux:[A-Za-z0-9][A-Za-z0-9_.:-]{0,47})$`)

type nativeWindowLocator struct {
	PID int    `json:"pid"`
	TTY string `json:"tty,omitempty"`
}

type nativeWindowReport struct {
	Session  string                `json:"session"`
	State    string                `json:"state"`
	Windows  []nativeWindowLocator `json:"windows"`
	ClosePID int                   `json:"close_pid,omitempty"`
}

type nativeWindowEvidence struct {
	nativeWindowReport
	ObservedAt time.Time `json:"observed_at"`
	Legacy     bool      `json:"legacy,omitempty"`
}

type nativeWindowRecord struct {
	nativeWindowEvidence
	Agent        string    `json:"agent"`
	Machine      string    `json:"machine"`
	RegisteredAt time.Time `json:"registered_at"`
	RebindID     string    `json:"rebind_id,omitempty"`
	Episode      string    `json:"episode"`
	Notified     []string  `json:"notified,omitempty"`
}

func (r nativeWindowRecord) matches(name string, agent Agent) bool {
	return r.Agent == name && r.Machine == agent.Machine && r.RegisteredAt.Equal(agent.RegisteredAt) && r.RebindID == agent.RebindID
}

func (r *nativeWindowReport) validate() error {
	if !messageID.MatchString(r.Session) ||
		!(r.State == windowReady && len(r.Windows) == 1 ||
			r.State == windowMissing && len(r.Windows) == 0 ||
			r.State == windowDuplicate && len(r.Windows) >= 2 && len(r.Windows) <= 16) ||
		(r.ClosePID != 0 && r.State != windowDuplicate) {
		return invalid("invalid native window report")
	}
	if r.Windows == nil {
		r.Windows = []nativeWindowLocator{}
	}
	slices.SortFunc(r.Windows, func(a, b nativeWindowLocator) int { return cmp.Compare(a.PID, b.PID) })
	found := r.ClosePID == 0
	for index, window := range r.Windows {
		if window.PID <= 0 || window.PID > 2147483647 || (index > 0 && window.PID == r.Windows[index-1].PID) ||
			(window.TTY != "" && !nativeWindowTTY.MatchString(window.TTY)) {
			return invalid("invalid native window locator")
		}
		found = found || window.PID == r.ClosePID
	}
	if !found {
		return invalid("suggested window must match one reported PID")
	}
	return nil
}

func (s *Service) reportNativeWindow(ctx context.Context, caller string, agent Agent, body []byte) (any, error) {
	var report nativeWindowReport
	if len(body) > 4096 {
		return nil, invalid("native window report is too large")
	}
	if err := decode(body, &report); err != nil {
		return nil, err
	}
	if err := report.validate(); err != nil {
		return nil, err
	}
	owner, _, err := readState[string](ctx, s.state, "session."+report.Session)
	legacy := errors.Is(err, jetstream.ErrKeyNotFound)
	if err != nil && !legacy {
		return nil, err
	}
	if !legacy && owner != caller {
		return nil, forbidden("native window report requires the registered session")
	}
	slot := report.Session
	if legacy {
		// Older bridge registrations have only a local binding. The agent
		// can report its own window in one slot without claiming the session.
		slot = "legacy"
	}
	key := "native-window." + caller + "." + slot
	record, revision, err := readState[nativeWindowRecord](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	sameEpisode := record.matches(caller, agent) && record.Session == report.Session && record.State == report.State
	if !sameEpisode || record.ClosePID != report.ClosePID || !slices.Equal(record.Windows, report.Windows) {
		if !sameEpisode {
			record = nativeWindowRecord{Agent: caller, Machine: agent.Machine, RegisteredAt: agent.RegisteredAt,
				RebindID: agent.RebindID, Episode: randomID()}
		}
		record.nativeWindowEvidence = nativeWindowEvidence{nativeWindowReport: report, ObservedAt: s.clock().UTC(), Legacy: legacy}
		revision, err = s.writeExpiring(ctx, key, record, revision, messageAge)
		if err != nil {
			return nil, err
		}
	}
	if report.State != windowReady {
		if err := s.notifyNativeWindow(ctx, key, record, revision, agent.Coordinators); err != nil {
			return nil, err
		}
	}
	return record.nativeWindowEvidence, nil
}

func (s *Service) nativeWindowRecipients(ctx context.Context, caller string, coordinators []string) ([]string, error) {
	var active []string
	for _, name := range coordinators {
		if name == caller {
			continue
		}
		if err := s.delegatedAuthority(ctx, name); err == nil {
			active = append(active, name)
		} else {
			var rejection *apiError
			if !errors.As(err, &rejection) {
				return nil, err
			}
		}
	}
	if len(active) != 0 || s.config.OwnerDelegate == "" || s.config.OwnerDelegate == caller {
		return active, nil
	}
	if err := s.delegatedAuthority(ctx, s.config.OwnerDelegate); err != nil {
		var rejection *apiError
		if errors.As(err, &rejection) {
			return nil, nil
		}
		return nil, err
	}
	return []string{s.config.OwnerDelegate}, nil
}

type nativeWindowNotice struct {
	ID string    `json:"id"`
	At time.Time `json:"at"`
}

func (s *Service) reserveNativeWindowNotice(ctx context.Context, agent, id string) (bool, error) {
	key := "native-window-budget." + agent
	budget, revision, err := readState[[]nativeWindowNotice](ctx, s.state, key)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, err
	}
	now := s.clock().UTC()
	threshold := now.Add(-windowNoticeInterval)
	budget = slices.DeleteFunc(budget, func(item nativeWindowNotice) bool { return !item.At.After(threshold) })
	if slices.ContainsFunc(budget, func(item nativeWindowNotice) bool { return item.ID == id }) {
		return true, nil
	}
	if len(budget) >= windowNoticeLimit {
		return false, nil
	}
	budget = append(budget, nativeWindowNotice{ID: id, At: now})
	_, err = s.writeExpiring(ctx, key, budget, revision, messageAge)
	return err == nil, err
}

func (s *Service) notifyNativeWindow(ctx context.Context, key string, record nativeWindowRecord, revision uint64, coordinators []string) error {
	recipients, err := s.nativeWindowRecipients(ctx, record.Agent, coordinators)
	if err != nil {
		return err
	}
	var failures []error
	notified := len(record.Notified)
	for _, name := range recipients {
		if slices.Contains(record.Notified, name) {
			continue
		}
		id := stableID("native-window." + record.Episode + "." + name)
		allowed, err := s.reserveNativeWindowNotice(ctx, record.Agent, id)
		if err != nil {
			failures = append(failures, err)
		}
		if !allowed {
			continue
		}
		notice := serviceEnvelope(id, name, "system", record.notice(), record.ObservedAt)
		notice.Urgency = "urgent"
		if err := s.recordServiceMessage(ctx, notice); err != nil {
			failures = append(failures, err)
			continue
		}
		record.Notified = append(record.Notified, name)
	}
	if len(record.Notified) != notified {
		_, err := s.writeExpiring(ctx, key, record, revision, messageAge)
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

func (r nativeWindowRecord) notice() string {
	state := "Duplicate session"
	if r.State == windowMissing {
		state = "No live window"
	}
	return fmt.Sprintf("%s reported for %s on %s (session %s). Check current CSL comms status for verified windows and recovery guidance.",
		state, r.Agent, r.Machine, r.Session)
}
