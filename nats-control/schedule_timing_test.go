package control

import (
	"encoding/json"
	"log/slog"
	"testing"
	"time"
)

type scheduledTimingWriter func([]byte) (int, error)

func (w scheduledTimingWriter) Write(data []byte) (int, error) { return w(data) }

func TestScheduledLockTiming(t *testing.T) {
	service := &Service{config: Config{Tenant: "vi"}}
	var entry struct {
		Message     string        `json:"msg"`
		Section     string        `json:"section"`
		LockWait    time.Duration `json:"lock_wait"`
		LockHold    time.Duration `json:"lock_hold"`
		AcquiredAt  time.Time     `json:"acquired_at"`
		ReleasingAt time.Time     `json:"releasing_at"`
	}
	service.config.Logger = slog.New(slog.NewJSONHandler(scheduledTimingWriter(func(data []byte) (int, error) {
		if service.mu.TryLock() {
			service.mu.Unlock()
		} else {
			t.Error("timing logged while the control mutex was held")
		}
		return len(data), json.Unmarshal(data, &entry)
	}), nil))
	func() {
		defer service.lockScheduled("delivery_tick")()
		time.Sleep(scheduledLockLogThreshold)
	}()
	if entry.Message != "slow control scheduled lock" || entry.Section != "delivery_tick" ||
		entry.LockWait < 0 || entry.LockHold < scheduledLockLogThreshold ||
		entry.AcquiredAt.IsZero() || entry.ReleasingAt.Before(entry.AcquiredAt) {
		t.Fatalf("unexpected scheduled mutex timing: %+v", entry)
	}
}
