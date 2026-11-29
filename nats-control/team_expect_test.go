package control

import (
	"testing"
	"time"
)

func TestTeamExpectationClearsOnNewMessageOrExpiry(t *testing.T) {
	now := time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC)
	e := teamExpectation{Reason: "Awaiting input", Until: now.Add(time.Hour), SetAt: now}
	if !e.active(Agent{TeamLastSent: now.Add(-time.Minute)}, now) {
		t.Fatal("an old message should not clear an expectation")
	}
	if e.active(Agent{TeamLastSent: now.Add(time.Second)}, now.Add(time.Second)) {
		t.Fatal("a new outgoing message should clear the expectation")
	}
	if e.active(Agent{}, e.Until) || (teamExpectation{}).active(Agent{}, now) {
		t.Fatal("an expired or explicitly cleared expectation should be inactive")
	}
}
