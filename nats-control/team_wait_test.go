package control

import (
	"strings"
	"testing"
	"time"
)

func TestTeamWaitingClassifiesReportedFalsePositives(t *testing.T) {
	// The live readback verifies the classification-relevant first word and
	// final punctuation. Keep the private report text out of the repository.
	fixtures := []struct{ id, text string }{
		{"94a58c4a-0000-4000-8000-000000000000", "CLOSED Independent review completed."},
		{"918d525d-0000-4000-8000-000000000000", "CLOSED The verified change is ready for handoff."},
		{"fb7461a6-0000-4000-8000-000000000000", "The control rollout passed all checks."},
	}
	at := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	for _, fixture := range fixtures {
		record := messageRecord{Envelope: Envelope{ID: fixture.id, Body: fixture.text}, AcceptedAt: at}
		last := newTeamMessage(record)
		if *last.NeedsAnswer {
			t.Errorf("%s triggered an immediate waiting notice", fixture.id[:8])
		}
		worker := teamWorker{name: "test-worker", agent: Agent{TurnState: "idle", TurnRecorded: at, AdapterSeen: at}}
		summary := renderTeamStatus("test-orch", []teamWorker{worker}, map[[2]string]messageRecord{
			{"test-worker", "test-orch"}: record,
		}, map[string]messageRecord{"test-worker": record}, nil, teamReport{}, at, at, nil)
		if strings.Contains(summary.body, "waiting on you") || !strings.Contains(summary.body, "idle  test-worker") ||
			!strings.Contains(summary.body, fixture.id[:8]) || !strings.Contains(summary.body, fixture.text) {
			t.Errorf("%s did not render as idle with its quote: %s", fixture.id[:8], summary.body)
		}
	}
}

func TestTeamWaitingUsesOnlyQuestionSuffixOrApprovedFirstWord(t *testing.T) {
	for _, body := range []string{"QUESTION: which environment", "DECIDE now", "NEED\nreview", strings.Repeat("é", 100) + "?  "} {
		if !teamNeedsAnswer(body) {
			t.Errorf("missed request %q", body)
		}
	}
	for _, body := range []string{"BLOCKED verdict", "APPROVE findings", "DONE now", "ACK held", "NEEDLESS text", "I noted a question? then closed it."} {
		if teamNeedsAnswer(body) {
			t.Errorf("misclassified report %q", body)
		}
	}
}

func TestBareAcknowledgementsAndRequests(t *testing.T) {
	for _, body := range []string{"ok", "Closed, no reply needed.", "ACK. Thanks!", "Need no reply."} {
		if !acknowledgementOnly(body) || teamNeedsAnswer(body) {
			t.Errorf("bare acknowledgement could trigger a reminder: %q", body)
		}
	}
	for _, body := range []string{"OK, can you deploy?", "NOTED; NEED you to deploy?", "DONE. Is this ready?", "OK?"} {
		if acknowledgementOnly(body) || !teamNeedsAnswer(body) {
			t.Errorf("substantive message was suppressed: %q", body)
		}
	}
}
