package secrets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	control "github.com/vitral-ai/context-session-librarian/nats-control"
)

const maxPendingLogins = 4

var (
	deviceCode = regexp.MustCompile(`^[A-Z0-9]{4}-[A-Z0-9]{5}$`)
	requestID  = regexp.MustCompile(`^[A-Za-z0-9-]{8,64}$`)
	loginState = []string{"approved", "person_needed", "failed"}
)

// codeRef identifies a device code in audit and logs without holding it.
func codeRef(code string) string {
	sum := sha256.Sum256([]byte(code))
	return "code:" + hex.EncodeToString(sum[:4])
}

// approverRequest is what csl-secrets forwards on csl.<tenant>.approve.codex.
type approverRequest struct {
	Target    string `json:"target"`
	Code      string `json:"code"`
	RequestID string `json:"request_id"`
	// Attempt is minted by csl-secrets for this one forward. The approver
	// echoes it on every notice and on its reply; nothing else is routed.
	Attempt string `json:"attempt_id"`
}

// pendingLogin is one open login.codex attempt.
type pendingLogin struct {
	caller    string
	requestID string
	alerted   bool // the person alert went out for this attempt
}

var attemptID = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s *Service) newAttempt() (string, error) {
	raw := make([]byte, 16)
	if _, err := io.ReadFull(s.opts.Random, raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

// loginCodex checks the caller's codex-login grant, answers pending at once,
// forwards the device code to the approver, and publishes the approver's
// result to the caller's secrets inbox for this request.
func (s *Service) loginCodex(ctx context.Context, caller string, request Request, out *outcome, now time.Time) any {
	if !deviceCode.MatchString(request.Code) {
		return refuse(ReasonBadRequest, "code must be a 9-character device code like ABCD-12345")
	}
	if !requestID.MatchString(request.RequestID) {
		return refuse(ReasonBadRequest, "request_id must be 8-64 letters, digits or dashes")
	}
	out.target = request.RequestID + " " + codeRef(request.Code)
	access, refusal := s.access(ctx, caller, now)
	if refusal != nil {
		return refusal
	}
	modes := access[s.opts.CodexLoginCollection]
	if len(modes) == 0 {
		return refuse(ReasonNotAssigned, "no current assignment grants Codex login approval")
	}
	if !slices.Contains(modes, ModeUse) {
		return refuse(ReasonWrongMode, "Codex login approval needs mode use")
	}
	if s.conn == nil {
		return refuse(ReasonUnavailable, "approver unavailable, retry")
	}
	select {
	case s.logins <- struct{}{}:
	default:
		return refuse(ReasonUnavailable, "too many pending Codex logins, retry")
	}
	// Reserve the request id atomically: a second login with an id that is
	// still pending is refused, so notices and cleanup never cross callers.
	attempt, err := s.newAttempt()
	if err != nil {
		<-s.logins
		return s.unavailable("attempt id", err)
	}
	s.pendMu.Lock()
	for _, open := range s.pending {
		if open.requestID == request.RequestID {
			s.pendMu.Unlock()
			<-s.logins
			return refuse(ReasonBadRequest, "request_id is already pending; use a new one")
		}
	}
	s.pending[attempt] = pendingLogin{caller: caller, requestID: request.RequestID}
	s.pendMu.Unlock()
	if refusal := s.intent(ctx); refusal != nil {
		s.releasePending(attempt)
		<-s.logins
		return refusal
	}
	go s.forwardLogin(caller, request, attempt)
	return PendingReply{V: ProtocolVersion, RequestID: request.RequestID, Pending: true}
}

func (s *Service) forwardLogin(caller string, request Request, attempt string) {
	defer func() {
		s.releasePending(attempt)
		<-s.logins
	}()
	ctx, cancel := context.WithTimeout(context.Background(), s.opts.ApproverTimeout)
	defer cancel()
	result := LoginResult{V: ProtocolVersion, RequestID: request.RequestID, State: "failed"}
	body, _ := json.Marshal(approverRequest{Target: caller, Code: request.Code, RequestID: request.RequestID, Attempt: attempt})
	reply, err := s.conn.RequestWithContext(ctx, "csl."+s.opts.Tenant+".approve.codex", body)
	if err != nil {
		result.Message = "approver did not answer"
	} else {
		var answer struct {
			State   string `json:"state"`
			Message string `json:"message"`
			Attempt string `json:"attempt_id"`
		}
		switch {
		case json.Unmarshal(reply.Data, &answer) != nil || !slices.Contains(loginState, answer.State):
			result.Message = "approver answer unreadable"
		case answer.Attempt != attempt:
			result.Message = "approver answer is for another attempt"
		default:
			result.State, result.Message = answer.State, oneLine(answer.Message)
		}
	}
	out := outcome{op: "login.codex.result", secret: s.opts.CodexLoginCollection, mode: ModeUse,
		target: request.RequestID + " " + codeRef(request.Code)}
	auditCtx, auditCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer auditCancel()
	if err := s.audit(auditCtx, caller, out, result.State, ""); err != nil {
		s.opts.Logger.Error("secrets audit write failed", "tenant", s.opts.Tenant, "op", out.op, "error", err)
	}
	s.opts.Logger.Info("secrets login result", "tenant", s.opts.Tenant, "caller", caller,
		"request_id", request.RequestID, "code", codeRef(request.Code), "state", result.State)
	payload, _ := json.Marshal(result)
	inbox := "_INBOX.csl." + s.opts.Tenant + "." + caller + ".secrets." + request.RequestID
	if err := s.conn.Publish(inbox, payload); err != nil {
		s.opts.Logger.Error("secrets login result publish failed", "tenant", s.opts.Tenant, "error", err)
	}
}

// oneLine keeps an approver message to one printable line of at most 200 runes.
func oneLine(message string) string {
	message = strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, message)
	if runes := []rune(message); len(runes) > 200 {
		message = string(runes[:200])
	}
	return strings.TrimSpace(message)
}

var (
	noticePage    = regexp.MustCompile(`^[a-z0-9_-]{1,40}$`)
	noticeAccount = regexp.MustCompile(`^[A-Za-z0-9._%+@-]{1,128}$`)
)

// PersonNotice tells a waiting target (and through its kit, the person)
// that the approver needs a person check before it can finish.
type PersonNotice struct {
	V           int    `json:"v"`
	RequestID   string `json:"request_id"`
	State       string `json:"state"`
	Page        string `json:"page"`
	Account     string `json:"account,omitempty"`
	WaitSeconds int    `json:"wait_seconds"`
	Hint        string `json:"hint,omitempty"`
	// Coordinators are the target's coordinators from its registry record:
	// the only names besides the target that the kit may give the code to.
	Coordinators []string `json:"coordinators"`
}

const maxNoticeCoordinators = 4

// noticeCoordinators resolves the target's coordinators from the registry:
// at most four valid agent names, never the target itself; empty if none.
func (s *Service) noticeCoordinators(ctx context.Context, target string) ([]string, error) {
	agent, err := control.ActiveIdentity(ctx, s.state, target)
	if err != nil {
		return nil, err
	}
	names := []string{}
	for _, name := range agent.Coordinators {
		if len(names) == maxNoticeCoordinators {
			break
		}
		if control.AgentNameValid(name) && name != target && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names, nil
}

// loginNotice relays the approver's person-check notice to the target of a
// pending login on this replica. Only the configured approver may send it.
func (s *Service) loginNotice(ctx context.Context, caller string, request Request, out *outcome) any {
	if caller != s.opts.CodexApprover {
		return refuse(ReasonWrongMode, "only the Codex approver sends login notices")
	}
	if !attemptID.MatchString(request.Attempt) {
		return refuse(ReasonBadRequest, "notice needs the attempt id from the forwarded request")
	}
	if !noticePage.MatchString(request.Page) || request.WaitSeconds < 0 || request.WaitSeconds > 3600 ||
		(request.Account != "" && !noticeAccount.MatchString(request.Account)) {
		return refuse(ReasonBadRequest, "notice needs page (a-z0-9_-), wait_seconds 0-3600 and an optional account")
	}
	s.pendMu.Lock()
	open, ok := s.pending[request.Attempt]
	s.pendMu.Unlock()
	if !ok || open.requestID != request.RequestID {
		return refuse(ReasonBadRequest, "no open login attempt matches")
	}
	target := open.caller
	out.target = request.RequestID + " " + request.Page + " for " + target
	coordinators, err := s.noticeCoordinators(ctx, target)
	switch {
	case errors.Is(err, control.ErrUnknownIdentity), errors.Is(err, control.ErrRevokedIdentity):
		return refuse(ReasonBadRequest, "the login's target is no longer enrolled")
	case err != nil:
		return s.unavailable("state", err)
	}
	notice := PersonNotice{V: ProtocolVersion, RequestID: request.RequestID, State: "person_wait", Page: request.Page,
		Account: request.Account, WaitSeconds: request.WaitSeconds, Hint: s.opts.CodexPersonHint, Coordinators: coordinators}
	payload, _ := json.Marshal(notice)
	if err := s.conn.Publish("_INBOX.csl."+s.opts.Tenant+"."+target+".secrets."+request.RequestID, payload); err != nil {
		return s.unavailable("notice delivery", err)
	}
	if s.claimAlert(request.Attempt) {
		deadline := s.opts.Clock().UTC().Add(time.Duration(request.WaitSeconds) * time.Second)
		go s.sendPersonAlert(target, request.RequestID, request.Page, deadline)
	}
	return OK{V: ProtocolVersion, OK: true}
}

// claimAlert reports whether this attempt still owes the person its one alert.
func (s *Service) claimAlert(attempt string) bool {
	if s.opts.Alerter == nil {
		return false
	}
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	open, ok := s.pending[attempt]
	if !ok || open.alerted {
		return false
	}
	open.alerted = true
	s.pending[attempt] = open
	return true
}

// sendPersonAlert emails the person that an agent is blocked. It names the
// agent, reason, request id and deadline only: never the code, a link or the hint.
func (s *Service) sendPersonAlert(target, requestID, page string, deadline time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	subject := "CSL: agent " + target + " is blocked"
	body := "Agent " + target + " is blocked: Codex login needs a person (" + page + " check).\n" +
		"Request id: " + requestID + "\n" +
		"Deadline: " + deadline.Format("2006-01-02 15:04 UTC") + "\n" +
		"Go to that agent's session for the code.\n"
	err := s.opts.Alerter.Alert(ctx, subject, body)
	if err != nil {
		s.opts.Logger.Error("secrets person alert failed", "tenant", s.opts.Tenant, "caller", target, "request_id", requestID, "error", err)
		return
	}
	s.opts.Logger.Info("secrets person alert sent", "tenant", s.opts.Tenant, "caller", target, "request_id", requestID)
}

// releasePending closes one attempt; attempt ids are never reused.
func (s *Service) releasePending(attempt string) {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	delete(s.pending, attempt)
}
