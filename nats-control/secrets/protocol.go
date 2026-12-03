// Package secrets implements the csl-secrets service: the only process that
// holds Azure Key Vault access. Agents ask it over csl.<tenant>.ctl.secrets.<caller>;
// it checks the caller and its grants on every request and returns values only
// sealed to a key the caller sent. See docs/SECRETS_PROTOCOL.md.
package secrets

import "fmt"

// ProtocolVersion is the "v" every request and reply carries.
const ProtocolVersion = 1

// Refusal reason codes (docs/SECRETS_PROTOCOL.md).
const (
	ReasonNotAssigned         = "not_assigned"
	ReasonWrongMode           = "wrong_mode"
	ReasonUnknownSecret       = "unknown_secret"
	ReasonWrongType           = "wrong_type"
	ReasonRevoked             = "revoked"
	ReasonChannelNotConnected = "channel_not_connected"
	ReasonBadRequest          = "bad_request"
	ReasonUnavailable         = "unavailable"
)

// Modes a role grants on a collection.
const (
	ModeUse   = "use"
	ModeCode  = "code"
	ModeAdmin = "admin"
)

// Secret types, from the Key Vault "type" tag.
const (
	TypeStored   = "stored"
	TypeTOTP     = "totp"
	TypeReceived = "received"
	TypePerson   = "person"
)

// Refusal is the error reply. Message is one line and never holds a value.
type Refusal struct {
	Code    string `json:"error"`
	Message string `json:"message"`
}

func (r *Refusal) Error() string { return r.Code + ": " + r.Message }

func refuse(code, format string, args ...any) *Refusal {
	return &Refusal{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Request is the union of every op's fields. Unknown fields are ignored.
type Request struct {
	V                     int               `json:"v"`
	Op                    string            `json:"op"`
	Secret                string            `json:"secret,omitempty"`
	Pub                   string            `json:"pub,omitempty"`
	Role                  string            `json:"role,omitempty"`
	Grants                []Grant           `json:"grants,omitempty"`
	CoordinatorAssignable bool              `json:"coordinator_assignable,omitempty"`
	AssignsRoles          bool              `json:"assigns_roles,omitempty"`
	Identity              string            `json:"identity,omitempty"`
	Until                 string            `json:"until,omitempty"`
	Tags                  map[string]string `json:"tags,omitempty"`
	PubIn                 string            `json:"pub_in,omitempty"`
	Code                  string            `json:"code,omitempty"`
	RequestID             string            `json:"request_id,omitempty"`
	Page                  string            `json:"page,omitempty"`
	Attempt               string            `json:"attempt_id,omitempty"`
	Account               string            `json:"account,omitempty"`
	WaitSeconds           int               `json:"wait_seconds,omitempty"`
	SealedIn              string            `json:"sealed_in,omitempty"`
}

// IngestPlaintext is what admin.put/rotate seal to the service's pub_in.
type IngestPlaintext struct {
	Secret string `json:"secret"`
	PubIn  string `json:"pub_in"`
	Value  string `json:"value"`
}

// IngestKeyReply answers admin.put.key.
type IngestKeyReply struct {
	V     int    `json:"v"`
	PubIn string `json:"pub_in"`
	TTL   int    `json:"ttl_s"`
}

// SealedReply answers get and code.
type SealedReply struct {
	V      int    `json:"v"`
	Secret string `json:"secret"`
	Sealed string `json:"sealed"`
}

// SealedPlaintext is what the sealed box holds. Secret and Pub bind the box to
// the request; the kit refuses a reply whose binding differs.
type SealedPlaintext struct {
	Secret    string `json:"secret"`
	Pub       string `json:"pub"`
	Kind      string `json:"kind"`
	Value     string `json:"value"`
	ExpiresAt string `json:"expires_at,omitempty"`
}

// ListedSecret is one entry of the list reply: context only, never a value.
type ListedSecret struct {
	Name        string   `json:"name"`
	Type        string   `json:"type"`
	Provider    string   `json:"provider,omitempty"`
	Account     string   `json:"account,omitempty"`
	Step        string   `json:"step,omitempty"`
	Usage       string   `json:"usage,omitempty"`
	Channel     *string  `json:"channel"`
	Collections []string `json:"collections"`
	Modes       []string `json:"modes"`
	Rotate      string   `json:"rotate,omitempty"`
}

// ListReply answers list.
type ListReply struct {
	V       int            `json:"v"`
	Secrets []ListedSecret `json:"secrets"`
}

// OK answers admin writes.
type OK struct {
	V  int  `json:"v"`
	OK bool `json:"ok"`
}

// PendingReply answers an op whose result arrives later on the caller's
// _INBOX.csl.<tenant>.<caller>.secrets.<request_id>.
type PendingReply struct {
	V         int    `json:"v"`
	RequestID string `json:"request_id"`
	Pending   bool   `json:"pending"`
}

// LoginResult is the final result of login.codex.
type LoginResult struct {
	V         int    `json:"v"`
	RequestID string `json:"request_id"`
	State     string `json:"state"`
	Message   string `json:"message,omitempty"`
}
