package control

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// Service user profiles are fixed: no caller-chosen permissions.
const (
	ProfileSecrets       = "csl-secrets"
	ProfileOwnerDelegate = "owner-delegate"
	// ProfileAuthCallout is csl-control's callout responder in the AUTH account.
	ProfileAuthCallout = "auth-callout"
	// ProfileCodexApprover approves Codex device sign-ins (phase C). It serves
	// csl-secrets on the approval queue and reads its own plan-account secrets
	// as the registered identity named by the delegate argument.
	ProfileCodexApprover = "codex-approver"
	// CodexApprovalSubject is the queue csl-secrets forwards login.codex to.
	CodexApprovalSubject = "approve.codex"
)

// ServiceUserClaims builds the user claims for one fixed profile. delegate
// names the owner delegate for both profiles (the secrets delegate route).
// domains adds the $JS.<domain>.API forms, like agent credentials.
func ServiceUserClaims(profile, tenant, delegate, publicKey string, domains []string) (*jwt.UserClaims, error) {
	if !tenantID.MatchString(tenant) || !nkeys.IsValidPublicUserKey(publicKey) {
		return nil, errors.New("invalid tenant or user key")
	}
	if delegate != "" && !isRegisteredName(delegate) {
		return nil, errors.New("invalid owner delegate name")
	}
	root := "csl." + tenant
	claims := jwt.NewUserClaims(publicKey)
	switch profile {
	case ProfileSecrets:
		if delegate == "" {
			return nil, errors.New("csl-secrets requires the owner delegate name (its secrets route)")
		}
		claims.Name = "csl-secrets"
		claims.Sub.Allow = jwt.StringList{root + ".ctl.secrets.*", "_INBOX." + root + ".csl-secrets.>",
			root + ".ctl.secrets.delegated." + delegate}
		claims.Resp = &jwt.ResponsePermission{MaxMsgs: 1}
		claims.Pub.Allow = jwt.StringList{"_INBOX." + root + ".*.secrets.>", root + "." + CodexApprovalSubject}
		for _, api := range jsAPIPrefixes(domains) {
			claims.Pub.Allow.Add(
				api+"STREAM.INFO.KV_CSL_STATE",
				api+"DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.agent.>",
				api+"DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.revoked.>",
				api+"STREAM.INFO.KV_CSL_SECRETS",
				api+"DIRECT.GET.KV_CSL_SECRETS.>",
				api+"CONSUMER.CREATE.KV_CSL_SECRETS.>",
				api+"CONSUMER.DELETE.KV_CSL_SECRETS.>",
			)
		}
		claims.Pub.Allow.Add("$KV.CSL_SECRETS.>")
	case ProfileOwnerDelegate:
		if delegate == "" {
			return nil, errors.New("owner-delegate requires the delegate name")
		}
		claims.Name = delegate + "-delegate"
		claims.Pub.Allow = jwt.StringList{root + ".delegated." + delegate, root + ".ctl.secrets.delegated." + delegate}
		claims.Sub.Allow = jwt.StringList{"_INBOX." + root + ".delegated." + delegate + ".>"}
	case ProfileAuthCallout:
		// Receives authorization requests and answers each once; nothing else.
		claims.Name = "csl-control-callout"
		claims.Sub.Allow = jwt.StringList{AuthCalloutSubject}
		claims.Resp = &jwt.ResponsePermission{MaxMsgs: 1}
	case ProfileCodexApprover:
		// delegate is the approver's registered identity: csl-secrets grants
		// and audits its own secret reads under that name.
		if delegate == "" {
			return nil, errors.New("codex-approver requires its registered identity name")
		}
		claims.Name = delegate
		// Answers each forwarded approval once (the reply goes back to
		// csl-secrets, which tells the target); reads its own secrets.
		claims.Sub.Allow = jwt.StringList{root + "." + CodexApprovalSubject, "_INBOX." + root + "." + delegate + ".>"}
		// The answer can come after a person wait of up to csl-secrets'
		// approver_timeout (15m); an unset expiry is the server's 2m default.
		claims.Resp = &jwt.ResponsePermission{MaxMsgs: 1, Expires: CodexApproverResponseWindow}
		claims.Pub.Allow = jwt.StringList{root + ".ctl.secrets." + delegate}
	default:
		return nil, fmt.Errorf("unknown service user profile %q (allowed: %s, %s, %s, %s)", profile, ProfileSecrets,
			ProfileOwnerDelegate, ProfileAuthCallout, ProfileCodexApprover)
	}
	claims.Tags = jwt.TagList{"service:" + profile}
	return claims, nil
}

// CodexApproverResponseWindow is how long the approver may answer one
// forwarded approval: csl-secrets' approver_timeout (15m) plus margin.
const CodexApproverResponseWindow = 20 * time.Minute

func jsAPIPrefixes(domains []string) []string {
	prefixes := []string{"$JS.API."}
	for _, domain := range domains {
		if domain = strings.TrimSpace(domain); domain != "" {
			prefixes = append(prefixes, "$JS."+domain+".API.")
		}
	}
	return prefixes
}

// IssueServiceUser signs a standing service user with the account signer.
// With publicKey empty it generates the user key and returns the seed too,
// so the credential is written on the host that will use it; with a public
// key it returns only the JWT and the seed never leaves its owner.
func IssueServiceUser(signer nkeys.KeyPair, account, profile, tenant, delegate, publicKey string, domains []string) (string, []byte, error) {
	var seed []byte
	if publicKey == "" {
		user, err := nkeys.CreateUser()
		if err != nil {
			return "", nil, err
		}
		defer user.Wipe()
		if publicKey, err = user.PublicKey(); err != nil {
			return "", nil, err
		}
		raw, err := user.Seed()
		if err != nil {
			return "", nil, err
		}
		// Wipe() clears the key's own buffer; keep an independent copy.
		seed = append([]byte(nil), raw...)
	}
	claims, err := ServiceUserClaims(profile, tenant, delegate, publicKey, domains)
	if err != nil {
		return "", nil, err
	}
	signerKey, err := signer.PublicKey()
	if err != nil {
		return "", nil, err
	}
	if signerKey != account {
		claims.IssuerAccount = account
	}
	token, err := claims.Encode(signer)
	if err != nil {
		return "", nil, err
	}
	return token, seed, nil
}
