# csl-secrets

The agent secrets service. It alone holds Azure Key Vault access, answers
`csl.<tenant>.ctl.secrets.<caller>` (wire format: `docs/SECRETS_PROTOCOL.md`),
checks the caller in `CSL_STATE` and its grants in `CSL_SECRETS` on every
request, seals values and codes to the caller's key, and writes one audit
record per request (never a value or code). nats-control ignores this verb.

Stop it with `systemctl stop csl-secrets`.

## Config (`/etc/csl-secrets/config.json`, `-config` to override)

```json
{
  "tenant": "vi",
  "nats_url": "tls://<east-broker>:4222",
  "credentials": "/etc/csl-secrets/csl-secrets.creds",
  "ca": "/etc/csl-secrets/ca.pem",
  "jetstream_domain": "",
  "vault_url": "https://kv-vitral-agentsec-5297.vault.azure.net/",
  "managed_identity_client_id": "<client id of the user-assigned identity>",
  "reindex_interval": "5m",
  "audit_ttl": "2160h"
}
```

`person_identity` names Luis's laptop identity (kind `machine`): it is refused every
op until person requests exist (phase D) and can't hold roles.

`dev_credential_fallback: true` with no client ID uses DefaultAzureCredential
(DEV workstation only). Optional: `state_bucket`, `secrets_bucket`, `max_in_flight`.

## Azure

The user-assigned managed identity needs Key Vault Secrets Officer on the vault
(put, rotate and tag go through the service's admin ops).

## NATS user `csl-secrets`

- subscribe `csl.<tenant>.ctl.secrets.*`
  (queue group `csl-secrets`), and `_INBOX.csl.<tenant>.csl-secrets.>`
- respond to requests: response permission (`allow_responses`, max 1)
- publish `_INBOX.csl.<tenant>.*.secrets.>` (later results, e.g. login.codex) and
  `csl.<tenant>.approve.codex` (the forward to the Codex approver)
- JetStream API (prefix `$JS.<domain>.API` when a domain is set):
  - `CSL_STATE`, read only: `$JS.API.STREAM.INFO.KV_CSL_STATE`,
    `$JS.API.DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.agent.>`,
    `$JS.API.DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.revoked.>`
  - `CSL_SECRETS`, read and write: `$JS.API.STREAM.INFO.KV_CSL_SECRETS`,
    `$JS.API.DIRECT.GET.KV_CSL_SECRETS.>`, `$KV.CSL_SECRETS.>`,
    `$JS.API.CONSUMER.CREATE.KV_CSL_SECRETS.>`, `$JS.API.CONSUMER.DELETE.KV_CSL_SECRETS.>`
    (key listing for `admin.role.list` / `admin.assign.list`)
- `csl-secrets` is a reserved name: nats-control refuses to enroll an agent with it.

## Codex login (`login.codex`)

The target sends its device code; the service needs mode `use` on collection
`codex_login_collection` (default `codex-login`), answers `pending`, forwards
`{target, code, request_id, attempt_id}` to the approver on `csl.<tenant>.approve.codex`,
and publishes `{state: approved|person_needed|failed, message}` to
`_INBOX.csl.<tenant>.<target>.secrets.<request_id>`. No answer within
`approver_timeout` (default 5m) means `failed`. At most 4 logins pend at once.
Audit and logs keep the request id and an 8-hex sha256 prefix of the code, never the code.

While waiting for a person check, the approver (`codex_approver`, default
`codex-approver`, and only it) may send `{op: login.codex.notice, request_id,
page, wait_seconds, account?}` on its own `ctl.secrets` subject. For a pending
request the service relays `{state: person_wait, page, account, wait_seconds,
hint}` to the target's inbox for that request; `hint` is `codex_person_hint`
from the config (e.g. the tunnel command, never a secret). The final result
follows as usual. Set `approver_timeout` to cover the person wait (e.g. 15m).
Notices reach the replica that holds the pending login (one active replica).
`attempt_id` is minted by the service for each forward (32 hex). The approver
must echo it on its reply and on every notice; a reply for another attempt
gives `failed`, and a notice that does not match a still-open attempt is
refused, so a late notice never reaches a later login that reuses a caller
request id.
The relayed notice also carries `coordinators`: the target's coordinators from
its registry record (at most 4, never the target; `[]` if none), the only names
besides the target that the kit may give the device code to. On the first
notice of an attempt the service emails `person_alert_email` (default
luis.rueda@bizglo.com): agent, reason, request id and deadline, never the code,
a link or the hint. Mail goes through Azure Communication Services Email
(`alert_acs_endpoint`, `alert_sender`) with the service's managed identity, so
no sender credential is stored; without `alert_acs_endpoint` there is no email.

## Identity kinds

Read from `agent.<name>` (`kind`, `forked_from`) on every request:
- `runtime` and `machine` identities hold use/code roles but are refused every `admin.*` op.
- Forks (`forked_from` set) hold no secret roles: assignment is refused and stored ones are ignored.
- Assignments go only to enrolled, unrevoked identities.

## Role assigners

A role with `"assigns_roles": true` (owner only; never coordinator-assignable;
it may have no grants) makes its holder a role assigner on its ordinary
credential: list roles and every assignment, reindex, and assign or remove any
existing role for other identities, except role-assigner roles, which only the
owner assigns or removes. It never defines roles, writes secrets or assigns to
itself. Runtime/machine kinds, forks and the person identity get no power from
it. Removing the assignment takes effect at the next request. This replaces the
former owner-delegate route; `owner_delegate` in the config is ignored.

## Bucket `CSL_SECRETS`

History 1, no bucket TTL, per-key TTL enabled (`LimitMarkerTTL` set): audit
keys `audit.<unix-nanos>.<id>` carry their own TTL (`audit_ttl`, default 90 days).
Keys: `role.<name>`, `assign.<identity>`, `audit.*`.

## Vault tags

`type` (`stored|totp|received|person`), `provider`, `account`, `step`, `usage`,
`channel`, `collections` (comma list, required), `rotate` (`locked`: shared credential, only the owner rotates it or changes the lock), `migrated-from` (provenance, not shown), and for TOTP optional
`digits`, `period`, `algorithm` (default 6, 30, SHA1). A TOTP value is a base32
seed or an `otpauth://totp/` URI; URI parameters win over tags.
