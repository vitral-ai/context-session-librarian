# CSL secrets protocol (v1)

Wire format between the `csl secrets` kit and the `csl-secrets` service.
Spec: `secrets-provisioning-spec.md` sections 6-9.

## Transport

- Request subject: `csl.<tenant>.ctl.secrets.<caller>`. The caller is the
  NATS-authenticated agent; the service trusts the subject, nothing in the body.
- Reply: the caller's private inbox (`_INBOX.csl.<tenant>.<caller>.*`), plain
  NATS request/reply over the existing TLS.
- Bodies are UTF-8 JSON objects. Unknown fields are ignored.
- These subjects and replies are excluded from mirror, hub history, export and
  audit bodies.

## Requests

Every request carries `v` (1) and `op`.

| op | Fields | Mode needed |
|---|---|---|
| `list` | none | any assignment |
| `get` | `secret`, `pub` | `use`, type `stored` |
| `code` | `secret`, `pub` | `code` (or `use`), type `totp` / `received` / `person` |
| `login.codex` | `code` (`^[A-Z0-9]{4}-[A-Z0-9]{5}$`), `request_id` | `use` on collection `codex-login` |
| `admin.role.put` | `role`, `grants: [{collection, mode}]`, `coordinator_assignable`, `assigns_roles?` | owner |
| `admin.role.delete` | `role` | owner |
| `admin.role.list` | none | owner, role assigner |
| `admin.reindex` | none | owner, role assigner |
| `admin.assign.add` | `identity`, `role`, `until?` (RFC 3339) | see Admin scope |
| `admin.assign.remove` | `identity`, `role` | see Admin scope |
| `admin.assign.list` | `identity?` | see Admin scope |
| `admin.put.key` | `secret` | as `admin.put` |
| `admin.put` | `secret`, `tags`, `pub_in`, `sealed_in` | see Admin scope; refuses an existing name (use `admin.rotate`) |
| `admin.rotate` | `secret`, `pub_in`, `sealed_in` | see Admin scope |
| `admin.tag` | `secret`, `tags` (only the tags to change) | see Admin scope |

### Admin scope

Kinds of caller (phase A, PR #255; role assigners replace the delegated route, sec-service PR #312):

- **Owner credential**: every admin op. Only the owner creates, changes or
  deletes roles and sets `coordinator_assignable` and `assigns_roles`.
- **Role assigner**: an ordinary agent credential holding a role put with
  `"assigns_roles": true` (owner only, never coordinator-assignable, may have no
  grants; comms-orchestrator holds `secrets-role-assigner`). On its own
  `ctl.secrets` it may list roles and every assignment, reindex, and assign or
  remove any existing role for other identities, except roles with
  `assigns_roles`, which only the owner assigns or removes (otherwise two
  holders could hand each other any role). It never defines roles, writes
  secrets or assigns to itself. Runtime and machine kinds, forks and the person
  identity get no power from it. There is no delegated route any more.
- **Ordinary agent credentials**, comms-orchestrator's included: no admin power
  except what a role grants:

| op | Allowed for an ordinary agent when |
|---|---|
| `admin.put.key`, `admin.put`, `admin.rotate` | it holds `admin` mode on every collection of the secret (from its tags, new and existing) |
| `admin.tag` | it holds `admin` mode on every collection of the secret; changing `collections` is owner only |
| `admin.role.put`, `admin.role.delete` | never; `admin.role.list` and `admin.reindex` only for a role assigner |
| `admin.assign.add`, `admin.assign.remove` | the identity is not the caller, and either it is a role assigner and the role has no `assigns_roles`, or the role is `coordinator_assignable` and the identity lists the caller as a coordinator |
| `admin.assign.list` | it is a role assigner, or the caller is a coordinator of the one identity asked for, or asks for itself |

- Nobody but the owner assigns a role to itself.
- Anything else is refused with `wrong_mode`.

### Identity kinds (phase B, PR #278)

The registry's agent kind narrows what any role grants:

- **Runtime and machine identities**: every `admin.*` op is refused with `wrong_mode`.
- **Forks** (an agent with `forked_from`): hold no roles. `list` is empty and `get`/`code` answer
  `not_assigned`, even if an assignment is stored; `admin.assign.add` for a fork is refused with `bad_request`.
- **The person identity**: every op is refused with `wrong_mode` for now.

`pub` is the kit's ephemeral X25519 public key, 32 bytes, standard base64
with padding. One fresh key per request; the kit never reuses or stores it.

## Sealed replies (`get`, `code`)

Algorithm: NaCl sealed box (`crypto_box_seal`: X25519 + XSalsa20-Poly1305 with
an ephemeral sender key). Python: `nacl.public.SealedBox`. Go:
`golang.org/x/crypto/nacl/box.SealAnonymous` / `OpenAnonymous`.

Reply:

```json
{"v": 1, "secret": "<name>", "sealed": "<base64 sealed box>"}
```

Sealed plaintext (JSON, UTF-8):

```json
{"secret": "<name>", "pub": "<the request's pub>", "kind": "stored|totp|received|person",
 "value": "<value or code>", "expires_at": "<RFC 3339, codes only>"}
```

The kit refuses the reply unless `secret` and `pub` inside the plaintext equal
the request's, so a reply sealed for another request or secret is useless.

`received` and `person` codes: the immediate reply is unsealed
`{"v": 1, "secret": ..., "request_id": "<uuid>", "pending": true}`. The code
arrives later on the caller's inbox subject
`_INBOX.csl.<tenant>.<caller>.secrets.<request_id>` as a sealed reply sealed to
the same `pub`. (Phase D; the kit keeps the private key in memory only while it
waits, bounded.)

## `login.codex` (phase C, U4)

The kit runs `codex login --device-auth` on the target and sends the 9-character
device code. The kit subscribes to `_INBOX.csl.<tenant>.<caller>.secrets.<request_id>`
before sending. csl-secrets checks the grant (forks and the person identity hold none),
replies at once `{"v": 1, "request_id": ..., "pending": true}`, and forwards
`{target, code, request_id, attempt_id}` as a plain request on `csl.<tenant>.approve.codex` to the
approver (a service user signed in to the plan account in its own browser profile).
The approver replies once `{state, message, attempt_id}`; a timeout, or an `attempt_id` that is not
this forward's (32 lowercase hex, generated by csl-secrets), becomes `failed`. The approver refuses
a forward without a valid `attempt_id`.
csl-secrets then publishes the final `{"v": 1, "request_id": ..., "state":
"approved|person_needed|failed", "message": ...}` to that inbox subject. The kit
waits at most 15 minutes. A malformed code is `bad_request`.

Person check: when OpenAI shows a Cloudflare check (`security_wait` that does not clear,
or `captcha`) and the approver runs with `--person-wait`, it hands the page to a person:
it closes its Playwright browser entirely and opens a plain Chromium (no automation flags,
no debugging pipe) at that URL on the Xvfb display, with its own profile (`<profile>-person`;
the approver refuses one that resolves to, aliases, contains or sits in `--profile`),
and logs `codex_handoff`. It sends one
`{"v": 1, "op": "login.codex.notice", "request_id", "attempt_id", "page", "wait_seconds", "account?"}` on its own
`csl.<tenant>.ctl.secrets.<approver>`. csl-secrets accepts it only from the approver
identity and for a pending `request_id`, relays
`{"v": 1, "request_id", "state": "person_wait", "page", "account", "wait_seconds", "hint"}` to that request's
inbox subject, and replies `{"ok": true}`. The relayed notice also carries `coordinators`:
the target's coordinators from the registry (at most 4). The kit shows the device code, its
URL, the deadline and what to do in the requesting agent's own conversation, and sends the same
by urgent CSL only to those coordinators; nobody else gets the code (`--notify AGENT` gets the
code-free text). With no coordinator in the registry, only the agent's own conversation has it. The kit then keeps waiting for the
final reply. The person views the plain browser through an SSH tunnel and finishes the
sign-in and the code approval there (a second tab, on that display only, shows the device
code from a 0600 file removed afterwards), then closes the window. The approver only watches
from outside (is the process running) and replies `person_needed` ("a person took over");
the kit then keeps codex waiting up to 10 more minutes and exits 0 once codex signs in, 3 if not. If the window is still
open when the wait ends, it is closed and the reply is `person_needed` ("not completed in
time"). The approver never goes on in its own
browser after a person's check.
csl-secrets' `approver_timeout` must cover the person wait plus the normal run (15m); the
kit waits 16 minutes.

## Ingestion (`admin.put`, `admin.rotate`)

The value must not cross NATS in plaintext either. Two steps on one connection:

1. `{"op": "admin.put.key", "secret": ...}` returns `{"pub_in": ..., "ttl_s": 60}`,
   a fresh service key held in memory for that caller and secret only.
2. `{"op": "admin.put", "secret", "tags", "pub_in", "sealed_in"}` where
   `sealed_in` is the sealed box, to `pub_in`, of
   `{"secret": ..., "pub_in": ..., "value": ...}`. The service refuses an
   unsealed value, checks the binding, uses the key once and drops it.
   `admin.rotate` is the same with no `tags`.

## `admin.tag`

`tags` holds only the tags to change; they are merged into the existing ones,
and an empty string removes a tag. `type` cannot change (`bad_request`); only
the owner changes `collections` (`wrong_mode`).

## Refusals

```json
{"error": "<code>", "message": "<one line, never a value>"}
```

| code | Meaning |
|---|---|
| `not_assigned` | No current assignment grants this secret's collection |
| `wrong_mode` | Assigned, but not with the mode this op needs |
| `unknown_secret` | No such secret in any collection visible to the caller |
| `wrong_type` | e.g. `get` on a `totp` secret |
| `channel_not_connected` | The secret's factor channel has no backend yet |
| `revoked` | The caller is unknown to the registry or revoked |
| `bad_request` | Malformed body, bad `pub` |
| `unavailable` | Vault or state read failed; retry later |

Unknown secret names are answered with `not_assigned` to everyone but the
owner, so names are not revealed; the owner gets `unknown_secret`.

## TOTP secrets

The stored value is a base32 seed or an `otpauth://` URI. Optional tags
`digits`, `period`, `algorithm` (defaults 6 / 30 / SHA1); URI parameters win.
The service computes the code (RFC 6238); the seed never leaves it.

## `list` reply

```json
{"v": 1, "secrets": [{"name": "...", "type": "stored", "provider": "google",
  "account": "...", "step": "password", "usage": "...", "channel": null,
  "collections": ["..."], "modes": ["use"], "rotate": "locked"}]}
```

`rotate` is optional. `"locked"` (the vault tag `rotate=locked`) means the
value is rotated by the owner only: `admin.rotate` is refused with
`wrong_mode` for anyone else, the kit does not offer rotation for it, and only
the owner sets or clears the tag.

## Test vector

`tests/fixtures/secrets_protocol_vector.json` holds a fixed recipient private
key, a sealed reply produced by the Go service code, and the expected plaintext
(a fake value). Both test suites open it; the Go suite also opens one produced
by PyNaCl.
