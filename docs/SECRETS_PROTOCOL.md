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
| `admin.role.put` | `role`, `grants: [{collection, mode}]`, `coordinator_assignable` | owner |
| `admin.role.delete` | `role` | owner |
| `admin.role.list` | none | owner, delegate |
| `admin.reindex` | none | owner, delegate |
| `admin.assign.add` | `identity`, `role`, `until?` (RFC 3339) | see Admin scope |
| `admin.assign.remove` | `identity`, `role` | see Admin scope |
| `admin.assign.list` | `identity?` | see Admin scope |
| `admin.put.key` | `secret` | as `admin.put` |
| `admin.put` | `secret`, `tags`, `pub_in`, `sealed_in` | see Admin scope; refuses an existing name (use `admin.rotate`) |
| `admin.rotate` | `secret`, `pub_in`, `sealed_in` | see Admin scope |
| `admin.tag` | `secret`, `tags` (only the tags to change) | see Admin scope |

### Admin scope

Kinds of caller (phase A, PR #255; the assigner role by Luis's decision):

- **Owner credential**: every admin op. Only the owner creates, changes or
  deletes roles and sets `coordinator_assignable`.
- **Delegated credential** (comms-orchestrator's delegated route, not its
  ordinary agent credential): `admin.role.list` and `admin.reindex`. No write
  bypass: it cannot put, rotate or tag secrets, change roles or assignments. It
  sends on `csl.<tenant>.ctl.secrets.delegated.<delegate>` with replies on
  `_INBOX.csl.<tenant>.delegated.<delegate>.*`; the body format is the same as
  on `ctl.secrets`.
- **Role `secrets-role-assigner`** (Luis's decision; held by comms-orchestrator),
  checked on the ordinary agent credential: `admin.assign.add` and
  `admin.assign.remove` for existing roles and any identity except the caller,
  plus `admin.assign.list`. It never defines roles, and only the owner assigns
  or removes `secrets-role-assigner` itself (otherwise two holders could hand
  each other any role). `csl secrets assign`,
  `unassign` and `assignments` send these on the caller's own `ctl.secrets`.
- **Ordinary agent credentials**, comms-orchestrator's included: no admin power
  except what a role grants:

| op | Allowed for an ordinary agent when |
|---|---|
| `admin.put.key`, `admin.put`, `admin.rotate` | it holds `admin` mode on every collection of the secret (from its tags, new and existing) |
| `admin.tag` | it holds `admin` mode on every collection of the secret; changing `collections` is owner only |
| `admin.role.*` | never |
| `admin.assign.add`, `admin.assign.remove` | the identity is not the caller, and either it holds `secrets-role-assigner` or the role is `coordinator_assignable` and the identity lists the caller as a coordinator |
| `admin.assign.list` | it holds `secrets-role-assigner`, or the caller is a coordinator of the one identity asked for, or asks for itself |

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
`{target, code, request_id}` as a plain request on `csl.<tenant>.approve.codex` to the
approver (a service user signed in to the plan account in its own browser profile).
The approver replies once `{state, message}`; a timeout becomes `failed`.
csl-secrets then publishes the final `{"v": 1, "request_id": ..., "state":
"approved|person_needed|failed", "message": ...}` to that inbox subject. The kit
waits at most 5 minutes (the device code's life). A malformed code is `bad_request`.
Audit and logs keep `request_id` and an 8-hex sha256 prefix of the code, never the code.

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
