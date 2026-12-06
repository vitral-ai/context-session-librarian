# Changelog

## 0.5.27

- Include reviewed comms #380: let later independent Codex frames settle past
  an old-thread-fenced operation without acknowledging that old frame or handoff.
  Collector-only installs without comms enrollment are unaffected.

- Add an observational standalone target eligibility probe bound to the full
  transfer intent, fresh nonce and expiry. Report local fresh/return eligibility,
  conflict or uncertainty without creating locks, journals or provider files,
  refreshing credentials, or changing writer authority. Full incoming ancestry
  remains an acquired-time check.
- Add read-only source stopped-and-released evidence using the installed Host
  observation helper, exact completed release and current local released fence.
- Support broker-authorized cancellation of an exact released, unacquired handoff.
  Persist the recovery intent before exchange; reconcile source authority only
  after the exact Registry cancellation receipt and fresh active writer agree.
  Lost acknowledgements recover with the same recovery ID. Cancel readback is
  observational and never repairs an unreconciled local fence.
- Harden lock identity admission and bounded observational reads, including safe
  WAL reuse and private regular-file checks. Existing stage and sign-in paths
  retain their interfaces. Paired Host and Registry support is required for the
  new recovery operations; parked historical transfers are not auto-recovered.

## 0.5.26

- Support a conservative standalone return to an unchanged retired Codex or
  Claude checkpoint. Require the saved exact release inventory and authenticated
  handoff history, complete-record transcript ancestry and unchanged companions.
  Archive old bytes privately and publish companions before the primary under the
  native lock, with durable exact-request crash recovery.
- Keep proven post-acquire return conflicts durably fenced with their acquired
  receipt; ambiguous I/O stays unresolved. Missing historical proof and changed
  retired checkpoints refuse before acquisition. Older releases without saved
  proof cannot authorize replacement; forward moves remain supported.
- Include inherited comms PRs #349 and #351–#358: invitation and resumable join installer, pinned
  private bootstrap, owner inventory/channel checks and credential reissue.
  Report exact local credential expiry separately from fleet delivery, and fence
  delegated inspection and directional receipts against identity changes.
- Include optional secrets-kit/approver fixes #360–#362: keep Codex waiting
  after a person handoff, report an immediately failed plain-browser start, and
  optionally check view-tunnel readiness before notifying the person. These paths
  require an explicitly running kit/approver; ordinary collector installs are unchanged.
- Include #364's fixed-reason startup diagnostics and browser-liveness checks
  throughout view setup, and #365/#366's recipient-scope repair. #368/#369
  print device approval details to the requesting agent and send them only to
  registry-selected coordinators; arbitrary notice overrides remain code-free.
- Include #372's ACS email endpoint repair: require a canonical HTTPS ACS origin
  and refuse redirects before sending the managed-identity credential.
- Include #367's explicit comms-join recovery for local app-server conflicts and
  expired unfinished invitations. Include #370/#371's native-window reports and
  Claude delivery holds when the registered native window is missing or duplicated.
  Upgraded comms installs gain duplicate/zero-window detection, second-window hook
  warnings, held delivery while ambiguous, coordinator notices and status lines.
  Collector-only installs without comms enrollment do not enable these behaviors.

## 0.5.25

- Support personal collector sign-in with `--device-code`: display the verification
  URL and user code, honor polling interval and slow_down, and refuse denied,
  expired or late approvals before saving credentials. Validate the signed owner
  and original installation ID before storing a device-flow token.
- Offer device approval on headless Linux; preserve PKCE if the initial device
  request definitively rejects that client. Explicit device mode remains strict.
- Allow `--reuse-existing` to validate the exact enabled profile and live collector
  identity without repeating consent, registration or checkpoint initialization.
  `--expected-account-id` refuses a different owner. Default GUI PKCE is unchanged.
- Include the Linux new-machine installation kit and owner runbook: checksummed
  source archives, locally generated machine keys and user-service setup for
  approved agent/coordinator pairs. Live issuance still requires owner approval.
- Include the optional Codex approver's plain-browser person handoff, with
  distinct resolved profiles and a private, exclusively created device-code page.
  Renew NATS receiver credentials before attaching the inbox.

## 0.5.24

- Normalize computed Claude destinations to the Windows extended-path namespace
  before existing containment and reparse checks. Cross-device staging and
  explicit same-ID import can create an absent destination under the configured
  Claude home without a false native_destination_conflict. Preserve the native
  UUID, bytes and exact-request replay; generic Claude transfers share the fix.

## 0.5.23

- Send the exact source writer generation on standalone handoff release. An
  adopted source can release to the targeted device without a false writer_fenced
  refusal. Acquire, readback and the Registry authority checks are unchanged.
- Include the inherited approver response-expiry and Google sign-in procedure
  updates: 20-minute answer validity, per-rule secret selection, one value per
  page, and Host-prefixed device-code matching.

## 0.5.22

- Replace superseded v0.5.21; do not install that release. Preserve its collector
  Host environment binding, auth lifecycle handling and existing profile state.
- Refuse duplicate pending Codex login request IDs atomically and route notices
  and replies by a fresh server-minted attempt ID. The paired approver requires
  and echoes that ID; completed attempts cannot receive stale notices after reuse.
- Validate approver request IDs before use and name evidence files by the trusted
  attempt ID, refusing path-like IDs before browser or evidence work.
- Include the configured approver's validated person-check notice relay and
  bounded wait-and-resume handling for a human browser check.
- Reject shell wrappers as laptop CSL launchers before issuing credentials;
  delegated laptop offboarding can remove its local hooks, mailbox and mapping.
- Keep laptop forks owner-opened: print the resume command, start no local tmux
  or Claude process, and wait for the delivery ACK. Offboarding and discard report
  running forks for the owner to close, without signaling processes or tmux;
  repeated discard preserves a still-running fork's transcript and profile.
- Attribute long scheduled NATS control-lock waits and holds in diagnostic logs,
  and collect scheduled delivery snapshots outside that mutex.
- Add an optional approver person-wait flag for the relay-view tunnel, removed
  after approval, timeout or failure.
- Gate release publication on an exact reviewed tree, successful exact workflow
  runs and canonical repository/tag readback, stopping on any failed gate.

## 0.5.21 — superseded; do not use

This release inherited a pending-login notice routing defect; use v0.5.22 instead.


- Add owner-attested Host environment binding for existing local collector profiles,
  serialized through the running watcher or installation lock. Preserve the same
  device, user settings, selection, checkpoints and writer fences; report local
  persistence separately from exact Registry publication.
- Preserve ordinary credential refresh and revocation handling while checking
  the authenticated identity for a bound profile during registration.
- Include secrets role-assigner administration using the caller's own credential,
  legacy tag preservation, and approver handling for missing TOTP secrets and
  bounded passive waits on self-clearing verification pages.
- Allow delivery admission and release to wait for the shared control lock while
  keeping saved handoff identity and confirmed-response requirements.
- Keep conversation history and unread scans off the delivery RPC path, with
  bounded read concurrency and identity revalidation before replying.
- Re-read unmatched approver pages with their titles before refusing them, and
  improve laptop onboarding rollback and enrollment-witness timeout handling
  when the existing CSL configuration directory has normal 0755 permissions.

## 0.5.20

- Preserve the current collector refresh credential when connection setup proves
  that no HTTP request bytes were sent, allowing the existing watcher backoff to
  recover after DNS, connection or TLS-handshake failures without browser approval.
  Failed writes, lost responses and earlier unresolved attempts remain fail-closed.
- Include the NATS team-status fixes merged since v0.5.19: exact Codex completion
  evidence on its originating route, held-message drop notices, suppression of
  bare-ack reminders, and proven not-acting turn reporting.
- Include laptop issue-onboarding rollback after a failed installation, acceptance
  of Claude's default settings permissions, and already-acknowledged test handling.

## 0.5.19

- Add a manifest-only workspace retained probe using the running watcher and
  collector grant. Each check verifies the exact manifest and committed generation
  without downloading objects or touching a fetch destination or journal.
- Route an exact current-head move-pin request through the Registry pin operation
  with its pin commitment, preserving prior move pins and exact lost-ACK replay.
- Include the optional worker/orchestrator role in agent onboarding and team files
  merged since v0.5.18.
- Include the Codex approver service profile and fixed secrets login commands
  for Codex, Claude and GitHub merged on main; child login credentials remain
  confined to the child environment.

Workspace handoff requires the paired Host and Registry; the retention probe is
a point-in-time check and does not create a new pin.

## 0.5.18

- Treat the workspace store's unsettled move-pin limit as a terminal,
  request-bound `workspace_pin_limit` refusal, preserving its original digest.
- Retry ordinary writer revision conflicts with exact durable snapshot/writer
  checks, unchanged requests and a three-attempt bound. Drift and exhausted
  attempts preserve the existing local intent and fence.
- Retry account-busy refusals for writer preflight/readback and fixed writer
  calls with Retry-After and jitter. A shared budget admits at most eight
  Registry submissions within 45 seconds, including mixed errors and credential
  refresh. Credential recovery keeps its own timeout; no Registry retry follows
  expiry, and refresh is skipped when no retry remains.
- Inherit the agent fork command and fork startup/cleanup fixes, delegated
  read-only status, identity-kind and person-key enrollment/renewal support,
  runtime OIDC exchange, runtime/machine client configuration and clearer
  secrets-service refusal messages merged since v0.5.17.

Workspace transfer requires the paired Host and Registry release; publishing CSL
alone does not enable workspace storage or commission installed services.

## 0.5.17

- Add watcher-mediated workspace-push and workspace-fetch for the installed Host.
  Collector credentials stay inside CSL; fixed private spools, bounded hash checks
  and the native writer lock bind each request to its session and watcher.
- Recover lost workspace commit replies through the exact durable receipt;
  restore an explicit retained manifest at its committed generation. Requires
  the compatible Host and Registry workspace API; publication does not enable it.
- Treat a removed collector device as terminal not_paired for workspace requests.
- Preserve the last synced checkpoint when Resume holds the native lock before
  a watcher pass can start; exact snapshot and current-byte checks still gate adoption.
- Include intervening CSL agent operations and secrets tooling: delivery settings
  and urgent retry guidance, team onboarding/status/roles/offboarding, connector
  watchdog and serialized configuration, delegated service-user installation,
  and sealed secrets replies with scoped delegation and rotation locks.
- Include one-step agent fork and registration, with one agent binding per session.

## 0.5.16

- Serialize standalone writer adoption, targeted release and same-ID staging
  through the running collector watcher while retaining its installation lock.
- Report the verified watcher birth identity alongside its PID, and bind mutation
  requests to that exact owner, installed Host receipt and durable request intent.
- Acquire the target-bound Registry handoff before downloading the scoped package;
  recover lost replies using the same request and generation without duplicate effects.
- Preserve full Windows uint32 exit statuses in standalone stopped proofs; other
  process identities retain the 0–255 range.
- Keep pending readback free of mutations. Standalone Resume requires the paired
  Host and Registry contracts; cross-device transfer requires a positive source generation.

## 0.5.15

- Identify the macOS collector watch supervisor using the boot-session UUID and
  full kernel process start time from libproc. Require the existing private
  installation lock and matching incarnation; partial, inaccessible or exited
  process reads leave watch_pid absent.
- Exercise native SDK layout and real process/lock ownership on macOS CI.

## 0.5.14

- Label browser sign-in as COLLECTOR approval, display its link, attempt browser
  opening without delaying callbacks, and report progress while waiting. Explain
  that this approval uses a browser link rather than a machine user code.
- On timeout, show a retry command preserving the profile, runtime and settings,
  with PowerShell quoting on Windows. Protected manual/recovery URLs stay private.
- Include the intervening NATS updates: team status and receipts, agent hierarchy
  and message purpose, move/drain and standby ownership, delivery expiry and
  callback recovery, bounded connector lifecycle, and machine outage telemetry.

## 0.5.13

- Accept managed pool collector stable-v2 assertions with explicit stable mode,
  canonical image identity and distinct assignment and request IDs.
- Require stable device identity and exact signed environment/generation on
  enrollment and retained journal reuse; refuse legacy credentials without replacement.
- Pool activation requires the paired issuer, controller and qualified v2 image.

## 0.5.12

Accept the stable Registry device returned by managed pool enrollment while
keeping rotating credential sessions and signed assignment checks. Launch
observation uses the same validated device binding. Pool restarts can retain
one recording when paired with compatible issuer and Registry authority fences.

## 0.5.11

Recover a retained Connect enrollment through a fixed same-installation personal
consent and recovery command. Keep credentials inside CSL, preserve collector
checkpoints, validate the exact account/device before credential replacement,
and bind retries to the original challenge and receipt. Expired consent preserves
prior credentials; TERM/INT cancellation removes the private authorization file.

## 0.5.10

Show native Codex thread names and Claude agent titles, with explicit Claude
custom titles preserved. Otherwise use the first human message after filtering
injected instructions and environment blocks. Refresh title-only Codex index
changes without changing transcript bytes, and mark authoritative publisher
titles so Registry backfill preserves them.

## 0.5.9

Keep healthy managed Codex recordings uploading when retained recordings use a
version below the existing parser floor or an unsupported text format. Report
refusals per native session without changing the profile or recipe. Preserve
header provenance, duplicate-ID fences and incomplete final-flush reporting.

## 0.5.8

Resume a synced, stopped keeper-managed recording in place on its original
device by acquiring its first writer. Keep unmanaged recordings refused with
a specific stop-proof diagnostic. Recover exact acquisition and launch retries,
including host readback after the active collector advances the snapshot.

## 0.5.7

Add the installed typed owner-local Resume adapter for explicit check, release,
import and managed run. Preserve same-native-ID writer locks and replay journals;
bind host admission to the exact resolved target, writer generation and collector
profile. Require personal collector pairing and configured targets, refusing
unsupported hosts and unsafe or cyclic paths with bounded diagnostics.

## 0.5.6

Add bounded, server-attested collector installation identity for owner checks.
The probe returns only account/device IDs, refuses uncertain earlier refreshes
under the OAuth lock, and preserves collector diagnostics.

## 0.5.3 — 2026-11-26

- Accept Codex 0.169.0 and newer stable CLI versions when all transcript records
  match the existing managed text schema, including 0.172.0. Preserve the existing
  profile and runtime binding; unknown schemas still refuse before upload.
- Explain workload format refusals in short collector status.

## 0.5.2 — 2026-11-26

- Add explicit same-native-ID Resume for raw Codex and Claude packages under
  the registry single-writer handoff. Managed source stop receipts, installation
  attestation and durable local journals fence old writers and interrupted imports.
  Default imports still Fork; direct opening and history-base Resume are refused.
- Read release versions from packaged data, avoiding stale Python bytecode after
  same-second upgrades.
- Honor issuer-advertised refresh replay grace while preserving explicit opt-outs
  and tighter local limits. Existing ambiguous refreshes still require sign-in.
- Regress completion on the next pass after all raw bytes were acknowledged but
  the view upload was interrupted, for both Codex and Claude.

## 0.5.1 — 2026-11-26

- Offer a first-run upload choice, defaulting to new sessions, with last N,
  everything and folder options. Existing profiles keep their selection.
- Show short status, optional verbose/JSON output and a read-only progress view
  explaining when the terminal can close while the background collector runs.
- Report sign-in recovery with a suggested command, preserving saved manual
  browser and callback-port settings; legacy profiles get forwarding instructions.
- Correct isolated native-validation HOME and compact-hook assertions, and make
  the private FD9 test fixture wait for PID publication instead of panicking.


## 0.5.0 — 2026-11-26

- Collect sessions after cheap discovery, prioritizing pending small sessions across
  providers. Stream transcript preparation and uploads under normal per-pass
  byte/time budgets; retry large sessions with a dedicated growing allowance.
- Configure upload choice before enabling collection: new sessions by default,
  last N plus new sessions, everything, or recorded working-directory folders.
  Existing selections remain unchanged. Short status, verbose rows and versioned
  JSON expose pairing, progress totals and optional lock-bound watch identity.
- Isolate malformed sessions so healthy peers continue; retain explicit titles,
  derive default titles from real user text and preserve unchanged native bytes.
- Add approved-pair agent messaging, compact reply envelopes, scoped history and
  NATS delivery alongside existing transports. Owner configuration is required.
- Include managed Connect enrollment bindings and workload producer fixes from
  reviewed main. Collector installation alone starts no service or upload.

Raw sync remains opt-in and uploads secrets unchanged. Backup version changes
start a fresh capture; finish pending runs using their original producer.
Historical releases and native compatibility evidence remain unchanged.


- Frame bridge text injected into native conversations as
  `[Message from=<agent>; session=<sender conversation UUID>; task=<UUID>]`
  without the authorization notice text. Tool-result `notice` fields are unchanged.
- Add an optional `session` field to followup/send_message requests and
  progress/final events, validated as a UUID and taken from the sender's
  registered agent conversation. Receivers accept it or its absence; without it
  the header omits `session`. Unknown fields are still rejected.
- Send `session` only to peers that opt in with `peer --send-session` or
  `peer-session PEER --enable`. It is off by default because 0.4.2 and earlier
  receivers reject the field; enable it after the peer is upgraded.
- Breaking: followup and send_message requests are accepted only when their
  `source` is in the delivering peer's `allow_sources` (previously mailbox-only),
  because the header no longer names the peer. Admit senders for existing peers
  offline with the new `peer-sources PEER --allow-source NAME`. Held requests
  from sources that are not admitted are marked rejected instead of injected.
- A `session` is accepted only from peers with `send_session` enabled: requests
  carrying it are rejected, events have it dropped. Events must come from the
  agent the task targeted on the same peer; stored events that no longer match
  are never injected or returned by `wait`.
- Published events store the session; `watch` strips it while the peer's
  `send_session` is off, so `peer-session PEER --disable` recovers a peer that
  rejects the field.
- Body lines starting with `[Message ` are prefixed with `> ` in injected text,
  and request text with a carriage return outside CRLF is rejected.

## 0.4.2 — 2026-11-15

- Removed `gemini` CLI support. Antigravity CLI remains the supported Google
  harness. Commands naming the removed provider and existing v3 packages that
  name it are rejected with an unsupported-provider error; no automatic conversion
  or replacement is attempted. Existing release history and tags are unchanged.

## 0.4.1 — 2026-11-15

- Bind sync snapshot IDs to the complete metadata/inventory/view/package request,
  so metadata-only changes cannot reuse a registry snapshot identity. Canonicalize
  JSON requests for stable replay after lost responses or process restart.

This patch does not expand provider or transport coverage. Mailbox and raw sync
remain experimental; raw sync uploads selected transcript bytes, including
secrets, unchanged. Existing tags and historical release evidence are unchanged.

## 0.4.0 — 2026-11-15

Mailbox, raw sync and the added native provider profiles are experimental.
Raw sync uploads transcript bytes and supported companions **including secrets,
unchanged**; it does not scrub them or apply encrypted-backup protection.

- Avoid repeated parsing, hashing, view rendering and per-session requests for
  unchanged Codex/Claude sync inputs. Add private incremental views, periodic full
  prefix verification and early foreground wakeup for changed histories, while
  retaining acknowledged completeness timestamps and source/view fences.
- Run each foreground sync pass in a fresh worker interpreter. Keep the
  installation lock in the supervisor, resume checkpoints after crashes with
  bounded backoff, and report native signal/exit codes without echoing transcript
  diagnostics. Document optional user-managed restart policies.

- Add experimental task-independent bridge mailbox v1 with durable send/receive,
  explicit acknowledgement, correlated replies and endpoint/content-bound IDs.
- Resolve optional owner grants locally and dynamically, separately from inbox
  admission. Messages never activate models or execute work, including with a grant.
- Expose the same mailbox through CLI and fixed-agent MCP tools for Codex/Claude
  clients; bounded real exchanges, Claude hook/MCP sessions and isolated SSH
  container transport have been exercised. Physical cross-OS/WAN mailbox delivery
  remains unverified. Legacy coordination behavior is retained.
- Add explicit grant replacement, inspection, expiry and optional endpoint-bound
  owner-admin MCP tools; logical CLI rejection exits nonzero and MCP reports errors.
- Add session-bound, bounded boundary hooks and a separately opted Codex native
  queue notifier requiring a local activate grant and an existing owned runtime.
  The Gemini messaging adapter is specified only; arbitrary idle Claude activation
  is not implemented. This is separate from Gemini's local file/provider support.
- Add an isolated full synthetic test runner with a tested native-version floor;
  actual native hook/queue gates use fabricated loopback provider responses.
- Add an explicit, configurable raw session collector: browser PKCE, private
  rotating credentials, device registration, local scope/status, one-pass and
  foreground sync. No registry defaults or automatic services are installed.
- Preserve raw snapshots with resumable byte ranges, stable revisions, prefix
  hashes, view generations and restart checkpoints. Bind all SQLite DB/WAL
  inputs to a single captured inventory and retry changing sources.
- Add local metadata/inventory/view adapters and raw native-file v3 packages for
  Codex, Claude Code, Gemini CLI and Antigravity CLI. Gemini native resume remains
  unverified; Antigravity has bounded CLI 1.5.9 reconstruction and owner text-recall
  evidence. Public
  v0.3.0 cannot import v3 packages.
- Include bounded Codex 0.169.0 external history-base chains in raw inventories,
  inherited views and v3 packages. Import rebinds identities and byte coordinates
  while retaining paginated references; unsupported/missing ancestry rejects.
  Native read evidence requires Codex's projection-cache reconstruction; import
  itself does not activate threads or claim model recall.
  A cold-home native `thread/read` still needs an explicit owner-selected activation
  to reconstruct Codex's projection cache; installing files alone is insufficient.
- Add synthetic HTTP, credential, crash/recovery and privacy tests. Real identity,
  registry, native resume and remote-environment validation remain separate.

## 0.3.0 — 2026-11-14

- Add an optional experimental bridge for existing Codex conversations: delegate,
  message, progress/final events, interrupt and continue with stable task receipts.
  Setup is explicit; no SSH service, global daemon or account is created.
- Include a bound MCP adapter and an explicit client-only origin mode. Client-only
  waits deliver events through tool results, without automatic idle wakeup.
- Include macOS app prototype source and a tracked-file packaging builder, without
  a validated app binary, notarization or automatic pairing. Real Linux–Mac LAN
  coordination is exercised; Internet, Windows and Claude live coordination remain
  unvalidated.

- Add use-case guidance and a dated, reproducible native-import comparison,
  distinguishing configuration migration from conversation copies and packages.
- Summarize recognized content, known transformations/state omissions and actual
  structural validation after conversion/import, without changing JSON schemas.
- Clarify new destination UUIDs versus receipt-based receive reuse; preserve
  existing copy, migration and cleanup semantics.

## 0.2.2 — 2026-11-11

- Show the installed launcher's version and explain a different `csl` on PATH.
- Guide team connections toward local sessions to send or an inbox to receive,
  respecting read-only access without automatic transfers.
- Include labeled inherited evidence by default in `why` for a selected session;
  retain global search duplicate controls and explain relevant filters.
- Read full source history in `show`, with `--tail` and `--reverse`, chronological
  role labels and a message-count limit instead of shortened index snippets.
- Offer interactive `scrub-all` across the current export/share review, requiring
  confirmation before replacing earlier keep decisions; preserve original files.
- Create native cuts exclusively with private `0600` permissions, including under
  a permissive umask; refuse existing files, symlinks and concurrent destinations.

## 0.2.1 — 2026-11-10

- Rename the visible product to Context Session Librarian (CSL), retaining the
  `csl` command, capabilities, formats and storage paths. The canonical repository
  URL is now `https://github.com/vitral-ai/context-session-librarian`.
- Simplify the README around installation, finding conversations and transfers;
  retain experimental backup scope, dependencies and recovery-key requirements.

## 0.2.0 — 2026-11-10

Normal release preparation; the **backup feature is experimental**. F0–F3 are
included; F4 scheduling, F5 retention/GC and new human recovery pilots are not.
Existing v0.1.0/v0.1.1 tags, notes and participant versions remain unchanged.

- Add Linux/Codex manual encrypted backups with exact native and explicit portable
  profiles, bounded immutable age containers and encrypted detailed catalogs.
  Archives are included; agent forks are opt-in. Metadata-only native states are
  preserved/quarantined without invented messages. Local secret policy defaults
  to stop; retain requires explicit acceptance and scrub requires portable.
- Add conversation/version-key incrementals with explicit logical heads, separate
  complete/partial pointers, honest stale/missing-local coverage and verification
  debt. No deletion propagation, mtime-only reuse or automatic repacking.
- Add durable encrypted plans, stable uncertain-write adoption, distributed resume,
  multiple source identities and fenced execution generations. Restore verifies
  selected bytes before installation and retains per-member receipts/conflicts.
- Add reviewed future-only public-recipient rotation, private local epoch maps,
  plan/config/producer/generation binding and crash reconciliation. Old checkpoints
  retain their key dependencies; no historical re-encryption or revocation claim.
- Harden exclusive capture/age/download destinations and ZIP preflight/streaming;
  bound URL-password scanning on long non-URL tokens (detector rules2).
- Require externally installed optional pinned age1.3.2 and explicit operational/
  external recovery recipients. Synthetic manual stdin/FD recovery is tested;
  positive keyring/headless operation remains unvalidated. No timer is installed.

Phase evidence and release fixed-SHA validation are documented in `docs/BACKUP.md`,
F0–F3 technical reports and `RELEASE.md`. Synthetic/local mocks, real-age tests and
bounded live backend evidence have distinct scopes; none establishes universal
native/model continuity, WORM availability or production custody.

## 0.1.1 — 2026-11-09

Release readiness: 268-test runtime validation, plus exact publication commit CI,
clean tag installation and synthetic demonstration recorded in GitHub Release.
v0.1.0 remains unchanged. Existing human pilot stays pinned to v0.1.0 unless
its study version is explicitly changed; do not mix participant versions.

- Index readable function/custom tool results and include them in default recall,
  with historical call IDs/source lines and matching excerpts in long results.
  Refresh older cached indexes once without losing annotations. Keep derived
  SQLite data/sidecars private; do not execute historical calls or decode opaque
  content. This correction is not included in v0.1.0.

- Project supported completed historical tool calls/results into Codex 0.166.0's
  visible history during canonical conversion, with explicit
  `csl_imported_history` labeling, preserved correlation/errors, and documented
  unknown-duration display placeholders. Native model history remains unchanged.
- Review/scrub duplicated historical display arguments as business data so native
  metadata exclusions cannot leave sensitive `id`/`signature` values behind.
- Add frozen benchmark regressions, repeated-import/roundtrip checks and isolated
  native visibility assertions. This correction is not in the published v0.1.0 tag.

## 0.1.0 — Published 2026-11-05

Published as tag `v0.1.0` at `edd05bb20eb145dea6178d548f1363b9516102af`;
253-test runtime validation record. The initial license/secret-review PR was merged on November 4;
consolidation PR #6 was merged on November 5 at
`4c7dee029a4525491307030998b79baa0b25a7e0`. Publication tags and dates are recorded
in [GitHub Releases](https://github.com/vitral-ai/codex-session-librarian/releases),
not inferred from this heading. Publication must target the exact selected, verified commit.

- Scope secret-scan identity exclusions to native metadata instead of arbitrary
  tool arguments, and parse embedded JSON arguments before sanitizing them.
- Reject user text with reserved native policy prefixes when conversion cannot
  preserve it without reclassifying history; keep historical policy quarantined.
- Verify migration source identities against release metadata and package manifests,
  including cached receives.
- Publish imported histories through private staging and exclusive atomic links,
  so interrupted copies cannot expose partial native JSONL. Retain and report
  already completed imports after a later batch failure.
- Add a manual, model-free native-validation workflow with fixed CLI versions,
  explicit migration opt-in and required media sandboxing.

- Clarify batch-upload completion: suppress per-session recipient instructions
  and print one whole-migration restore command with the completed session count
  and current-folder guidance, without a placeholder project path.

- Explicit `--repair-legacy-compaction` recovery for old Codex portable copies
  with one orphaned final summary annotation. Pending migration exports can
  recover without resending completed shares; source files and readable turns
  remain intact, and missing hidden context is explicitly labeled.

- Refresh Codex's native resume-picker metadata after import/receive and once per
  migration restore attempt. Add `csl index --native` for already-imported sessions
  that open by UUID but are absent from a running picker's database-only view.
  No history rewrite, UUID changes, direct native DB edits or inference.

- Codex batch migration: `migrate upload`, `download` and confirmation-gated
  archival cleanup, reusing the existing private share/receive exchange.
- Resumable uploads, idempotent downloads and source checksum guards; normal
  interactive sessions are selected without including archives or agent forks.
- Stable recency pagination prevents timestamp-tied sessions being skipped;
  identical already-published migration indexes recover from lost responses.
- Added 12 isolated subprocess migration scenarios, including 125-session
  restore/cleanup and a cold 257-session listing. See
  [migration validation](docs/MIGRATION_VALIDATION.md).

## Initial licensed preparation — 2026-11-02 (historical)

Prepared 2026-11-02. Publication and tag are pending until the release commit is
verified and the corresponding GitHub Release exists. This file is not proof of
publication. Native transcript formats and cross-CLI conversion remain experimental.

### Included

- Apache-2.0 license with Vitral attribution and a distinct CLI `--version`.
- Codex local library: lexical search, evidence-oriented recall, inspection,
  native working forks and archived clones.
- Native Codex and Claude Code ZIP/private-exchange handoffs. Imports create new
  local identities; credentials, project files and installed tools are not copied.
- Explicit canonical-v2 conversion of supported text, completed tools, references,
  embedded images and PDFs. Optional media decoding stays outside the core CLI.
- Local export/share secret review: keep, scrub or cancel for each detected value;
  `--allow-secrets` and `--scrub-secrets` are explicit non-interactive alternatives.
  Scrub edits the output copy, preserving source files and rebuilding checksums.
- Fixed loss of assistant tool-call phase in Claude/canonical → Codex → Claude.
- Reproducible synthetic demo and recorded bounded live validation.

### Verification and limits

See [compatibility evidence](docs/COMPATIBILITY_VALIDATION.md),
[demo](demo/README.md) and the [provider matrix](docs/PROVIDER_MATRIX.md).
Do not infer universal context recovery, compatibility with future CLI versions,
Claude library/search parity, or safe-to-share status from a successful transfer.
Secret scanning is partial and does not redact opaque/binary attachments.

The release regression suite runs in CI on Python 3.11 and 3.13, with separate
core/media jobs. Native localhost loader checks and explicitly paid synthetic
continuations provide separate evidence; CI alone does not establish live recall.
