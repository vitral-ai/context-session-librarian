# Release operation and published state

## Current provider scope

The current provider set is Codex, Claude Code and Antigravity CLI. Removed
providers are rejected, including in existing v3 packages; see [CHANGELOG](CHANGELOG.md).
The version records below refer to their original published tags, which are unchanged.

## Version records

### v0.5.27 — standalone eligibility and authorized cancellation

#373 adds a target eligibility probe and source stopped-and-released evidence
bound to the exact installed profile, transfer intent, nonce and expiry. These
observations create no journal, lock, SQLite sidecar or provider file and never
refresh credentials. Eligibility reserves nothing and does not prove incoming
transcript ancestry; staging still performs full validation under its native lock.

Explicit cancellation requires the paired broker's scoped authorization and the
Registry's atomic released-but-unacquired check. The exact recovery journal is
durable before exchange. Source authority is reconciled only when the cancellation
receipt and a fresh current writer read agree; lost acknowledgements reuse the
same recovery ID. Cancel readback reports only already-reconciled state and never
performs repair. Ambiguous or conflicting authority stays locally fenced, and the
source workspace pin remains retained.

The release also validates lock identity after acquisition and protects bounded
observational file reads and existing lock namespaces. It retains the v0.5.26
return-support and comms scope below. Inherited #380 lets the Codex connector
settle later independent frames while an old-thread-fenced operation remains
unacknowledged; it preserves the old frame and handoff rather than blocking the
whole queue. Collector-only installs without comms enrollment are unaffected.
Paired Host/Registry deployment and installed product qualification are separate.
No parked transfer is automatically recovered. v0.5.21 remains DO NOT USE.

Upgrade from the exact archive using the original retained prefix. Verify the
full installed commit, binding/workspace/Resume help and the new recovery actions.

### v0.5.26 — proven standalone return to a retired checkpoint

Standalone staging can return Codex or Claude to the same native checkpoint only
when a saved release inventory proves the retired local files are unchanged and
an authenticated handoff binds the exact owner, device, profile and request.
Incoming append-only members must extend complete records; immutable companions
must match. Unsupported rewrites, missing proof and divergent files are refused.
Releases before this support did not save the required inventory and cannot
establish return permission retroactively.

The native lock protects a durable replacement plan and private archive of the
old bytes. Companions publish before the primary, and exact-request recovery
reestablishes file and directory durability before completion. A proven conflict
after acquisition retains the acquired receipt and pending local fence; uncertain
I/O remains unresolved. Neither case launches a provider or releases the source
workspace pin. Oversized return proof does not block an ordinary forward release.

Inherited comms changes add scoped invitations, a resumable join installer and
invite-pinned private bootstrap, owner fleet inventory and directional channel
checks, and credential reissue for existing registrations. Local credential
expiry is reported separately from fleet delivery; join and inspection replies
remain bound to their exact registered identity and persisted credential.

Inherited comms PRs merged into the protected parent:

- #349: owner-operated channel allow/deny and bidirectional confirmation.
- #351: scoped, expiring invitations and exact local-key claim binding.
- #352: invite-pinned private bootstrap and resumable local join installer.
- #353: directional owner channel checks and grant-bound delivery receipts.
- #354: owner-bound expired-credential reissue without changing registration/pairs.
- #355: read-only broker inventory for owner/delegated comms status.
- #356: explicit status/fix commands and local credential recovery.
- #357: scoped join issuance, signed delivery acknowledgement and invited channels.
- #358: exact installed-credential expiry diagnostics, separate from fleet delivery.

Review evidence: cx-verify consolidated CLOSED source/local and protected
merge-carry disposition, CSL `5bd2aa5e-9324-44f9-a899-3084070085ee`, for
protected parent `c778c0e2e20e0f5cdfbc0e9589c3368ab4aa2762`:

| PR | Exact final reviewed head | Protected merge |
| --- | --- | --- |
| #349 | `0ec0ea5c0549da903f982595a29b1b75774ea589` | `63fd1af6` |
| #351 | `e4a8afd843a87a48fee20b86cb117857327140ba` | `d173ba64` |
| #352 | `ee0316870bed9989ab8a54c65c1bdc82a1ac425b` | `9a3a437f` |
| #353 | `4f6b86d5c3c5b9da7208af1bae319117ad26a175` | `62260c69` |
| #354 | `6618caf9b6930eb3710c258619248ee282f26a43` | `a28e1b1d` |
| #355 | `94fd1ac8b559e6eaf0f90147016ed374550b70df` | `8d8ab392` |
| #356 | `ef282de1873008e7ccffb5a2a25339cabc5ace3e` | `032ce0bf` |
| #357 | `066b4122f00d10aa09f64b549209c8556502d081` | `ce87b9e6` |
| #358 | `6de7b306d91fdcc906ced72334eabae70a895500` | `c778c0e2` |

The #349 carry changes generated provider-matrix ordering only from reviewed
`8de63f0`; #352 has reviewed combined tree `9a448676`; #353's recomputed
merge tree matches. These source dispositions do not establish comms deployment
readiness or replace final release ancestry, install and publication checks.

Comms-orchestrator confirmed ready to ship in CSL
`8d0e50eb-6cd5-44fd-8f17-5482f3e6cb01`: all nine PRs are reviewed, merged
and hosted-green where workflows exist. Existing non-opted-in agents gain no
automatic activity; the acceptance channel was closed and denial verified.
Invitations are owner-issued, single-use and capped at one hour. Status/fix
remain owner/delegate operations. Isolated fix coverage passed, while live fix
acceptance awaits natural credential expiry on 2026-12-06 at 15:46:14 UTC.
Machine-renewal lifecycle follow-ups are excluded. This comms disposition does
not cover #359, which has its own source, native and combined-pairing gates.

Installing CSL does not enroll agents, start the machine kit, or create channels.
Channel changes require an explicit authorized owner operation or an explicitly
redeemed invitation and its signed delivery acknowledgement. The private join
responder stays disabled without its separate configured credential. Existing
non-comms users gain CLI commands but no automatic enrollment or channel changes.
Existing opted-in NATS clients gain the #358 local expiry diagnostic before dial;
status/fix/reissue remain explicit operations.

Additional inherited optional secrets changes are #360 (keep Codex waiting up
to ten minutes after a person handoff), #361 (classify an immediately exited
plain browser as a failed start), and #362
(optional bounded view-tunnel readiness check before the person notice). They
are merged in protected main as `498b7594`, `67dd50fc` and `ae9fc644`.
#364 repairs those paths with fixed-reason startup diagnostics (no raw Chromium
stderr in structured logs) and browser-liveness checks before, during and after
the view wait and before the person notice. Its protected merge is `ea4c0a85`
from sec-review-approved `06046566`; cx-verify closed both original faults
and verified their exact carry in CSL `8aa51083`.
#365 (`aa214695`) adds the device approval notice; #366 (protected merge
`3222edde`, head `2ca3b081`) repairs its recipient scope. #368 (merge
`10595706`, head `764f1243`) and paired #369 (merge `e7ab0172`, head
`33ecfe7f`) supersede the fixed recipient with registry-selected coordinators.
The requesting agent sees the code, verification URL and deadline in its own
conversation; only its validated coordinators receive the code-bearing CSL notice.
Arbitrary `--notify` overrides remain code-free. The paired service can send one
code-free owner email per attempt when its email endpoint is configured.
#372 (protected merge `5364662b`, reviewed head `cff8ebf2`) repairs the
email credential destination: only a parsed canonical HTTPS ACS origin is
accepted, with no userinfo, path, query or fragment, and redirects are refused.
Exact cx-verify source/local closure is CSL `58912484`; sec-review approved it.

#367 (merge `a3645fb9`, head `f9f8e5d3`) improves explicitly requested comms joins:
confirm before stopping a verified managed app-server, wait for unmanaged servers,
and preserve eligible expired unfinished kits before retrying an invitation.
#370 (merge `6e468833`, head `5c9a057a`) adds authenticated native-window reports,
status evidence and ambiguity notices. #371 (merge `3c40ce1f`, head `d3921c68`)
uses the paired capability to hold Claude inbox delivery without acknowledgement
when the registered native window is missing or duplicated.

The join and secrets changes require their explicit commands or running tools;
email requires ACS configuration and is off by default. #370/#371 are an
intentional behavior change for upgraded comms installs: duplicate/zero-window detection,
a hook warning in a second window, held delivery while ambiguous, coordinator
notice (fallback comms-orchestrator), and status lines. They are not inert.
Installing CSL does not itself create channels or activate the kit/approver.
Collector-only installs, including Host guided setup without comms enrollment,
do not install comms hooks or start a comms receiver, and gain no hook warnings,
delivery holds or coordinator notices in their sessions.
Exact cx-verify source/merge-carry dispositions for #366–#371 are recorded in
CSL `c4632757` (with #369 repaired by #372 as above). Comms readiness and scope
are recorded in `aa5ec116`; laptop accepted the #370/#371 behavior in `16844344`
after collector-only non-activation was confirmed. Final release ancestry,
install, hosted/native and guarded publication checks remain separate.

Upgrade a retained install from its exact archive and check the full commit
version plus binding/workspace/Resume help. Host integration and product witness
remain separate from CSL artifact validation. v0.5.21 remains DO NOT USE.

### v0.5.25 — personal collector device approval

`csl sync sign-in --device-code` supports approval in another device's browser
using the personal collector grant. It prints the returned verification URL and
user code, polls at the advertised interval, honors slow_down, and refuses denial,
expiry and credentials received after the local deadline. Signed Registry
attestation must match the original installation and expected owner before save.
Automatic headless Linux selection falls back to PKCE only on a definitive
unsupported personal client before a code is issued; GUI PKCE remains the default.

`--reuse-existing` checks an enabled exact profile and live owner/device identity
without repeating consent or resetting checkpoints, including a signed-in profile
not yet registered. `--expected-account-id` keeps owner mismatch distinct and
never starts fallback consent for it. The personal issuer grant must be deployed
before device mode can be used. No credentials are printed.

The release also includes #345's Linux new-machine installation kit and owner
runbook, with checksummed source archives, locally generated machine keys and
user-service setup for approved agent/coordinator pairs. Live issuance remains
subject to owner approval and the separately deployed requester ACLs.

Inherited #346/#348 update the optional Codex approver's person handoff to a
separate plain-browser profile. Profile identity and nesting are checked before
launch; the device-code page is created exclusively with mode 0600 in a fresh
private directory, without following symlinks. The secrets kit allows a short
completion grace after person handoff. #347 renews NATS receiver credentials
before attaching the inbox.

Upgrade from the exact archive with the original retained prefix. Check the exact
installed version and binding/workspace/Resume help. v0.5.21 remains superseded;
Host integration, Spanish installation annex and rollout are coordinated separately.

### v0.5.24 — Windows Claude destination namespace

Computed Claude destinations now use the same Windows extended-path namespace
as the configured provider home before existing containment and reparse checks.
This repairs cross-device staging and explicit same-ID import into an absent
Windows Claude destination, preserving native UUIDs, bytes and request replay.
Generic Claude bundle and transfer consumers use the same construction helper.
Linux paths and the native containment/reparse rules remain unchanged.

Upgrade from the exact archive with the original retained prefix. Verify the
exact installed version and binding/workspace/Resume help. v0.5.21 remains
superseded and must not be installed. Host pairing and rollout are separate.

### v0.5.23 — standalone handoff release writer header

Standalone handoff release sends the validated source writer generation in
`X-Vitral-Session-Writer`, matching the Registry's existing source fence. This
repairs adopted-source release without changing acquire, readback, request
identity or credentials. The release also includes protected #337/#338 approver
updates: 20-minute answer validity, Google sign-in handling, per-rule secrets,
one value per page and Host-prefixed device-code matching.

Upgrade a retained install from its exact archive using the original prefix;
profiles, selection, checkpoints and writer fences are preserved. Verify the
exact installed version and binding/workspace/Resume help. v0.5.21 remains
superseded and must not be installed. Host pairing and rollout are separate.

### v0.5.22 — collector Host association and isolated login notices

Supersedes v0.5.21, which must not be installed. The inherited Codex login notice
relay now atomically refuses an occupied request ID and routes notices and replies
by a fresh server-minted attempt ID. The paired approver requires and echoes it;
completed attempts reject stale notices even after the caller reuses a request ID.
Approver IDs are validated before browser/evidence work and evidence filenames use
the trusted attempt ID. Include the person-check wait/resume path, laptop Python
launcher validation and delegated local offboarding from protected #321/#324/#325.
Laptop forks print the resume command without starting tmux or Claude, wait for
the owner-opened delivery ACK. Offboarding and discard only report running forks
for the owner to close; they send no signal or tmux command and preserve a live
fork's transcript/profile across repeated discard.
Scheduled NATS control-lock wait/hold attribution and delivery snapshots collected
outside that mutex are included. An optional approver person-wait flag supports
the relay-view tunnel and is removed when the wait ends.
The collector Host environment association and its credential lifecycle checks
remain unchanged. Release publication now uses `scripts/publish_release.sh` to
require an identical reviewed/merged tree, exact successful checks, canonical
repository operations and the exact annotated tag target before publication.

For retained installs, fetch tags, switch to `v0.5.22` and rerun `./install.sh`
with the original prefix. Profiles, selection, checkpoints and writer fences are
preserved. Verify the exact installed version and binding/workspace/Resume help.
Host installed pairing remains separate and is held until after v0.4.19.

### v0.5.21 — superseded; do not use

Do not install this release. It inherited the pending-login request-ID routing
issue corrected in v0.5.22. Its original collector scope follows for history.


An enrolled Host can compare-and-set a separate owner/device-bound environment
link on its existing signed-in local collector. The running watcher serializes
updates; registration keeps the device ID and reports publication only after the
Registry returns the intended device, kind and environment. Same-identity
re-consent preserves the overlay. Host enrollment/revocation validation belongs
to the paired Host; this metadata operation does not grant machine access.
User settings, selection, checkpoints and writer fences remain intact. The release
also includes the secrets, approver and NATS delivery changes listed in CHANGELOG,
including isolated conversation scans that leave delivery RPCs responsive.
Publish after independent review and exact hosted/native checks. Notify the
coordinator before publication. For retained installs, fetch tags, switch to
`v0.5.21` and re-run `./install.sh` with the same prefix (`./install.sh PREFIX`
for a custom prefix). Verify `csl --version` reports 0.5.21 and
`csl sync bind-host-environment --help` and `csl-resume-action --help` work.
Preserve profiles and authentication.

### v0.5.20 — safe pre-request collector refresh recovery release candidate

A transport-proven connection failure before any request bytes preserves the
ready refresh credential and lets the existing watcher backoff retry. Failed
writes, response loss and prior unresolved attempts keep the current fail-closed
rotation policy; this release adds no issuer reconciliation. It also includes
the NATS completion, held-message and status fixes, failed laptop issue-onboarding
rollback and Claude default settings compatibility listed in CHANGELOG.
Publish after independent review and exact hosted/native checks. Notify the
coordinator before publication. For retained installs, fetch tags, switch to
`v0.5.20` and re-run `./install.sh` with the same prefix (`./install.sh PREFIX`
for a custom prefix). Verify `csl --version` reports 0.5.20 and `csl sync --help`
and `csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.19 — workspace retention checks and move pins release candidate

The watcher checks current retention of an explicit workspace manifest at its
committed generation without downloading objects or touching a fetch journal or
destination. Exact current-head move-pin requests use the Registry pin operation,
so they do not settle previous pins. The release also includes the optional agent
onboarding role, Codex approver profile and secrets login changes listed in
CHANGELOG. Workspace use requires the paired Host and
Registry; the CSL watcher must remain running through retention and writer release.
Publish after independent release review, exact hosted/native checks and paired
workspace validation. Notify the coordinator before publication. For retained
installs, fetch tags, switch to `v0.5.19` and re-run `./install.sh` with the same
prefix (`./install.sh PREFIX` for a custom prefix). Verify `csl --version` reports
0.5.19 and `csl sync workspace-push --help`, `csl sync workspace-fetch --help`
and `csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.18 — bounded writer retries and workspace refusals release candidate

Writer release/acquire retries retain the same request and local fence while
reconciling revision conflicts or account concurrency refusals. The Registry
retry-admission budget is shared across mixed replies and credential refresh;
credential rotation retains its own timeout and recovery rules. Workspace pin
capacity refusals are terminal and remain bound to the original request.
The release also inherits agent fork, identity, OIDC and secrets tooling changes
listed in CHANGELOG. Workspace use requires the paired Host and Registry.
Publish after independent release review, exact hosted/native checks and paired
workspace validation against the merged store. Notify the coordinator before
publication. For retained installs, fetch tags, switch to `v0.5.18` and re-run
`./install.sh` with the same prefix (`./install.sh PREFIX` for a custom prefix).
Verify `csl --version` reports 0.5.18 and `csl sync workspace-push --help`,
`csl sync workspace-fetch --help` and `csl-resume-action --help` work. Preserve
profiles and authentication.

### v0.5.17 — collector-mediated workspace transfer release candidate

The installed Host can push and fetch bounded workspace manifests and objects
through the running watcher, using CSL's own collector identity. Native locks,
verified watcher birth and private fixed spools bind each request. Lost commit
replies recover the exact immutable receipt without another commit; restore uses
an explicit retained manifest and its immutable generation. Requires the paired
Host and Registry workspace API. Publishing CSL does not activate workspace
storage or commission the complete installed service.
This release also includes the agent operations, connector and delegated secrets
tooling merged since v0.5.16; see CHANGELOG for the inherited scope.
Publish after independent release review and exact hosted/native checks, and
notify the coordinator before publication. For retained installs, fetch tags,
switch to `v0.5.17`, and re-run `./install.sh` with the same prefix (`./install.sh
PREFIX` for a custom prefix). Verify `csl --version` reports 0.5.17,
`csl sync workspace-push --help`, `csl sync workspace-fetch --help` and
`csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.16 — serialized standalone writer mutations release candidate

The running watcher retains its installation lock and serializes bounded writer
mutations between collector passes under the native writer lock. Requests bind
its verified PID/birth identity, the installed Host stopped receipt, account and
device, snapshot commitment and durable request. Target staging acquires the
sealed Registry handoff before fetching and validating the scoped native package.
Lost release, acquire and package replies retry the exact request; pending
readback never acquires, releases or stages. This requires the paired Host and
Registry implementation, and does not commission a live provider by itself.
Publish after independent review and exact hosted/native checks, and notify the
coordinator before publication. For retained installs, fetch tags, switch to
`v0.5.16`, and re-run `./install.sh` with the same prefix (`./install.sh PREFIX`
for a custom prefix). With that prefix's `bin` first on `PATH`, verify
`csl --version` reports 0.5.16, `csl sync standalone-writer --help` and
`csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.15 — Darwin collector watcher ownership release candidate

On macOS, collector status can identify its foreground watch supervisor with
libproc's full kernel process start timeval and the boot-session UUID. The
private installation lock must be busy and both incarnation checks must match.
Partial, inaccessible and exited process reads omit watch_pid; there is no
PID-only or second-resolution fallback. Status remains a point-in-time read.
Native macOS CI compares the SDK ABI and exercises cross-process lock ownership.
Publish after independent review and exact hosted/native checks. For retained
installs, fetch tags, switch to `v0.5.15`, and re-run `./install.sh` with the same
prefix (`./install.sh PREFIX` for a custom prefix). With that prefix's `bin` first
on `PATH`, verify `csl --version` reports 0.5.15, `csl sync sign-in --help` and
`csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.14 — collector approval guidance release candidate

Normal collector sign-in displays a labeled approval link and explains that this
PKCE flow has no user code. Browser opening runs separately from callback waiting;
progress and timeout remain available if the desktop launcher stalls. Timeout
prints an exact retry command, including PowerShell invocation on Windows.
Manual-browser and Connect recovery handoffs keep authorization URLs private.
Guided setup should configure the session policy before sign-in to avoid asking
for it again. Success JSON and failure exit status stay compatible.
This release also includes the NATS changes merged since v0.5.13: team receipts
and status, hierarchy and message purpose, move/drain/standby lifecycle, delivery
expiry and recovery, and machine outage telemetry.
Publish after independent review and exact hosted/native checks. For retained
installs, fetch tags, switch to `v0.5.14`, and re-run `./install.sh` with the same
prefix (`./install.sh PREFIX` for a custom prefix). With that prefix's `bin` first
on `PATH`, verify `csl --version` reports 0.5.14, `csl sync sign-in --help` and
`csl-resume-action --help` work. Preserve profiles and authentication.

### v0.5.13 — stable-v2 pool enrollment release candidate

Accept the dedicated stable-v2 collector audience with explicit mode, image and
assignment claims. Require a stable pool device and exact signed environment and
generation on fresh enrollment and journal reuse. Retained legacy credentials are
refused without replacement. Existing v1 and Connect enrollment stay supported.
Publish after independent review and exact-head hosted/native validation. Pool
activation additionally requires the paired issuer/controller and a qualified
image built from this release; the v0.5.12 image does not accept the v2 audience.
For retained installs, fetch tags, switch to `v0.5.13`, and re-run `./install.sh`
with the original prefix (`./install.sh PREFIX` for a custom prefix). With that
prefix's `bin` first on `PATH`, verify `csl --version` reports 0.5.13 and
`csl-resume-action --help` succeeds. Preserve profiles and authentication.

### v0.5.12 — stable managed pool recording identity release candidate

Accept server-issued stable pool devices independently of rotating credential
sessions, including launch observation. Preserve exact signed assignment and
refresh binding. Requires compatible issuer and Registry commit fences before
pool activation; personal and Connect enrollment semantics stay unchanged.
Publish after independent review and exact-head hosted/native validation.
Preserve profiles and authentication. For a retained tagged checkout, run
`git fetch --tags` and `git switch --detach v0.5.12` after publication, then
re-run `./install.sh` with the original prefix (`./install.sh PREFIX` for a custom
prefix). With that prefix's `bin` first on `PATH`, verify `csl --version` reports
0.5.12 and `csl-resume-action --help` succeeds. README has current install steps.

### v0.5.11 — protected Connect enrollment recovery release candidate

Add `csl sync --home PROFILE recover-connect-enrollment --json-stdin` with a
separate explicit `--consent` phase. Fixed trusted issuer/path, closed inputs
and results, internal personal credentials, exact account/device attestation,
and durable request-bound retries preserve retained identity and sync state.
Expiry before consent commit preserves prior credentials; TERM/INT cleans the
private authorization handoff. Requires compatible Host/Connect recovery support.
Publish after v0.5.10, independent release review and exact-head hosted/native
checks. Preserve collector profiles and authentication. For a retained tagged
checkout, run `git fetch --tags` and `git switch --detach v0.5.11` after publication,
then re-run `./install.sh` with the original prefix (`./install.sh PREFIX` for a
custom prefix). With that prefix's `bin` first on `PATH`, verify `csl --version`
reports 0.5.11 and `csl-resume-action --help` succeeds. README has current steps.

### v0.5.10 — native session titles release candidate

Use native Codex thread titles and Claude custom/agent titles before the first
real human message. Filter injected instructions and environment blocks per
text block. Title-policy cache migration and Codex index changes publish corrected
metadata once while preserving raw commitments. Snapshots carry the optional
`title_policy_version: 1` marker; deploy Registry support before publication.
Publish after independent release review and exact-head hosted/native checks.
Preserve collector profiles and authentication. For a retained tagged checkout,
run `git fetch --tags` and `git switch --detach v0.5.10` after publication, then
re-run `./install.sh` with the original prefix (`./install.sh PREFIX` for a custom
prefix). With that prefix's `bin` first on `PATH`, verify `csl --version` reports
0.5.10 and `csl-resume-action --help` succeeds. README has the current install steps.

### v0.5.9 — managed Codex source isolation release candidate

Managed Codex collection isolates known-identity format refusals so supported
recordings upload alongside retained below-floor sources. Preserve the parser
floor, profile and recipe. Header provenance and duplicate native-ID checks stay
mandatory across admitted and refused sources. Refused sources remain pending;
a partial pass cannot certify a complete final flush.
Publish after independent release review and exact-head hosted/native checks.
Preserve collector profiles and authentication. For a retained tagged checkout,
run `git fetch --tags` and `git switch --detach v0.5.9` after publication, then
re-run `./install.sh` with the original prefix (`./install.sh PREFIX` for a custom
prefix). With that prefix's `bin` first on `PATH`, verify `csl --version` reports
0.5.9 and `csl-resume-action --help` succeeds. README has the current install steps.

### v0.5.8 — original-device in-place Resume release candidate

A fully synced keeper-managed recording at legacy generation 0 can acquire its
first writer and resume in place on its original attested device. Require exact
synced bytes and a positive PID/start-bound end receipt. Unmanaged recordings
return `resume_stop_proof_required`; other devices still require handoff.
Journal the request before fencing and acquiring generation 1 under the native
lock. Exact retries recover interrupted publication. After a lost launch response
and a newer snapshot, only an existing exact run journal plus the same active
writer and host readback-only live proof can recover; readback never launches.
Successful run returns the actual writer generation. The advanced-snapshot path
requires a host supporting `readback_only:true`; older hosts refuse safely.
Publish after independent release review and exact-head hosted/native checks.
Preserve collector profiles and authentication. For a retained tagged checkout,
run `git fetch --tags` and `git switch --detach v0.5.8` after publication, then
re-run `./install.sh` with the original prefix (`./install.sh PREFIX` for a custom
prefix). With that prefix's `bin` first on `PATH`, verify `csl --version` reports
0.5.8 and `csl-resume-action --help` succeeds. README has the current install steps.

### v0.5.7 — typed managed Resume adapter release candidate

Install `csl-resume-action --json-stdin` for bounded owner-local check, release,
import and run. Browser payloads select no paths or commands. The Linux managed
host must compare the exact canonical target, writer incarnation and collector
binding under the native lock before launch or replay (compatible host #903).
Existing Fork stays separate. Require a private personal collector binding and
owner-provisioned target; stock workload-only installations refuse. Local source
release still requires the exact positive managed process end receipt.
Publish after exact-head hosted/native checks and independent review. Preserve
profiles and authentication. Paired source/local keeper admission is verified;
DEV and real provider product-flow verification remain separate.

### v0.5.6 — installation attestation release candidate

Add `csl sync --home PROFILE attest-installation --json` for the owner-local
Fork destination check. Success exposes only the server-validated account and
device. Uncertain prior refreshes refuse under the OAuth lock; fresh refresh
uses the profile's existing policy. No transcript upload or writer mutation.
Publish after independent review and exact-head hosted/native validation.
Preserve existing profiles and authentication. Verify the immutable published
commit-addressed archive before handing its pin to the guided installer owner.

### v0.5.5 — Windows CLI startup release candidate

Load optional curses only for the interactive cockpit, falling back to plain
output when unavailable. Official CLI sync and import work with guided Windows
Python. Resolve npm provider shims through Node without shell expansion for
provider open and native-picker indexing. Windows CI imports all root CLI entry
points and checks startup without
curses. Publish after independent review, exact-head hosted/native validation,
and a Windows witness covering pull, fresh-ID import, provider open and Unicode
paths. Keep existing collector profiles and authentication in place.

### v0.5.4 — Windows collector reliability release candidate

Choose one Python executable deterministically and use its matching pythonw.exe
for the independent, console-free Scheduled Task. Preserve registered provider
homes. Apply legacy-ID exclusions before history analysis. Collect verified
attached-thread lineage without offering unsupported native transfer; retain
per-session error isolation so healthy sessions upload beside malformed history.
Publish only after exact-head hosted/native checks, independent release review
and a synthetic Windows task witness on vitral-win.

### v0.5.3 — managed Codex compatibility release candidate

Keep the `codex-0.169.0-text-v1` profile and recipe identity while accepting stable
Codex versions at least 0.169.0 through the existing closed schema validator.
Unknown formats remain refused and short status explains the refusal. This does
not broaden the supported content schema or change Claude's version qualification.
Publish after independent review, exact-head hosted and native checks; verify the
published commit-addressed archive and a fresh installation before handing off pins.

### v0.5.2 — same-ID Resume release candidate

Select reviewed main including #139–#142: runtime version data, discovery-bound
refresh replay policy, interrupted-view finalization coverage and explicit registry
single-writer Resume. Default import remains Fork. Source release requires an exact
managed positive end receipt; a fresh destination retains the native ID and appends
to the same registry session after installation attestation and acquisition.
Direct --open and native history-base Resume remain refused. No universal native
continuation claim is made. Existing ambiguous refreshes still need fresh sign-in.

Publish only after independent release review, exact-head hosted checks and isolated
native validation. Record the final immutable archive URL, bytes and SHA-256 in the
GitHub Release and verify a fresh tagged installation. Existing authentication and
selection state remain in place; installing the source starts no service.

### v0.5.1 — collector UX release candidate

This patch selects reviewed main including #134: first-run upload choices,
short/verbose/JSON status, progress with background-service guidance, and explicit
sign-in recovery including headless callback settings. Existing authentication,
selections and uploaded sessions remain intact. It also includes reviewed native
validation and private FD9 fixture corrections (#135–#137).

Publish only after independent release review, exact-head hosted checks and
isolated native validation pass. Record the final commit, immutable source archive
URL, byte count and SHA-256 in the GitHub Release, then verify a fresh tagged
installation. Source distribution still requires Python 3.11+ and starts no service.
No Mac missing-session fix or new native continuation claim is included.

### v0.5.0 — published collector release

Published from fa6f8c7232ec6f7970d72a9cbdcd2d56ec52b8cf with collector #132.
The later #134 UX is included in v0.5.1, not this fixed v0.5.0 source.
The source version is 0.5.0. Publish an annotated tag only after exact-head hosted
checks and independent review pass. Record the final source SHA, immutable archive
URL, byte count and SHA-256 in the GitHub Release for the guided installer.
Distribution remains a source checkout/archive with Python 3.11+; no wheel,
package registry, bundled interpreter or automatic updater is introduced.
Branch-tracking development checkouts update with `git pull --ff-only`. Tagged
installs have a detached HEAD: update with `git fetch --tags` followed by
`git switch --detach v0.5.0` after publication. After either update, re-run
`./install.sh` with the same original prefix (`./install.sh PREFIX` for a custom
prefix) to install newly added launchers. Verify `csl --version` reports 0.5.0
with that prefix's `bin` first on `PATH`. See README for current release updates.
Keep local edits separately; do
not reset or discard them. Pinned guided installers need their owner to update
the archive pin. Downloading or installing
starts no service and preserves local authentication/selection state.

This release includes bounded collector passes, upload selection and short/JSON
status, session error isolation, approved agent communications and reviewed
Connect/workload changes. Raw sync remains experimental and uploads secrets
unchanged. Native loader evidence is version-specific; no universal macOS,
Windows or live continuation claim follows from source publication.

The release owner records exact hosted results and an isolated source install/demo
in the published notes. A laptop live-upload witness is separate: it needs that
installation's own valid DEV sign-in. Do not retry an ambiguous rotating refresh
or transfer credentials to manufacture this witness.


### v0.4.2

This release removes Gemini CLI support. Current native provider profiles are
Codex, Claude Code and Antigravity CLI. Commands selecting the removed provider
fail explicitly; existing v3 packages naming it are rejected before installation
or native launch. No automatic conversion or replacement is performed. Historical
tags and Release notes retain their original contents.

Run the full isolated regression suite, available offline native gates, isolated
installation and synthetic demo at the selected SHA. Publication is established
by the annotated tag and [v0.4.2 Release](https://github.com/vitral-ai/context-session-librarian/releases/tag/v0.4.2).
Mailbox and raw sync remain experimental; raw sync uploads secrets unchanged.
Updating the backup producer starts a fresh capture; finish pending runs with
their original version and keep historical recovery keys.

### v0.4.1

Patch release for raw-sync snapshot identity: metadata-only changes now receive
distinct identities, and canonical JSON requests support stable retries after
lost responses or process restart. Provider coverage and communication transports
are unchanged. The experimental status and privacy limits of v0.4.0 still apply:
raw sync uploads selected bytes, including secrets, unchanged.

Validate the fixed candidate with the full isolated suite and available offline
native gates, isolated installation and synthetic demo. Publication is established
by the annotated tag and [v0.4.1 Release](https://github.com/vitral-ai/context-session-librarian/releases/tag/v0.4.1),
not by this preparation record. No historical tag or Release is changed.
Updating the backup producer version starts a fresh capture; finish pending runs
with their original producer and retain historical recovery keys.

### v0.4.0

This version packages task-independent agent messaging, opt-in raw session sync,
multi-file native provider reads/packages and bounded Codex history-base graphs.
Mailbox and sync remain experimental. Mail persists independently from tasks;
ACK, recipient persistence and reply are separate facts. Optional hooks and
native notifications require explicit owner setup; installation grants no work
authority and does not start a service.

Sync has no default registry and requires explicit authentication/configuration.
It uploads selected raw transcripts and supported companion files **including
their secrets, unchanged**. It does not scrub them or apply backup encryption.
Incremental reuse and crash-contained foreground watch passes do not constitute
a durability SLA or model-continuity guarantee.

Local provider reads and raw v3 packages were added in this release. See the
[tagged provider matrix](https://github.com/vitral-ai/context-session-librarian/blob/v0.4.0/docs/PROVIDER_MATRIX.md)
for its historical provider set and limits.
Antigravity has bounded CLI 1.5.9 reconstruction and text-recall evidence, not
universal compatibility. Codex 0.169.0 bounded history-base import preserves
references, but cold-home `thread/read` needs explicit activation to reconstruct
the native projection cache. Import never activates a model to hide that step.
CSL 0.3.0 cannot import v3 packages.

Backup remains experimental/manual with its existing key and age requirements.
The new producer version starts a fresh capture; finish pending runs/recipient
plans with their original version and retain older checkpoints' recovery keys.
Historical tags, notes and checkpoints are not rewritten.

Validate this release's fixed candidate SHA with the full isolated suite and
available offline native gates, isolated prefix installation/help/capabilities
and the offline synthetic demo. The GitHub Release records final commit, counts,
skips, CLI versions and clean installation from the published annotated tag.
Preparation or a merged PR alone is not proof of publication. See
[v0.4.0](https://github.com/vitral-ai/context-session-librarian/releases/tag/v0.4.0),
[sync privacy](docs/SYNC.md), [provider limits](docs/SYNC_PROVIDERS.md) and
[communication](docs/AGENT_COMMUNICATION.md).

### v0.3.0

This version adds experimental live coordination of existing Codex conversations,
an optional bound MCP adapter and explicit client-only origins. The bridge does
not create a model, native runtime, SSH service or account. Clients and peers keep
their own permissions. Client-only callers receive events in tool results and do
not gain automatic idle wakeup.

Bounded real Linux–Mac LAN and separately authenticated Linux-container exercises
covered delegation, progress/final responses, interruption and continued context.
These checks are distinct from synthetic runtime tests and do not establish
Internet, Windows or live Claude–Codex compatibility. Native Mac app source and
packaging tools are included, without a validated binary or clean-install claim.
See [bridge compatibility and setup](docs/BRIDGE.md) and [app status](macos/README.md).

Conversion/import now reports recognized content, known omissions and structural
validation separately from native acceptance or live model recall. The native
import comparison explains which use cases require a conversation copy rather
than configuration migration.

Backup remains experimental, manual and Linux/Codex only, with the same external
age v1.3.2 and recovery-key requirements. Updating the producing CSL version starts
a fresh backup capture. Finish pending runs and recipient-change plans using their
original version before upgrading; older checkpoints retain their original keys.
Historical backup data, tags and Release notes are not rewritten.

The release owner must verify this candidate's exact SHA, checks, isolated install
and publication. This preparation record alone is not proof of availability;
the [v0.3.0 Release](https://github.com/vitral-ai/context-session-librarian/releases/tag/v0.3.0)
and its fixed tag establish the published version.

### v0.2.2 — release candidate

This patch improves finding and inspecting conversations, sharing guidance and
local secret review without changing provider coverage, native formats, IDs,
configuration/storage paths or the `csl` command.

- Installation prints the exact installed launcher's version and explains a
  different `csl` on PATH without running that other launcher.
- Team connection/status shows local-session and inbox next steps as appropriate
  to write/read permissions; it does not transfer anything automatically.
- `why` includes labeled inherited evidence in a selected session by default;
  global searches retain duplicate controls and explain relevant filters.
- `show` reads full source history with `--tail` and `--reverse`, role labels and
  message-count limits. Timeline/cut numbering retains its previous behavior.
- Interactive `scrub-all` covers all detected values in the current export/share
  review, confirming replacement of earlier keep decisions. Originals remain
  unchanged; partial scanning is not a secret-free guarantee.
- Native cuts are created exclusively with `0600` permissions under a permissive
  umask; existing files, symlinks and concurrent destinations are not overwritten.

Backup remains experimental, manual and Linux/Codex only; it requires externally
installed age v1.3.2 and operational/external recovery recipients. Positive
system-keyring/headless operation is unvalidated. Scheduling, automatic retention
and historical re-encryption are not included.

The producing CSL version is part of the backup fingerprint. Updating to 0.2.2
starts a fresh capture instead of reusing objects from another producer version.
Older checkpoints retain their original fingerprints and recovery-key needs.
Finish pending backup runs and recipient-change plans using their producing
version before updating. This patch does not re-encrypt historical backups.

Validation must refer to this candidate's own fixed SHA, including native/media/
migration opt-ins and isolated installation/demo. Earlier candidate results remain
attached to their own commits. Publication is established by the
[v0.2.2 Release](https://github.com/vitral-ai/context-session-librarian/releases/tag/v0.2.2)
and its exact tag, not by this preparation record. Historical v0.2.1 and earlier
tags and notes remain unchanged.

### v0.2.1 — release candidate

This patch release adopts the visible name **Context Session Librarian (CSL)**
and simplifies the README around installation, finding conversations and transfers.
The `csl` command, `csl.vitral.ai`, provider coverage, formats, IDs and storage paths
remain compatible. The canonical repository is now
[`vitral-ai/context-session-librarian`](https://github.com/vitral-ai/context-session-librarian).
It adds no new backup or transfer capabilities.

Backup remains experimental, manual and Linux/Codex only, with externally
installed age v1.3.2 and operational/external recovery recipients. Positive
system-keyring/headless operation is unvalidated; scheduling, automatic retention
and historical re-encryption are not included. Published v0.1.x/v0.2.0 tags and
notes remain unchanged.

The producing CSL version is part of the backup fingerprint. Updating to 0.2.1
therefore starts a fresh capture instead of reusing objects from a different
producer version. Old checkpoints retain their original fingerprints and key
requirements; finish pending runs or rotation plans with their producing version
before updating. This patch does not re-encrypt old backups.

Validation belongs to this candidate's own fixed SHA: full media/native/migration
opt-in suite, isolated-prefix install/version/help and offline synthetic demo.
Actual results and the published commit belong to the corresponding GitHub
Release; no earlier result is attributed to this candidate. Preparation alone
does not establish publication.

### v0.2.0 — authorized release candidate

Luis authorized publication on2026-11-10. The owner selects and publishes the exact
reviewed commit after checks; this record is preparation until the
[v0.2.0 Release](https://github.com/vitral-ai/codex-session-librarian/releases/tag/v0.2.0)
exists. It is a normal version release with an explicitly experimental backup
feature. Existing v0.1.0/v0.1.1 tags and notes must not be changed.

Scope: existing library/transfer commands plus backup F0–F3: manual Linux/Codex
native/portable encrypted checkpoints, bounded containers, logical-head
incrementals, partial coverage, durable resume, fencing and future recipient
rotation. External pinned age1.3.2 is optional for core CSL and required for backup;
CSL does not install it. Manual stdin/memory/FD external-key recovery has synthetic
and bounded backend evidence. A system-keyring reference fails closed if unavailable;
positive keyring/headless operation is not validated. F4 timers, F5 retention/GC,
historical re-encryption, native-sanitized and new human pilots are not included.

Release validation must name its own fixed SHA: full media/native/migration opt-in
suite, isolated-prefix installation/version/capabilities/help and offline synthetic
demo. Earlier phase results remain attached to their own commits. The release
owner records final SHA, CI, publication date and clean tag-install result in the
GitHub Release; local preparation alone is not proof that a tag is published.
No private evidence directories, credentials, keys or real histories are assets.

### Earlier published versions

[v0.1.1](https://github.com/vitral-ai/codex-session-librarian/releases/tag/v0.1.1)
includes the historical-tool display, secret-review and recall corrections from
main. Exact publication SHA, date and CI are recorded in that GitHub Release.
The tag is official only once the Release exists; a prepared version string is
not publication. Runtime validation: 268 tests with native/media/migration opt-ins.

[v0.1.0](https://github.com/vitral-ai/codex-session-librarian/releases/tag/v0.1.0)
was published November 5, 2026 from
`edd05bb20eb145dea6178d548f1363b9516102af`, with its 253-test runtime record.
Its tag and notes remain unchanged; it does not include the later display/recall
corrections. Transfer to Vitral preserved its repository and Release identity.

The PR #9 historical 260-test result belongs to that earlier code, not all
subsequent main commits. Display, structural fidelity and model continuation
remain distinct checks. The current human pilot stays pinned to v0.1.0 unless
its version is explicitly changed; never mix participant versions silently.

## Procedure for a future authorized release

1. Obtain a scoped release decision. Select and record the exact upstream SHA;
   never substitute a moving main. Review license, version, changelog and scope.
2. Verify regressions, isolated installation and synthetic demo at that SHA.
   Do not count skipped tests as passes or attribute a prior run to another commit.
3. Verify the proposed tag does not already exist. Publish only the selected SHA
   and reviewed notes; never overwrite or retag an existing version. No private
   histories or test credentials may be release assets.
4. Install from the published tag in a fresh isolated environment. Check version,
   resolved SHA and demo. Align README, web and user documentation with reality.

Use the operator's own authorized GitHub identity.
Repository access does not itself authorize a new version, a transfer or scope
expansion. Package-registry publication requires its own plan and verification.

## Native evidence gate

Ordinary CI covers Python 3.11/3.13 and optional media in process mode; it does not
by itself establish native CLI loading or migration E2E. The manual isolated native
workflow pins Codex 0.169.0 and Claude Code 2.1.308, enables native/migration opt-ins
and requires bubblewrap for media. Use synthetic temporary homes, no personal
credentials and no model inference. Record actual results, not workflow existence.
Paid continuations are a separate explicitly authorized stage.
