# CSL communications

The owner runs these commands from the machine that holds the local owner credential.
Use the NATS adapter configuration for the intended hub.

## Invite a machine

Run on the owner credential host. The private mode-0600 release config is
`~/.config/csl/comms-release.json` and pins the approved HTTPS relay, bootstrap
SHA-256 and release SHA-256 (`relay`, `bootstrap_sha256`, `release_sha256`).

```bash
csl comms invite MACHINE --agent NAME --cli codex --channel A,B \
  --coordinator A --ttl 30m --nats-config "$adapter" --owner-creds "$owner_creds"
```

Give the printed line privately to the intended joiner. It contains the
single-use code. The joiner runs it on an approved Linux user account with
Python 3.12+, user systemd, Codex and its own native provider sign-in. Claude
join also requires Claude Code. The bootstrap verifies the exact archive.
Keys and hook/adapter configuration stay local. Re-run the same command on
the same machine to resume. The installer prints `connected: NAME <-> A`
after the delivery test. Never paste credentials, the invite, or private
download links into shared logs.

If a Codex daemon already owns the target socket, join shows the command to
stop it from another terminal. Close an unmanaged server from its original
terminal. Confirm after the socket is released to continue the same join.
Join preserves an expired kit that has never attempted a claim for the same machine and agent under
`~/.config/csl/machine-kit-INVITE_ID`. Earlier kits without a saved expiry
need confirmation before they are set aside. A kit with a possible claim keeps
its original keys. Retry the same invite, or ask the owner to recover the
registration after expiry.

To adopt an existing session with an installed launcher, send the code on
stdin to `csl comms join --relay RELAY --release-sha256 SHA --session UUID`. Remove the local kit
with `~/.config/csl/machine-kit/bin/csl comms uninstall`. Its only services
are `csl-kit-app-server.service`, `csl-kit-connector.service` and
`csl-kit-connector-standby.service`. The owner revokes broker identities separately.

## Channel

```bash
csl comms channel A B --nats-config "$adapter" --owner-creds "$owner_creds"
csl comms channel A B --remove --nats-config "$adapter" --owner-creds "$owner_creds"
```

Control confirms the channel decision in both directions. Opening runs a native
delivery check under each direction's pair authorization. Closing confirms
both directions deny new sends. If either direction is unconfirmed, the
command exits with status 3 and shows which direction needs checking.

## Status and recovery

```bash
csl comms status --machine MACHINE --nats-config "$adapter" --owner-creds "$owner_creds"
csl comms fix NAME --nats-config "$adapter" --owner-creds "$owner_creds"
csl comms fix --all --nats-config "$adapter" --owner-creds "$owner_creds"
```

Omit `--machine` to see the whole registry. Status uses live delivery checks
and reports revoked credentials separately from agents whose current
credential or window cannot be verified. Fix recovers expired credential files
that are local to its adapter configuration, asks the enrolled machine's
supervisor to repair a receiver where available, and checks delivery again.
Run credential recovery on the target host with its private adapter file and an
authorized owner connection. On an unreachable host, use the approved local
operator path. A closed native window needs the printed provider resume command.

If a Claude session is open twice, its hooks show the other live window and
hold messages in the inbox. Keep one window open and close the duplicate.
Status shows duplicate or missing windows from the current delivery check
and includes a verified locator when available. The connector reports blocked
wakes to control for the agent's coordinator.
