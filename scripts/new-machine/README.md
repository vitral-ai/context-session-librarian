# Set up CSL on a new Linux machine

The kit contains a pinned CSL release and a plan for one machine, one initial
agent and its approved peers. The CSL machine label is independent of the OS
hostname. Keep the whole kit together. Use this only on an account and machine
whose owner has approved full-access Codex operation.

## Build a kit

From a reviewed repository checkout, run the builder against an approved full
release commit. This example describes the first machine. Its live owner
gate is listed in [OWNER.md](OWNER.md).

```bash
python3 scripts/new-machine/build.py --revision "$RELEASE_COMMIT" \
  --machine seb-fedora --client codex --agent seb-secrets \
  --coordinator secrets-fork --pair secrets-fork --out ./seb-fedora-kit
```

Select `codex` or `claude` and repeat `--pair` for additional approved peers.
The resulting private directory has its own instructions, scripts, plan,
archive and checksum manifest. Send the kit and the SHA-256 of `SHA256SUMS`
through the approved handoff. The default brokers are DEV East and North.
The default CA is the installed public system bundle at
`/etc/pki/tls/certs/ca-bundle.crt` or `/etc/ssl/certs/ca-certificates.crt`. For another trust setup,
pass `--east`, `--north`, and if needed `--ca` with an approved public PEM
bundle. Include only certificates in that file.

## 1. Prepare locally and send the public key

Use Fedora 44 x86_64 with a working user systemd session, Python 3.12 or newer
with venv and pip, and Codex CLI on PATH. The first machine uses Codex 0.174.0.
For a Claude agent, also install Claude Code. The current CSL connector uses
a Codex app-server even when its enrolled agent is Claude. Sign in to the
provider locally. The kit uses your existing native profile and history.

Open a terminal in the kit directory. Compare the manifest hash with the
trusted value you received before running the scripts.

```bash
sha256sum SHA256SUMS
sha256sum --strict -c SHA256SUMS
./install.sh prepare
```

The final stdout line is the **public user NKey**, beginning with `U`.
Send only that public key to the owner, then stop and wait. The release,
Python venv and pending key are local under `~/.config/csl/machine-kit`.
A repeated prepare returns the same public key. Your old CSL copy and
shell startup files are untouched.

## 2. Activate with the owner-issued JWT

Wait for the owner to verify the requester ACL and approved pair policy in
the owner runbook. Obtain the signed JWT file and its digest through the approved
private file handoff. Keep the pending seed, JWT and assembled credentials
out of chat and CSL messages. Put the JWT in a private file you own and make
it mode 0600. Close any existing Codex app-server using its normal owner
controls before the first activation. Save your work first.

```bash
chmod 600 /private/path/to/machine.jwt
./install.sh finish --jwt /private/path/to/machine.jwt --sha256 "$JWT_SHA256"
./install.sh check
export PATH="$HOME/.config/csl/machine-kit/bin:$PATH"
csl --version
```

The connector checks TLS against East and North and uses the shared Unix
socket in the local Codex home. The machine credential is used for its exact
provisioning subject and one reply per request. Agent credentials come
through owner onboarding. Local files do not grant any CSL pair.

For Codex, open the existing session on the shared app-server with the
owner-approved flags. If you use a custom `CODEX_HOME`, use the same value
you used for prepare.

```bash
codex resume --remote "unix://${CODEX_HOME:-$HOME/.codex}/app-server-control/app-server-control.sock" \
  --dangerously-bypass-approvals-and-sandbox -c approval_policy=never \
  -c sandbox_mode=danger-full-access "$SESSION_UUID"
```

For Claude, open the selected existing session in the same Claude profile
used for prepare. Leave the conversation open while the owner enrolls it.
Installed hooks call the kit’s Python launcher, which binds the kit adapter
and its private sender routes even when the connector is down. The kit does
not write the shared CSL sender routes file or change unrelated profiles.
Give the owner the session UUID through the approved onboarding handoff.
The live enrollment is complete after the exact delivery test ACK and
the owner's pair readback pass.

## Stop or remove the local kit

The kit creates exactly these user units.

| Unit | Purpose |
| --- | --- |
| `csl-kit-app-server.service` | Shared local Codex app-server |
| `csl-kit-connector.service` | CSL connector |
| `csl-kit-connector-standby.service` | Standby that waits for the same connector lock |

The kit creates no tmux session or timer. Both connector units can show
active while one waits for the lock. To pause reception, stop both
connectors. Stop the app-server separately when you are finished with the
native conversation.

```bash
systemctl --user stop csl-kit-connector.service csl-kit-connector-standby.service
systemctl --user stop csl-kit-app-server.service
```

For permanent removal, ask the owner to offboard the agent while the
connector is available, then revoke the machine identity. Run from the
original kit directory.

```bash
./uninstall.sh
```

This disables and removes the three kit units and removes the kit's release,
venv, local identities, mailboxes, routes and installed Claude hooks. It
preserves your native provider history, login, unrelated services and any
other CSL configuration. Remove the kit directory and handed-off JWT file
when finished, and drop the temporary PATH entry or close that shell.
