# Owner runbook for a new CSL machine

Use this runbook on the trusted DEV owner workstation. The kit recipient generates the machine user NKey locally and returns only its public key. Ask for the machine label, agent name, client (`codex` or `claude`), existing session UUID, coordinator, and exact approved agent peers. Confirm the label is unique and matches the kit. The broker address and OS hostname do not determine the CSL machine label.

## Before issuing

- Verify public TLS against the host system trust store. DEV native NATS uses `tls://csl-nats-dev-primary.eastus2.cloudapp.azure.com:4222` first and `tls://csl-nats-dev-secondary.northeurope.cloudapp.azure.com:4222` as fallback. TLS on port 443 is independently available. Fedora uses its system CA bundle at `/etc/pki/tls/certs/ca-bundle.crt`. System trust updates can change the file digest.
- Check the active and standby control provisioning requesters for an exact publish grant on `csl.vi.adapter.<machine>.provision` and the reserved reply subscription `_INBOX.csl.vi.csl-control.provision.>`. Preserve existing machine grants explicitly. A new label that passes server syntax validation still requires requester authorization for that label. Use the separately reviewed requester rollout if the exact grant is missing.
- Check the final pair policy against the reviewed controller. Current owner enrollment automatically grants a bidirectional coordinator pair as well as the requested pairs. Current coordinator updates can also create that pair. A coordinator who is outside the approved peer list blocks use of this enrollment path. For `seb-fedora`, the coordinator and sole approved peer are both `secrets-fork`. Do not add a pair for `comms-orchestrator`.

## Issue the machine JWT

On the approved NSC signing host, set `NSC_STORE` to the existing owner-managed DEV store, `ACCOUNT_SIGNER_PUBLIC_KEY` to the approved account signer public key, `MACHINE` to the approved label and `MACHINE_PUBLIC_NKEY` to the user's supplied public user NKey. Use an owner-private directory for the public JWT output. The approved signer's private key stays in its keystore.

```bash
umask 077
[[ "$MACHINE" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$ ]] || exit 2
[[ "$MACHINE_PUBLIC_NKEY" =~ ^U[A-Z2-7]{55}$ ]] || exit 2
user="csl-adapter-${MACHINE}-provision"
subject="csl.vi.adapter.${MACHINE}.provision"

nsc -H "$NSC_STORE" add user --account vitral-internal --name "$user" \
  -K "$ACCOUNT_SIGNER_PUBLIC_KEY" --public-key "$MACHINE_PUBLIC_NKEY" \
  --allow-sub "$subject" --allow-pub-response=1 --response-ttl 15s

nsc -H "$NSC_STORE" describe user --account vitral-internal --name "$user" --raw \
  > "$user.jwt"
sha256sum "$user.jwt"
```

Verify the JWT locally against the approved account and signer before handoff. Require the exact supplied subject public key, the exact one-element subscription allowlist, no ordinary publish grant, no wildcard subscription, and `resp.max=1` with `resp.ttl=15000000000` nanoseconds. The broker grants publish permission only for one reply to a received request within 15 seconds. The JWT must require proof of possession, with bearer-token mode disabled. If the name or public key already exists, inspect the existing claim and stop on any mismatch.

Return the signed public JWT file and its SHA-256 to the recipient. The recipient checks the subject against the local public key, checks the digest, and assembles the private machine credential locally. Machine and agent seeds and assembled credentials stay on their respective hosts. The machine credential is dedicated to the provisioning listener. The normal owner onboarding issues a separate agent credential through that private RPC. There is no account claim change when issuing under an existing trusted signer.

## Enroll and verify after the gates pass

Verify one active machine handler on the exact provisioning subject and a standby that will take over through the kit's existing singleton mechanism. Run with the approved owner credential in place. Set `PAIRS` to the comma-separated approved peers. For the first installation set `MACHINE=seb-fedora`, `AGENT=seb-secrets`, `CLIENT=codex`, `COORDINATOR=secrets-fork`, and `PAIRS=secrets-fork`.

```bash
csl agents onboard "$AGENT" --machine "$MACHINE" --cli "$CLIENT" \
  --thread "$SESSION_UUID" --coordinator "$COORDINATOR" --role worker \
  --pairs "$PAIRS" --nats-config "$OWNER_NATS_CONFIG" --owner-creds "$OWNER_CREDS"
```

Require completed enrollment, a signed delivery ACK on the exact session, and readback of the exact registered identifier, coordinator and allowlisted pair directions on East and North. For the first kit, verify that both directions with `secrets-fork` are allowed and that no other pair direction is approved. Use established read-only broker evidence for the mirror. Treat a mismatch or unexpected approval as a failed acceptance and stop the rollout.
