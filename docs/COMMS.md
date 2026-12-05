# CSL communications

The owner runs these commands from the machine that holds the local owner credential.
Use the NATS adapter configuration for the intended hub.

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
