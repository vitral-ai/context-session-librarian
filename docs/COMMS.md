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
