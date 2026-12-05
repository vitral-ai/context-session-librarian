# CSL communications

The owner runs these commands from the machine that holds the local owner credential.
Use the NATS adapter configuration for the intended hub.

```bash
csl comms channel A B --nats-config "$adapter" --owner-creds "$owner_creds"
csl comms channel A B --remove --nats-config "$adapter" --owner-creds "$owner_creds"
```

Control confirms the channel decision in both directions, then the CLI runs a
native delivery check for each endpoint. If a delivery check fails, the command
shows which endpoint failed and exits with status 3. The confirmed channel decision
still applies.
