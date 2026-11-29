# CSL connector standby

Place the standby unit in the user unit directory under the name for the host.

| Machine | Primary unit | Standby unit |
| --- | --- | --- |
| Laptop | `csl-codex-connector.service` | `csl-codex-connector-standby.service` |
| Threadripper | `csl-threadripper-connector.service` | `csl-threadripper-connector-standby.service` |

Create a private `~/.config/csl/standby.env` with the same connector home and
NATS settings as the primary. Use absolute paths for the Python interpreter and
the chosen CSL release entry point. A standby can use a separately staged
release during an upgrade.

```ini
CSL_CONNECTOR_PYTHON=/absolute/path/to/venv/bin/python
CSL_CONNECTOR_LAUNCHER=/absolute/path/to/release/csl
CSL_CONNECTOR_HOME=/absolute/path/to/bridge-home
CSL_NATS_CONFIG=/absolute/path/to/adapter.json
```

Where machine provisioning is active, set `CSL_NATS_MACHINE_CONFIG` to the same
local file as the primary. The environment file holds paths. Keep the existing
credentials in their local files.

Use `bridge --home … run --wait-for-owner` for the primary as well. The waiting
service is active in systemd. Treat the process that holds `connector.lock` and
answers on `connector.sock` as the receiver. Start the standby and confirm it is
waiting before stopping the primary. The standby takes the same lock, opens the
same SQLite store, and binds the existing broker durables. Verify a native
delivery and its ACK before restarting the former primary.

For a rolling update, update the waiting service first. Stop the current lock
owner after the updated waiter is in place. After the updated service proves
delivery, update and start the previous owner as the new waiter. Avoid adding
systemd dependencies that tie the lifetime of the two services together.

Use `csl admin drain` for an intentional machine-wide pause. It discovers the
primary and the optional standby by the names above. The local restart guard
starts both at lease expiry. Renaming a unit requires updating the drain binding.
