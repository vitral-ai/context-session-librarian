# Enable provisioning on an existing connector pair

Use the installed CSL release and its Python environment. The migration adds one drop-in to each existing user connector unit and updates its machine metadata. The bridge store, adapter bindings, launcher, and existing unit commands are reused.

Set `build`, `sdk`, `machine`, `metadata`, `adapter`, and `state` to the installed release, Python executable, host label, existing metadata file, existing NATS adapter file, and a new private staging directory on that host.

```bash
migrate() {
  PYTHONPATH="$build" "$sdk" "$build/scripts/migrate-machine-provision.py" "$@" \
    --machine "$machine" --metadata "$metadata" --adapter "$adapter" --state "$state"
}
```

On the laptop, use `migrate request-key`. It creates a private local seed and prints the public key and possession proof. Send that public request to the owner. The owner submits it through the authenticated `ctl.admin` operation `machine-provision-issue` and returns its response in a private JSON file. Save that response locally with mode 0600. The seed stays on the laptop, and the owner credential stays on the owner host.

```bash
migrate stage --owner-response "$owner_response"
```

On Threadripper, use `migrate stage` to reuse the existing exact provisioning credential. The migration checks the JWT's machine name and one-subject response scope.

Stage during the approved rollout so a concurrent connector restart cannot activate the listener before its requester grant is ready. Reload the user unit definitions and restart the connector pair under the existing bounded drain lease. Verify the exact listener on both brokers before enabling its owner routes. Consult the infra rollout for host order, claimant readback, and the server flag changes.

If activation fails, run `migrate rollback` in the approved lease window, reload unit definitions, and start the previous units. This restores the original metadata byte for byte and removes the two migration snippets. The existing build pins and private staged key remain available for recovery.
