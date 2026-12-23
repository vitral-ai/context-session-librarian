"""Conservative same-native return, anchored to a locally completed release.

The native lock and pending writer fence remain held through every call here.
Neither a larger generation nor acquiring a writer proves transcript ancestry.
"""
import hashlib
import json
import os
from pathlib import Path
import tempfile

from csl_sync_state import SyncError, private_json, read_private_json, private_directory


def save(path, value, *, limit=1024**2):
    # The shared private reader is bounded to one MiB. Never persist a proof
    # that could become unreadable after a crash or restart.
    if len(json.dumps(value, separators=(',', ':'), ensure_ascii=True).encode('ascii')) > limit:
        raise SyncError('writer_checkpoint_limit')
    private_json(path, value, durable=True)


def retirement_path(state, request_id):
    return state.root / 'standalone-retired' / (request_id + '.json')


def return_path(state, q):
    return state.root / 'standalone-return' / q['request_id'] / 'intent.json'


def inventory(provider, native_id):
    from csl_sync_providers import raw_files, provider_home
    from csl_resume import safe_destination
    result = []
    for item in raw_files(provider, native_id):
        safe_destination(Path(item['path']), provider_home(provider))
        if item['size'] != item['complete_length']:
            raise SyncError('native_destination_conflict')
        result.append({k: item[k] for k in ('path', 'file_key', 'relative_path', 'role', 'mode', 'sha256')} |
                      {'bytes': item['size']})
    return result


def capture(state, q, manifest):
    """Freeze the verified release checkpoint before any local/Registry effect."""
    from csl_standalone_writer import binding, manifest_entry
    from csl_sync_writer import profile_binding
    files = inventory(q['provider'], q['native_id'])
    expected = {(f['file_key'], f['relative_path'], f['role'], f['bytes'], f['sha256'])
                for f in manifest_entry(q, manifest)['files']}
    actual = {(f['file_key'], f['relative_path'], f['role'], f['bytes'], f['sha256']) for f in files}
    if actual != expected or len(files) != len(expected):
        raise SyncError('writer_snapshot_changed')
    value = dict(schema_version=1, binding=binding(q), profile=profile_binding(state),
                 manifest=manifest, files=files)
    path = retirement_path(state, q['request_id'])
    previous = read_private_json(path)
    if previous is not None and previous != value:
        raise SyncError('writer_request_conflict')
    # Retirement proof is optional for forward transfer. An oversized checkpoint
    # remains releasable, but cannot later authorize replacement on this device.
    try:
        save(path, value, limit=256 * 1024)
    except SyncError as error:
        if error.code != 'writer_checkpoint_limit': raise


def stopped_receipt_binding(prior, q):
    """The binding to read the stopped receipt with on a return.

    The receipt is read from this machine's current Host and collector setup:
    a collector update rewrites the setup digest, and a re-enrolled Host has new
    host and environment ids. The retirement itself is checked separately.
    """
    return prior | {k: q[k] for k in ('host_id', 'environment_id', 'setup_sha256')}


def inspect_retirement(state, registry, q, target, *, observational=False):
    """Observe retirement eligibility under the native lock; persist nothing.

    The caller supplies read-only state/Registry adapters for a preflight. This
    validates local retirement, not incoming package ancestry or new authority.
    """
    from csl_standalone_writer import binding, handoff, manifest_entry, probe, validate, canonical_uuid
    from csl_sync_writer import check_fence, profile_binding
    local = state.session(q['provider'], q['native_id'])
    old = local.get('writer', {})
    fence = check_fence(state, q['provider'], q['native_id'])
    if (not fence or fence['state'] != 'released' or old.get('state') != 'released' or
            old.get('account_id') != q['account_id'] or old.get('device_id') != q['expected_device_id'] or
            old.get('registry_id') != q['registry_session_id'] or
            old.get('endpoint') != state.get('settings', {}).get('endpoint') or
            type(old.get('generation')) is not int or not 0 < old['generation'] < q['source_generation']):
        raise SyncError('native_destination_conflict')
    old_id = old.get('request_id')
    if not canonical_uuid(old_id):
        raise SyncError('native_destination_conflict')
    proof = read_private_json(retirement_path(state, old_id))
    complete = read_private_json(state.root / 'standalone-writer' / (old_id + '-release.json'))
    if (not proof or set(proof) != {'schema_version', 'binding', 'profile', 'manifest', 'files'} or
            proof['schema_version'] != 1 or proof['profile'] != profile_binding(state) or
            complete != {'binding': proof['binding'], 'state': 'complete'}):
        raise SyncError('native_destination_conflict')
    prior = validate(proof['binding'] | {k: q[k] for k in ('expected_watch_pid', 'expected_watch_birth')})
    # The setup digest may differ: a collector update rewrites the setup file.
    # The same account and collector device still attest the retirement.
    keys = ('account_id', 'expected_device_id', 'provider', 'native_id', 'registry_session_id')
    # The retirement was written by this collector's own state for this same
    # device and setup. A Host re-enrolled on this machine since then has a new
    # host and environment; both change together, never only one.
    host = ('host_id', 'environment_id')
    same_host = all(prior[k] == q[k] for k in host)
    reenrolled = all(prior[k] != q[k] for k in host)
    if (prior['action'] != 'release' or any(prior[k] != q[k] for k in keys) or not (same_host or reenrolled) or
            prior['source_generation'] != old['generation'] or prior['snapshot_id'] != old.get('snapshot_id') or
            prior['request_sha256'] != old.get('standalone_request') or
            # A sign-in before R8-4's fix reset the local copy of the snapshot id;
            # the released writer record above still pins the same snapshot.
            local.get('snapshot_id') not in (None, prior['snapshot_id'])):
        raise SyncError('native_destination_conflict')
    manifest_entry(prior, proof['manifest'])
    files = inventory(q['provider'], q['native_id'])
    if not any(f['path'] == str(target) and f['file_key'] == 'main' for f in files):
        raise SyncError('native_destination_conflict')
    # R8-4: a released copy whose conversation records are unchanged but whose
    # other files changed (metadata) is replaced; publish() archives the current
    # bytes first. New turns written to the released copy are real divergence:
    # refuse, so the user keeps them and Fork stays the way out.
    diverged = files != proof['files']
    if diverged:
        def records(items):
            return {f['relative_path']: (f['bytes'], f['sha256']) for f in items
                    if f['role'] in ('transcript', 'subagent')}
        if records(files) != records(proof['files']):
            released, messages = appended_records(files, proof['files'])
            if messages:
                # Real turns were written here after the release (cl-verify on
                # #445). With no notice to the person yet, keep refusing: Fork
                # stays the way out and nothing disappears from view (R8-4).
                raise SyncError('native_destination_conflict')
    # The old immutable acquired receipt proves that this release really retired
    # the writer. It does not substitute for the member ancestry checks below.
    receipt = handoff(registry, prior)
    if receipt['state'] != 'acquired':
        raise SyncError('native_destination_conflict')
    current = stopped_receipt_binding(prior, q)
    probe(state, current, observational=True) if observational else probe(state, current)
    value = dict(schema_version=1, binding=binding(q), retired=proof | {'files': files} if diverged else proof,
                 prior_receipt=receipt, target=str(target), acquired=None, plan=None, conflict=False)
    if diverged:
        value['diverged'] = True
        if records(files) != records(proof['files']):
            # v0.4.62: the released prefix the incoming copy must extend, and
            # whether the set-aside local lines hold messages.
            value['released'] = released
            value['local_messages'] = messages
    return value


def appended_records(files, released_files):
    """Accept a transcript that is the released bytes plus complete records.

    v0.4.62 (cl-win T4): an agent opened on a conversation that had moved away
    writes a few records before Vitral stops it (Codex: settings, task start,
    turn context). The return must not refuse because of them: the incoming
    copy, which extends the released bytes, replaces the file, and publish()
    archives the current local bytes first. Nothing is merged or deleted.
    Any other change to a record file is still a conflict.
    """
    from csl_canonical import strict_json
    from csl_sync_fs import open_read
    old = {f['relative_path']: f for f in released_files if f['role'] in ('transcript', 'subagent')}
    new = {f['relative_path']: f for f in files if f['role'] in ('transcript', 'subagent')}
    if set(old) != set(new):
        raise SyncError('native_destination_conflict')
    released, messages = {}, False
    for relative, before in old.items():
        now = new[relative]
        if (now['bytes'], now['sha256']) == (before['bytes'], before['sha256']):
            continue
        if (before['mode'] != 'append' or before['role'] != 'transcript' or now['bytes'] <= before['bytes'] or
                (now['file_key'], now['role'], now['path']) != (before['file_key'], before['role'], before['path'])):
            raise SyncError('native_destination_conflict')
        with os.fdopen(open_read(Path(now['path'])), 'rb') as source:
            digest = hashlib.sha256(); left = before['bytes']; last = b''
            while left:
                data = source.read(min(left, 1024**2))
                if not data:
                    raise SyncError('native_destination_conflict')
                digest.update(data); left -= len(data); last = data[-1:]
            if digest.hexdigest() != before['sha256'] or before['bytes'] and last != b'\n':
                raise SyncError('native_destination_conflict')
            tail, read = b'', before['bytes']
            while line := source.readline(8 * 1024**2 + 1):
                read += len(line)
                try:
                    if len(line) > 8 * 1024**2 or not line.endswith(b'\n'):
                        raise ValueError()
                    record = strict_json(line) if line.strip() else {}
                    if not isinstance(record, dict):
                        raise ValueError()
                except (ValueError, UnicodeError):
                    raise SyncError('native_destination_conflict') from None
                messages = messages or conversation_message(record)
            if read != now['bytes']:
                raise SyncError('native_destination_conflict')
        released[relative] = dict(bytes=before['bytes'], sha256=before['sha256'])
    return released, messages


def conversation_message(record):
    """A user or agent message (Claude, Codex), as opposed to settings or markers."""
    kind, payload = record.get('type'), record.get('payload')
    if kind in ('user', 'assistant'):
        return True
    if isinstance(payload, dict):
        # Codex also writes developer and system messages (tool lists,
        # instructions) when it opens a conversation: not a turn (cl-verify).
        return (kind == 'response_item' and payload.get('type') == 'message' and
                payload.get('role') not in ('developer', 'system') or
                kind == 'event_msg' and payload.get('type') in ('user_message', 'agent_message'))
    return False


def prepare(state, registry, q, target):
    """Persist the admitted return plan before any acquisition."""
    value = inspect_retirement(state, registry, q, target)
    save(return_path(state, q), value)
    return value


def load(state, q):
    from csl_standalone_writer import binding
    value = read_private_json(return_path(state, q))
    if value is not None and (set(value) - {'diverged', 'released', 'local_messages'} != {'schema_version', 'binding', 'retired', 'prior_receipt',
                                                          'target', 'acquired', 'plan', 'conflict'} or
                              value.get('diverged', True) is not True or
                              value['schema_version'] != 1 or value['binding'] != binding(q)):
        raise SyncError('writer_request_conflict')
    return value


def acquired(state, q, value, receipt):
    if value['acquired'] is not None and value['acquired'] != receipt:
        raise SyncError('writer_request_conflict')
    value['acquired'] = receipt
    save(return_path(state, q), value)


def conflict(state, q, value):
    # A definitive conflict AFTER acquisition is held authority, not a rollback
    # or permission to mint another UUID. Exact readback returns this same result.
    value['conflict'] = True
    save(return_path(state, q), value)
    held(state, q, value)


def held(state, q, value):
    from csl_standalone_writer import record_writer, validate_handoff, verify_local_owner
    # Recover a crash between the conflict record and its SQLite/fence update.
    receipt = validate_handoff(q, value['acquired'])
    local = verify_local_owner(state, q)
    if (value['conflict'] is not True or receipt['state'] != 'acquired' or local.get('state') not in ('pending', 'publishing') or
            local.get('generation') != q['source_generation'] + 1):
        raise SyncError('writer_fenced')
    record_writer(state, q, 'pending', q['source_generation'] + 1,
                  registry_acquired=value['acquired'], return_conflict=True)
    raise SyncError('native_return_conflict', retryable=False)


def same_bytes(path, digest):
    """A different digest is proof; a failed read is not."""
    from csl_sync_fs import open_read
    try:
        with os.fdopen(open_read(path), 'rb') as source:
            return hashlib.file_digest(source, 'sha256').hexdigest() == digest
    except FileNotFoundError:
        return False


def sync_native_parents(path, root):
    """Persist every directory entry created below the existing provider root.

    Replay cannot tell which ancestor mkdir created before a crash, so it syncs
    the whole bounded path on matching-byte replay as well.
    """
    from csl_sync_fs import flush_directory
    path.relative_to(root)
    while True:
        flush_directory(path)
        if path == root: break
        path = path.parent


def validate_plan(state, q, value, entry, plans):
    """Require complete-record prefix ancestry; refuse rewrites and missing files."""
    from csl_sync_fs import open_read
    old_files = {f['relative_path']: f for f in value['retired']['files']}
    incoming = {f['relative_path']: f for f in entry['files']}
    by_path = {str(destination): local for _, local, destination, _ in plans}
    proposed = []
    for item, (_, _, destination, _) in zip(entry['files'], plans, strict=True):
        old = old_files.get(item['relative_path'])
        proposed.append(dict(path=str(destination), sha256=item['sha256'], old=old))
    if value['plan'] is not None:
        if value['plan'] != proposed:
            raise SyncError('writer_request_conflict')
        return
    if not set(old_files).issubset(incoming):
        conflict(state, q, value)
    # Unsupported Codex companion/history rewrites cannot be proven by its
    # primary append-only transcript inventory.
    if q['provider'] == 'codex' and len(incoming) != 1:
        conflict(state, q, value)
    # Validate complete JSON records for append-only companions as well as the
    # primary (whose provider identity was checked by the caller).
    from csl_canonical import strict_json
    for item, (_, local, _, _) in zip(entry['files'], plans, strict=True):
        if item['role'] != 'subagent': continue
        with local.open('rb') as source:
            while line := source.readline(8 * 1024**2 + 1):
                try:
                    if len(line) > 8 * 1024**2 or not line.endswith(b'\n'):
                        raise ValueError()
                    if line.strip() and not isinstance(strict_json(line), dict): raise ValueError()
                except (ValueError, UnicodeError):
                    conflict(state, q, value)
    # Nothing is archived or swapped until every incoming member proves ancestry.
    for relative, old in old_files.items():
        item = incoming[relative]
        if (old['file_key'], old['role']) != (item['file_key'], item['role']):
            conflict(state, q, value)
        new = by_path.get(old['path'])
        if new is None or not same_bytes(Path(old['path']), old['sha256']):
            conflict(state, q, value)
        if value.get('diverged'):
            continue  # Replaced wholesale; publish() archives the changed copy.
        if old['mode'] == 'append' and old['role'] in ('transcript', 'subagent'):
            # The incoming copy extends the released bytes, not lines this
            # machine added after the release (archived, then replaced).
            old = old | value.get('released', {}).get(relative, {})
            if item['bytes'] < old['bytes']:
                conflict(state, q, value)
            with os.fdopen(open_read(new), 'rb') as source:
                digest = hashlib.sha256(); left = old['bytes']; last = b''
                while left:
                    data = source.read(min(left, 1024**2))
                    if not data: conflict(state, q, value)
                    digest.update(data); left -= len(data); last = data[-1:]
                if digest.hexdigest() != old['sha256'] or old['bytes'] and last != b'\n':
                    conflict(state, q, value)
        elif (item['bytes'], item['sha256']) != (old['bytes'], old['sha256']):
            conflict(state, q, value)
    value['plan'] = proposed
    try:
        save(return_path(state, q), value)
    except SyncError as error:
        if error.code != 'writer_checkpoint_limit': raise
        value['plan'] = None
        conflict(state, q, value)


def current_inventory(state, q, value):
    """Persist definitive local conflicts only after acquisition is known.

    Provider source_unavailable/source_changing and OS errors may be transient
    read failures; they cannot prove a terminal conflict.
    """
    from csl_sync_providers import ProviderError
    try:
        return inventory(q['provider'], q['native_id'])
    except (SyncError, ProviderError) as error:
        definitive = error.code in {
            'native_destination_conflict', 'session_not_found', 'ambiguous_native_id',
            'symlink_source', 'unsafe_source', 'invalid_complete_record', 'record_size_limit'}
        if definitive and value['acquired'] is not None:
            conflict(state, q, value)
        raise


def verify_current(state, q, value, *, complete=False):
    """Restart admits only planned old/new bytes, never an extra local branch."""
    expected = {p['path']: p for p in value['plan']}
    current = current_inventory(state, q, value)
    present = {f['path'] for f in current}
    for item in current:
        plan = expected.get(item['path'])
        if plan is None:
            conflict(state, q, value)
        allowed = {plan['sha256']}
        if not complete and plan['old'] is not None:
            allowed.add(plan['old']['sha256'])
        if item['sha256'] not in allowed:
            conflict(state, q, value)
    required = {p['path'] for p in value['plan'] if complete or p['old'] is not None}
    if not required.issubset(present):
        conflict(state, q, value)


def publish(state, q, value, plans):
    """Archive all retired bytes durably before the first atomic replacement."""
    from csl_resume import safe_destination
    from csl_sync_fs import open_read, durable_replace, flush_directory, protect_fd
    from csl_sync_providers import provider_home
    from csl_transfer import publish_session_file
    verify_current(state, q, value)
    archive = private_directory(return_path(state, q).parent / 'archive')
    root = provider_home(q['provider'])
    for index, old in enumerate(value['retired']['files']):
        backup = archive / str(index)
        path = Path(old['path']); safe_destination(path, root)
        if not backup.exists():
            if not same_bytes(path, old['sha256']): conflict(state, q, value)
            publish_session_file(path, backup)
        if not same_bytes(backup, old['sha256']): conflict(state, q, value)
        # Matching bytes can be the result of a crash after link but before
        # directory fsync. Re-establish durability on exact replay as well.
    flush_directory(archive)
    flush_directory(archive.parent)
    for primary, local, destination, digest in sorted(plans):
        safe_destination(destination, root)
        item = next(p for p in value['plan'] if p['path'] == str(destination))
        if destination.exists():
            if same_bytes(destination, digest):
                sync_native_parents(destination.parent, root)
                continue
            if item['old'] is None or not same_bytes(destination, item['old']['sha256']):
                conflict(state, q, value)
        elif item['old'] is not None:
            conflict(state, q, value)
        destination.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        safe_destination(destination, root)
        fd, temporary = tempfile.mkstemp(prefix='.csl-return-', dir=destination.parent)
        try:
            protect_fd(fd)
            with os.fdopen(fd, 'wb') as output, os.fdopen(open_read(local), 'rb') as source:
                while data := source.read(1024**2): output.write(data)
                output.flush(); os.fsync(output.fileno())
            safe_destination(destination, root)
            if item['old'] is None:
                os.link(temporary, destination, follow_symlinks=False)
            else:
                if not same_bytes(destination, item['old']['sha256']): conflict(state, q, value)
                durable_replace(temporary, destination)
            sync_native_parents(destination.parent, root)
            if not same_bytes(destination, digest): conflict(state, q, value)
        finally:
            Path(temporary).unlink(missing_ok=True)
    verify_current(state, q, value, complete=True)
