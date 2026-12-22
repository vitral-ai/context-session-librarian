"""Explicit same-native-ID writer handoff; journals never contain credentials."""
from csl_sync_fs import NO_WINDOW
from contextlib import contextmanager
import hashlib
import json
import re
import urllib.parse
import uuid

from csl_sync_state import SyncError, exclusive, private_json, read_private_json


def fence_path(provider, identifier):
    from csl_sync_providers import provider_home
    if provider not in ('codex', 'claude'):
        raise SyncError('writer_unsupported_source')
    return provider_home(provider) / '.csl-writers' / (hashlib.sha256(native_id(identifier).encode('utf-8')).hexdigest() + '.json')


def read_fence(provider, identifier):
    """Read while holding native_lock. Missing is legacy; malformed fails closed."""
    try:
        value = read_private_json(fence_path(provider, identifier))
    except (SyncError, OSError):
        raise SyncError('invalid_writer_fence') from None
    if value is not None and (value.get('schema_version') != 1 or value.get('provider') != provider or
            value.get('native_session_id') != identifier or value.get('state') not in
            ('active', 'pending', 'publishing', 'releasing', 'released')):
        raise SyncError('invalid_writer_fence')
    return value


def save_fence(provider, identifier, status, binding, *, writer=None):
    """Shared launcher fence, updated under native_lock before a remote mutation."""
    value = dict(schema_version=1, provider=provider, native_session_id=identifier, state=status,
                 binding=binding)
    if writer is not None:
        value['writer'] = writer
    private_json(fence_path(provider, identifier), value, durable=True)


def writer_incarnation(record):
    return dict(registry_session_id=record['registry_id'], account_id=record['account_id'],
                device_id=record['device_id'], generation=record['generation'])


def profile_binding(state):
    return dict(profile=str(state.root.resolve()), device_id=state.get('device_id'),
                endpoint=state.get('settings', {}).get('endpoint'))


def check_fence(state, provider, identifier, *, uploading=False):
    value = read_fence(provider, identifier)
    if value is not None:
        if value.get('binding') != profile_binding(state):
            raise SyncError('writer_fenced')
        if uploading and value['state'] != 'active':
            raise SyncError('writer_fenced')
    return value


def released_here(state, provider, identifier):
    """This profile released the conversation to another device (a move)."""
    try:
        value = read_fence(provider, identifier)
    except SyncError:
        return False
    return bool(value and value['state'] == 'released' and value.get('binding') == profile_binding(state)
                and (state.session(provider, identifier).get('writer') or {}).get('state') == 'released')


def adopt_previous_installation(state):
    """R9-8: this profile was re-enrolled under a new installation ID after
    the old one was removed in Devices. Carry its local writer state over:
    the Host environment link is re-made for the new ID; a conversation this
    profile held as active writer is uploaded again by the new ID (the
    Registry ends a removed device's hold); one it released in a move stays
    released. A fence caught mid-move is left as it is and stays fenced.

    A profile's installation ID changes only by such a re-enrollment, so
    state of the same profile and endpoint under another ID is the previous
    installation's. Runs at sign-in and at each watch start, so a machine
    re-enrolled by an older CSL heals after the update."""
    current = profile_binding(state)
    record = state.get('host_binding')
    if isinstance(record, dict) and record.get('device_id') != current['device_id']:
        state.set('host_binding', None)
    def previous(binding):
        return (isinstance(binding, dict) and binding.get('device_id') != current['device_id']
                and {k: v for k, v in binding.items() if k != 'device_id'} ==
                {k: v for k, v in current.items() if k != 'device_id'})
    for provider, identifier in sorted(state.tracked()):
        if provider not in ('codex', 'claude'):
            continue
        def pending():
            writer = state.session(provider, identifier).get('writer')
            stale_writer = (isinstance(writer, dict) and writer.get('device_id') != current['device_id']
                            and writer.get('endpoint') == current['endpoint'])
            try:
                fence = read_fence(provider, identifier)
            except SyncError:
                return stale_writer
            return stale_writer or (fence is not None and previous(fence.get('binding')))
        if not pending():
            continue  # The usual case: nothing of a previous installation, no lock taken.
        try:
            with native_lock(provider, identifier, wait=NATIVE_LOCK_WAIT):
                fence = read_fence(provider, identifier)
                if fence is not None and previous(fence.get('binding')):
                    if fence['state'] == 'active':
                        fence_path(provider, identifier).unlink(missing_ok=True)
                    elif fence['state'] == 'released':
                        save_fence(provider, identifier, 'released', current, writer=fence.get('writer'))
                local = state.session(provider, identifier)
                writer = local.get('writer')
                if (isinstance(writer, dict) and writer.get('device_id') != current['device_id']
                        and writer.get('endpoint') == current['endpoint']):
                    if writer.get('state') == 'active':
                        local.pop('writer')
                    elif writer.get('state') == 'released':
                        writer['device_id'] = current['device_id']
                    state.save_session(provider, identifier, local)
        except (SyncError, OSError):
            continue  # Left fenced; never blocks the sign-in.


def native_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value):
        raise SyncError('invalid_native_id')
    return value


# Resume steps wait this long for a conversation's native lock, which the
# Host holds only briefly while it checks or records a stopped session.
NATIVE_LOCK_WAIT = 2


@contextmanager
def native_lock(provider, identifier, wait=0):
    from csl_sync_providers import provider_home
    from csl_sync_state import exclusive_wait
    if provider not in ('codex', 'claude'):
        raise SyncError('writer_unsupported_source')
    key = hashlib.sha256(native_id(identifier).encode()).hexdigest()
    with exclusive_wait(provider_home(provider) / '.csl-writers', key + '.lock', wait):
        yield


def adopt_registry_writer(state, registry, provider, identifier, local, response):
    """R9-11: record the writer the registry handed this installation.

    The registry names this device the active writer of a session it took over
    from a removed device (or healed after an earlier takeover). Only a session
    with no local writer record is adopted, only for this exact profile, device
    and endpoint, and only after the registry attests the device again.
    Caller holds native_lock and passes the pass's own session record, so a
    later save of that record keeps the writer. Returns the writer headers, or
    None when nothing was adopted."""
    if provider not in ('codex', 'claude') or local.get('writer') is not None:
        return None
    writer = response.get('writer') if isinstance(response, dict) else None
    device = state.get('device_id')
    if (not isinstance(writer, dict) or not device or writer.get('device_id') != device or
            writer.get('state') != 'active' or type(writer.get('generation')) is not int or
            not 0 < writer['generation'] < (1 << 53) or not isinstance(response.get('id'), str) or
            response.get('provider') != provider or response.get('native_id') != identifier):
        return None
    fence = read_fence(provider, identifier)
    if fence is not None and (fence.get('binding') != profile_binding(state) or fence['state'] != 'active'):
        return None
    try:
        account = Writer(state, registry).attest(device)
    except SyncError:
        return None
    record = dict(endpoint=state.get('settings', {}).get('endpoint'), registry_id=response['id'],
                  snapshot_id=response.get('snapshot_id'), device_id=device, account_id=account,
                  generation=writer['generation'], state='active')
    local['writer'] = record
    state.save_session(provider, identifier, local)
    save_fence(provider, identifier, 'active', profile_binding(state), writer=writer_incarnation(record))
    return {'X-Vitral-Session-Writer': str(record['generation'])}


def adopt_removed_writer(state, registry, provider, identifier):
    """R9-11b: ask the registry once for the writer of a conversation that a
    removed device left empty (or still holds). Nothing is uploaded, so an
    unchanged conversation heals too.

    Asked for a synced conversation with no local writer record (fence absent
    or this profile's released fence), or for a released record of this exact
    device and endpoint (with this profile's released fence); once per device,
    any refusal is final. The writer is recorded only if it names this device,
    is active at a higher generation (than a released record), and the
    registry attests the device again. Caller holds native_lock. Returns True
    when the writer was adopted."""
    if provider not in ('codex', 'claude'):
        return False
    local = state.session(provider, identifier)
    previous = local.get('writer')
    device = state.get('device_id')
    endpoint = state.get('settings', {}).get('endpoint')
    if not device or not endpoint or local.get('writer_adopt_probe') == device:
        return False
    fence = read_fence(provider, identifier)
    released_fence = bool(fence) and fence['state'] == 'released' and fence.get('binding') == profile_binding(state)
    if previous is None:
        if local.get('status') != 'synced' or not local.get('files') or (fence and not released_fence):
            return False
        path = ('/sessions/' + urllib.parse.quote(provider, safe='') + '/' +
                urllib.parse.quote(native_id(identifier), safe='') + '/writer/adopt')
        floor = 0
    elif (isinstance(previous, dict) and previous.get('state') == 'released' and previous.get('device_id') == device and
            previous.get('endpoint') == endpoint and isinstance(previous.get('registry_id'), str) and
            re.fullmatch(r'[A-Za-z0-9_-]{1,128}', previous['registry_id']) and
            type(previous.get('generation')) is int and released_fence):
        path = '/sessions/' + previous['registry_id'] + '/writer/adopt'
        floor = previous['generation']
    else:
        return False
    try:
        writer = registry.call('POST', path, body={}, headers={'X-Vitral-Writer-Adopt': '1'})
    except SyncError as error:
        if error.status is not None and 400 <= error.status < 500:
            local['writer_adopt_probe'] = device  # refused: not a removed device's conversation
            state.save_session(provider, identifier, local)
        return False
    recording = writer.get('recording_id') if isinstance(writer, dict) else None
    if (not isinstance(writer, dict) or writer.get('device_id') != device or writer.get('state') != 'active' or
            type(writer.get('generation')) is not int or not floor < writer['generation'] < (1 << 53) or
            not isinstance(writer.get('snapshot_id'), str) or not writer['snapshot_id'] or
            not isinstance(recording, str) or (previous is not None and recording != previous['registry_id'])):
        return False
    try:
        native_id(recording)
        account = Writer(state, registry).attest(device)
    except SyncError:
        return False
    record = dict(endpoint=endpoint, registry_id=recording, snapshot_id=writer['snapshot_id'],
                  device_id=device, account_id=account, generation=writer['generation'], state='active')
    local['writer'] = record
    local['writer_adopt_probe'] = device
    state.save_session(provider, identifier, local)
    save_fence(provider, identifier, 'active', profile_binding(state), writer=writer_incarnation(record))
    return True


def write_headers(state, provider, identifier, registry=None):
    fence = check_fence(state, provider, identifier, uploading=True)
    record = state.session(provider, identifier).get('writer')
    if record is None:
        if fence is not None:
            raise SyncError('writer_fenced')
        return {}
    if (record.get('state') != 'active' or record.get('device_id') != state.get('device_id') or
            record.get('endpoint') != state.get('settings', {}).get('endpoint')):
        raise SyncError('writer_fenced')
    generation = record.get('generation')
    if type(generation) is not int or generation <= 0:
        raise SyncError('writer_fenced')
    if registry is None or Writer(state, registry).attest(record['device_id']) != record.get('account_id'):
        raise SyncError('writer_device_required')
    return {'X-Vitral-Session-Writer': str(generation)}


class Writer:
    def __init__(self, state, registry):
        self.state, self.registry = state, registry

    def attest(self, expected_device):
        from csl_sync_http import checked_url
        settings = self.state.get('settings', {})
        if settings.get('kind') != 'local' or not self.state.get('registered'):
            raise SyncError('writer_device_required')
        if expected_device != self.state.get('device_id'):
            raise SyncError('writer_device_required')
        if not isinstance(settings.get('token_endpoint'), str):
            raise SyncError('writer_device_required')
        token_url = urllib.parse.urlsplit(checked_url(settings['token_endpoint']))
        endpoint = urllib.parse.urlunsplit((token_url.scheme, token_url.netloc, '/session-registry/authorize', '', ''))
        result = self.registry.http.request(endpoint, 'POST', data=b'{"action":"write"}',
            headers={'Authorization': 'Bearer ' + self.registry.tokens.access_token(), 'Content-Type': 'application/json'}, retry=False)
        if (result.get('kind') != 'collector' or result.get('device_id') != expected_device or
                not isinstance(result.get('account_id'), str) or not result['account_id']):
            raise SyncError('writer_device_required')
        return result['account_id']

    def released(self, registry_id, provider, identifier, snapshot, generation):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', registry_id or ''):
            raise SyncError('invalid_registry_session_id')
        if type(generation) is not int or generation < 0:
            raise SyncError('writer_fenced')
        row = self.registry.call('GET', '/sessions/' + registry_id, writer_busy=True)
        if (row.get('id') != registry_id or row.get('provider') != provider or row.get('native_id') != identifier or
                row.get('snapshot_id') != snapshot):
            raise SyncError('writer_snapshot_changed')
        owner = row.get('writer', {})
        if owner.get('state') != 'released' or owner.get('generation') != generation:
            raise SyncError('writer_in_use')
        if row.get('sync', {}).get('complete') is not True or row.get('package', {}).get('available') is not True:
            raise SyncError('source_incomplete')
        return row

    def revision_post(self, action, provider, identifier, registry_id, snapshot,
                      generation, device, body, *, key=None):
        """Retry only a proven CAS conflict, with durable readback between attempts.

        Unknown outcomes keep their existing journal/fence semantics. In particular,
        an apparent acquire success in GET is not proof of our request: only the
        server's idempotent POST can check its private request ID.
        """
        for attempt in range(3):
            try:
                return self.registry.call('POST', '/sessions/' + registry_id + '/writer/' + action,
                                          body=dict(body), **({'key': key} if key else {}))
            except SyncError as error:
                if error.status != 409 or error.code != 'revision_conflict':
                    raise
            row = self.registry.call('GET', '/sessions/' + registry_id, writer_busy=True)
            if (row.get('id') != registry_id or row.get('provider') != provider or
                    row.get('native_id') != identifier or row.get('snapshot_id') != snapshot):
                raise SyncError('writer_snapshot_changed')
            owner = row.get('writer', {})
            current = owner.get('generation')
            state = owner.get('state')
            if action == 'release':
                allowed = (type(current) is int and current == generation and
                           owner.get('device_id') == device and state in ('legacy', 'active', 'released'))
            else:
                allowed = (type(current) is int and (
                    (current == generation and state == 'released') or
                    (generation == 0 and current == 0 and state == 'legacy' and owner.get('device_id') == device) or
                    (current == generation + 1 and state == 'active' and owner.get('device_id') == device)))
            if not allowed:
                raise SyncError('writer_fenced')
            if row.get('sync', {}).get('complete') is not True or row.get('package', {}).get('available') is not True:
                raise SyncError('writer_snapshot_incomplete')
            if action == 'release' and state == 'released':
                return owner
            if attempt == 2:
                # The original pending/releasing journal remains the only retryable intent.
                raise SyncError('revision_conflict', status=409, retryable=True)
            import time
            time.sleep(0.05 * (attempt + 1))

    def acquire(self, provider, identifier, *, registry_id, snapshot, generation, request_id,
                expected_device, package_sha256, account_id, destinations):
        native_id(identifier)
        native_id(registry_id)
        if (not isinstance(snapshot, str) or not snapshot or type(generation) is not int or generation < 0 or
                not isinstance(account_id, str) or not account_id or not destinations):
            raise SyncError('invalid_writer_binding')
        try:
            if str(uuid.UUID(request_id)) != request_id: raise ValueError()
        except (ValueError, TypeError, AttributeError):
            raise SyncError('invalid_writer_request_id') from None
        binding = dict(endpoint=self.state.get('settings', {})['endpoint'], registry_id=registry_id,
            snapshot_id=snapshot, previous_generation=generation, request_id=request_id,
            device_id=expected_device, account_id=account_id, package_sha256=package_sha256,
            destinations=destinations)
        local = self.state.session(provider, identifier)
        previous = local.get('writer')
        fence = check_fence(self.state, provider, identifier)
        if previous and previous.get('state') == 'released':
            # A completed handoff can later return to this installation. An
            # ambiguous pending operation still requires its original binding.
            if (not fence or fence['state'] != 'released' or
                    previous.get('account_id') != account_id or
                    previous.get('device_id') != expected_device or
                    previous.get('endpoint') != binding['endpoint'] or
                    type(previous.get('generation')) is not int or generation < previous['generation'] or
                    self.attest(expected_device) != account_id):
                raise SyncError('writer_fenced')
            # The old released fence already forbids launch. Commit the new
            # exact request before replacing it, so a failed SQLite write
            # cannot leave a pending fence beside the old released journal.
            local['writer'] = dict(binding, state='pending')
            self.state.save_session(provider, identifier, local)
            previous = local['writer']
        if previous and any(previous.get(key) != value for key, value in binding.items()):
            raise SyncError('writer_request_conflict')
        if previous and previous.get('state') in ('publishing', 'active'):
            return previous
        # Persist the exact request BEFORE acquire. On ambiguity, only that request can resume.
        local['writer'] = dict(binding, state='pending')
        save_fence(provider, identifier, 'pending', profile_binding(self.state))
        self.state.save_session(provider, identifier, local)
        response = self.revision_post('acquire', provider, identifier, registry_id, snapshot, generation,
            expected_device, dict(request_id=request_id, expected_snapshot_id=snapshot,
                                  expected_generation=generation), key=request_id)
        if (response.get('device_id') != expected_device or type(response.get('generation')) is not int or
                response['generation'] != generation + 1 or response.get('state') != 'active'):
            raise SyncError('invalid_writer_response')
        local['writer'] = dict(binding, state='publishing', generation=response['generation'])
        self.state.save_session(provider, identifier, local)
        save_fence(provider, identifier, 'publishing', profile_binding(self.state))
        return local['writer']

    def published(self, provider, identifier):
        local = self.state.session(provider, identifier)
        record = local.get('writer', {})
        if record.get('state') not in ('publishing', 'active'):
            raise SyncError('writer_fenced')
        record['state'] = 'active'
        self.state.save_session(provider, identifier, local)
        save_fence(provider, identifier, 'active', profile_binding(self.state),
                   writer=writer_incarnation(record))

    def release(self, provider, identifier, *, registry_id, snapshot, generation, expected_device):
        """Caller holds native_lock and has positively observed the managed end."""
        native_id(registry_id)
        if type(generation) is not int or generation < 0:
            raise SyncError('invalid_writer_generation')
        account = self.attest(expected_device)
        check_fence(self.state, provider, identifier)
        local = self.state.session(provider, identifier)
        previous = local.get('writer')
        if generation and (not previous or previous.get('generation') != generation or
                           previous.get('registry_id') != registry_id or previous.get('account_id') != account):
            raise SyncError('writer_fenced')
        if previous and (previous.get('snapshot_id') != snapshot and previous.get('state') in ('releasing','released')):
            raise SyncError('writer_request_conflict')
        row = self.registry.call('GET', '/sessions/' + registry_id, writer_busy=True)
        if (row.get('id') != registry_id or row.get('provider') != provider or
                row.get('native_id') != identifier or row.get('snapshot_id') != snapshot):
            raise SyncError('writer_snapshot_changed')
        owner = row.get('writer', {})
        if owner.get('generation') != generation or owner.get('device_id') != expected_device:
            raise SyncError('writer_fenced')
        if row.get('sync', {}).get('complete') is not True or row.get('package', {}).get('available') is not True:
            raise SyncError('writer_snapshot_incomplete')
        if owner.get('state') == 'released':
            if not previous or previous.get('state') not in ('releasing','released'):
                raise SyncError('writer_fenced')
        elif owner.get('state') not in ('legacy', 'active'):
            raise SyncError('writer_fenced')
        record = dict(previous or {}, endpoint=self.state.get('settings', {})['endpoint'],
                      registry_id=registry_id, snapshot_id=snapshot, generation=generation,
                      account_id=account, device_id=expected_device, state='releasing')
        # A lost response leaves both collector and managed launcher fenced.
        save_fence(provider, identifier, 'releasing', profile_binding(self.state))
        local['writer'] = record
        self.state.save_session(provider, identifier, local)
        if owner.get('state') != 'released':
            self.revision_post('release', provider, identifier, registry_id, snapshot, generation,
                               expected_device, dict(generation=generation, expected_snapshot_id=snapshot))
        self.released(registry_id, provider, identifier, snapshot, generation)
        record['state'] = 'released'
        self.state.save_session(provider, identifier, local)
        save_fence(provider, identifier, 'released', profile_binding(self.state))
        return dict(state='released', generation=generation)



def require_stopped(provider, identifier, *, host='vitral-host'):
    """Only the trusted host's positive process-end receipt authorizes a handoff."""
    import subprocess
    import tempfile
    from datetime import datetime
    try:
        # Spool stdout: even a broken local CLI cannot grow collector memory.
        with tempfile.TemporaryFile() as output:
            result = subprocess.run([host, 'keeper-receipt', '--provider', provider,
                                     '--native-id', identifier], stdout=output,
                                    stderr=subprocess.DEVNULL, timeout=10, check=False, creationflags=NO_WINDOW)
            output.seek(0)
            raw = output.read(16385)
        if result.returncode or len(raw) > 16384:
            raise ValueError()
        value = json.loads(raw)
        process, end = value.get('process'), value.get('end')
        if (value.get('schema_version') != 1 or value.get('provider') != provider or
                value.get('native_session_id') != identifier or
                not isinstance(value.get('keeper_session_id'), str) or not value['keeper_session_id'] or
                not isinstance(process, dict) or type(process.get('pid')) is not int or process['pid'] <= 0 or
                not isinstance(process.get('start_identity'), str) or not 0 < len(process['start_identity']) <= 512 or
                not isinstance(end, dict) or type(end.get('exit_status')) is not int or
                not 0 <= end['exit_status'] <= 255):
            raise ValueError()
        ended = datetime.fromisoformat(end['exited_at'].replace('Z', '+00:00'))
        if ended.utcoffset() is None or ended.utcoffset().total_seconds() != 0:
            raise ValueError()
        return value
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.TimeoutExpired):
        raise SyncError('writer_unsupported_source') from None

