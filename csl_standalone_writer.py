"""Fixed standalone writer operations, executed only by the locked watcher worker."""
from csl_sync_fs import NO_WINDOW
from datetime import datetime, timezone
import hashlib
import json
import os
import time
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import uuid
from urllib.parse import urlencode

from csl_sync_state import SyncError, private_json, read_private_json

BASE = {'schema_version', 'action', 'expected_watch_pid', 'expected_watch_birth',
        'account_id', 'expected_device_id', 'host_id', 'environment_id', 'setup_sha256',
        'provider', 'native_id', 'registry_session_id', 'snapshot_id', 'manifest_sha256',
        'request_id', 'request_sha256', 'source_generation', 'source_device_id', 'target_device_id'}
ACTIONS = {'adopt_legacy', 'release', 'stage'}
RESPONSE = {'schema_version', 'action', 'request_id', 'request_sha256', 'account_id', 'device_id',
            'host_id', 'environment_id', 'setup_sha256', 'provider', 'native_id', 'registry_session_id',
            'snapshot_id', 'manifest_sha256', 'source_device_id', 'target_device_id',
            'source_generation', 'generation', 'state'}
STATES = {'adopt_legacy': 'adopted', 'release': 'released', 'stage': 'staged'}


def canonical_uuid(value):
    try: return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError: return False


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def snapshot_id(value):
    try: return isinstance(value, str) and 0 < len(value.encode("utf-8")) <= 512
    except UnicodeError: return False


def stopped(value):
    try:
        if (set(value) != {'keeper_session_id', 'process', 'end'} or
                not value['keeper_session_id'].startswith('live-') or
                not canonical_uuid(value['keeper_session_id'][5:]) or
                set(value['process']) != {'pid', 'start_identity'} or
                type(value['process']['pid']) is not int or not 1 <= value['process']['pid'] <= 2147483647 or
                not matches(r'[a-z0-9._:-]{1,128}', value['process']['start_identity']) or
                set(value['end']) - {'unconfirmed'} != {'exited_at', 'exit_status'} or
                # A restarted Host's proof that the process is gone has no exit status.
                ('unconfirmed' in value['end'] and
                    (value['end']['unconfirmed'] is not True or value['end']['exit_status'] != 0)) or
                type(value['end']['exit_status']) is not int or
                not 0 <= value['end']['exit_status'] <= (4294967295 if value['process']['start_identity'].startswith('windows:') else 255) or
                not matches(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z', value['end']['exited_at'])):
            return False
        return datetime.fromisoformat(value['end']['exited_at'].replace('Z', '+00:00')).utcoffset().total_seconds() == 0
    except (ValueError, TypeError, KeyError, AttributeError): return False


def validate(q):
    try:
        action = q.get('action')
        effective = q.get('readback_action') if action == 'readback' else action
        expected = BASE | ({'readback_action'} if action == 'readback' else set())
        expected |= {'cwd'} if effective == 'stage' else {'stopped_proof'}
        birth = q['expected_watch_birth']
        if (set(q) != expected or type(q['schema_version']) is not int or q['schema_version'] != 1 or
                effective not in ACTIONS or action not in ACTIONS | {'readback'} or
                q['provider'] not in ('codex', 'claude') or
                type(q['expected_watch_pid']) is not int or not 1 <= q['expected_watch_pid'] <= 2147483647 or
                not isinstance(birth, list) or not birth or len(birth) > 8 or
                any(type(v) not in (int, str) or isinstance(v, str) and len(v) > 128 for v in birth) or
                not matches(r'[0-9a-f]{24}', q['account_id']) or
                not matches(r'host-[0-9a-f]{16}', q['host_id']) or
                any(not canonical_uuid(q[k]) for k in ('environment_id', 'native_id', 'request_id',
                    'expected_device_id', 'source_device_id', 'target_device_id')) or
                not snapshot_id(q['snapshot_id']) or
                not matches(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', q['registry_session_id']) or
                any(not matches(r'[0-9a-f]{64}', q[k]) for k in ('setup_sha256', 'manifest_sha256', 'request_sha256')) or
                type(q['source_generation']) is not int or not 0 <= q['source_generation'] < 2**63 - 1):
            raise ValueError()
        if effective == 'adopt_legacy':
            if q['source_generation'] != 0 or len({q['expected_device_id'], q['source_device_id'], q['target_device_id']}) != 1:
                raise ValueError()
        else:
            if q['source_generation'] == 0 or q['source_device_id'] == q['target_device_id']:
                raise ValueError()
            if q['expected_device_id'] != q['target_device_id' if effective == 'stage' else 'source_device_id']:
                raise ValueError()
        if effective == 'stage':
            if not isinstance(q['cwd'], str) or not Path(q['cwd']).is_absolute() or len(q['cwd']) > 4096 or '\x00' in q['cwd']:
                raise ValueError()
        elif not stopped(q['stopped_proof']): raise ValueError()
        return q
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_standalone_writer_request') from None


def operation(q):
    return q.get('readback_action', q['action'])


def binding(q):
    # Watch and client incarnations are transport admission, not durable intent.
    return {**{k: v for k, v in q.items() if k not in
               ('expected_watch_pid', 'expected_watch_birth', 'action', 'readback_action')}, 'action': operation(q)}


def response(q):
    return {**{k: q[k] for k in RESPONSE - {'device_id', 'generation', 'state'}},
            'device_id': q['expected_device_id'],
            'generation': q['source_generation'] if operation(q) == 'release' else q['source_generation'] + 1,
            'state': STATES[operation(q)]}


def validate_response(q, value):
    if isinstance(value, dict) and value.get('error') == 'native_return_conflict':
        expected = dict(schema_version=1, action='stage', request_id=q['request_id'],
                        request_sha256=q['request_sha256'], error='native_return_conflict', retryable=False)
        if (operation(q) != 'stage' or set(value) != set(expected) | {'acquired_receipt'} or
                any(type(value[k]) is not type(v) or value[k] != v for k, v in expected.items())):
            raise SyncError('writer_outcome_unknown', retryable=True)
        try:
            receipt = validate_handoff(q, value['acquired_receipt'])
            if receipt['state'] != 'acquired': raise SyncError('invalid_writer_response')
        except SyncError:
            raise SyncError('writer_outcome_unknown', retryable=True) from None
        return value
    if not isinstance(value, dict) or set(value) != RESPONSE or any(value[k] != v or type(value[k]) is not type(v) for k, v in response(q).items()):
        raise SyncError('writer_outcome_unknown', retryable=True)
    return value


def installed_host(state):
    from csl_sync_fs import WINDOWS, reparse, open_read
    value = read_private_json(state.root / 'standalone-host.json')
    try:
        if not value or set(value) != {'schema_version', 'host_home', 'host_binary'} or type(value['schema_version']) is not int or value['schema_version'] != 1:
            raise ValueError()
        home, binary = Path(value['host_home']), Path(value['host_binary'])
        if (not home.is_absolute() or not binary.is_absolute() or home.resolve() != home or binary.resolve() != binary or
                binary.name != ('vitral-host.exe' if WINDOWS else 'vitral-host') or not binary.is_relative_to(home)):
            raise ValueError()
        # Every component below the private state root must remain a regular
        # installed path, never a caller-provided symlink or reparse redirect.
        info = home.stat()
        if reparse(home) or not stat.S_ISDIR(info.st_mode): raise ValueError()
        if WINDOWS:
            from csl_sync_fs import is_private
            if not is_private(home) or not is_private(binary): raise ValueError()
        elif info.st_uid != os.getuid() or info.st_mode & 0o077: raise ValueError()
        current = home
        for part in binary.relative_to(home).parts:
            current = current / part
            if reparse(current): raise ValueError()
        with os.fdopen(open_read(binary), 'rb') as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode): raise ValueError()
            if not WINDOWS and (info.st_uid != os.getuid() or info.st_mode & 0o022 or not info.st_mode & 0o100):
                raise ValueError()
        return home, binary
    except (ValueError, TypeError, OSError):
        raise SyncError('standalone_host_binding_required') from None


def probe(state, q, *, observational=False):
    from csl_sync_mutation import read_wire
    home, binary = installed_host(state)
    env = dict(os.environ, VITRAL_TUNNEL_HOME=str(home))
    started = time.monotonic()
    try:
        if observational:
            # Memory-only bounded capture: never create a temporary file on the
            # zero-write eligibility path. Kill a producer that exceeds the cap.
            import io
            import threading
            from csl_sync_mutation import MAX_WIRE
            child = subprocess.Popen([str(binary), 'standalone-keeper-receipt', '--provider', q['provider'],
                                      '--native-id', q['native_id'], '--observe'], env=env, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, creationflags=NO_WINDOW)
            captured = []
            def consume():
                raw = child.stdout.read(MAX_WIRE + 1)
                captured.append(raw)
                if len(raw) > MAX_WIRE: child.kill()
            reader = threading.Thread(target=consume, daemon=True)
            reader.start()
            try:
                child.wait(timeout=7)
                reader.join(timeout=1)
                if reader.is_alive() or not captured: raise ValueError()
                value = read_wire(io.BytesIO(captured[0]))
            finally:
                if child.poll() is None: child.kill()
                child.wait()
                reader.join(timeout=1)
                if not reader.is_alive(): child.stdout.close()
        else:
            with tempfile.TemporaryFile() as output:
                child = subprocess.run([str(binary), 'standalone-keeper-receipt', '--provider', q['provider'],
                                        '--native-id', q['native_id']], env=env, stdin=subprocess.DEVNULL,
                                       stdout=output, stderr=subprocess.DEVNULL, timeout=7, creationflags=NO_WINDOW)
                output.seek(0)
                value = read_wire(output)
        def fail(reason, **values):
            # DIAGNOSTIC (Cold1217 only, never merged): which check failed, and the compared values.
            try:
                with open(state.root / 'probe-diagnostic.log', 'a', encoding='utf-8') as log:
                    log.write(json.dumps(dict(reason=reason, time=time.time(), ms=round((time.monotonic() - started) * 1000), **values), default=str) + '\n')
            except OSError:
                pass
            raise ValueError()
        expected_keys = {'schema_version', 'host_id', 'environment_id', 'collector', 'provider',
                         'native_id', 'keeper_session_id', 'process', 'end'}
        if child.returncode: fail('exit_code', code=child.returncode)
        if set(value) != expected_keys: fail('keys', got=sorted(value), want=sorted(expected_keys))
        if type(value['schema_version']) is not int or value['schema_version'] != 1: fail('schema', got=value['schema_version'])
        collector = value['collector']
        if (not isinstance(collector, dict) or set(collector) != {'account_id', 'device_id', 'setup_sha256'} or
                not isinstance(collector['setup_sha256'], str) or not matches(r'[0-9a-f]{64}', collector['setup_sha256'])):
            fail('collector_shape', keys=sorted(collector) if isinstance(collector, dict) else type(collector).__name__)
        if (collector['account_id'], collector['device_id']) != (q['account_id'], q['expected_device_id']):
            fail('collector_identity', got_device=collector['device_id'], want_device=q['expected_device_id'],
                 account_equal=collector['account_id'] == q['account_id'])
        for k in ('host_id', 'environment_id', 'provider', 'native_id'):
            if value[k] != q[k]: fail('field_' + k, got=value[k], want=q[k])
        got = {k: value[k] for k in ('keeper_session_id', 'process', 'end')}
        if got != q['stopped_proof']: fail('stopped_proof', got=got, want=q['stopped_proof'])
        try:
            with open(state.root / 'probe-diagnostic.log', 'a', encoding='utf-8') as log:
                log.write(json.dumps(dict(reason='ok', time=time.time(), ms=round((time.monotonic() - started) * 1000), observational=observational, action=q.get('action'))) + '\n')
        except OSError:
            pass
    except (ValueError, KeyError, OSError, subprocess.TimeoutExpired, SyncError) as error:
        if not isinstance(error, ValueError):
            try:
                with open(state.root / 'probe-diagnostic.log', 'a', encoding='utf-8') as log:
                    log.write(json.dumps(dict(reason='exception', ms=round((time.monotonic() - started) * 1000), error=type(error).__name__, code=getattr(error, 'code', None))) + '\n')
            except OSError:
                pass
        raise SyncError('resume_stop_proof_required') from None


def manifest_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                                     allow_nan=False).encode('ascii')).hexdigest()


def manifest_entry(q, manifest):
    try:
        if manifest_digest(manifest) != q['manifest_sha256'] or manifest['version'] != 3 or len(manifest['sessions']) != 1:
            raise ValueError()
        entry = manifest['sessions'][0]
        if entry['provider'] != q['provider'] or entry['id'] != q['native_id'] or 'codex_history' in entry:
            raise ValueError()
        return entry
    except (ValueError, KeyError, TypeError):
        raise SyncError('writer_package_mismatch') from None


def remote_row(registry, q, *, snapshot=True):
    row = registry.call('GET', '/sessions/' + q['registry_session_id'])
    if (row.get('id') != q['registry_session_id'] or row.get('provider') != q['provider'] or
            row.get('native_id') != q['native_id']):
        raise SyncError('writer_fenced')
    if snapshot and row.get('snapshot_id') != q['snapshot_id']:
        raise SyncError('writer_snapshot_changed')
    return row


def active_owner(row, device, generation, *, legacy=False):
    owner = row.get('writer', {})
    return (owner.get('device_id') == device and type(owner.get('generation')) is int and
            owner['generation'] == generation and owner.get('state') == ('legacy' if legacy else 'active'))


def source_manifest(state, registry, q):
    from csl_canonical import strict_json
    from csl_sync_providers import raw_files
    headers = {'X-Vitral-Session-Writer': str(q['source_generation'])} if q['source_generation'] else {}
    value = registry.call('GET', '/sessions/' + q['registry_session_id'] + '/package-manifest?' + urlencode({'snapshot_id': q['snapshot_id']}), headers=headers)
    try:
        if (set(value) != {'id', 'snapshot_id', 'manifest_json', 'server_time'} or
                value['id'] != q['registry_session_id'] or value['snapshot_id'] != q['snapshot_id'] or
                not isinstance(value['manifest_json'], str) or len(value['manifest_json'].encode('utf-8')) > 1024**2):
            raise ValueError()
        manifest = strict_json(value['manifest_json'])
        entry = manifest_entry(q, manifest)
        files = raw_files(q['provider'], q['native_id'])
        expected = {(v['file_key'], v['relative_path'], v['role'], v['bytes'], v['sha256']) for v in entry['files']}
        actual = {(v['file_key'], v['relative_path'], v['role'], v['size'], v['sha256']) for v in files}
        local = state.session(q['provider'], q['native_id'])
        if (not files or len(expected) != len(files) or expected != actual or
                any(v['size'] != v['complete_length'] for v in files) or
                local.get('status') != 'synced' or local.get('snapshot_id') != q['snapshot_id']):
            raise SyncError('writer_snapshot_changed')
        return manifest
    except (ValueError, KeyError, TypeError, UnicodeError):
        raise SyncError('writer_package_mismatch') from None


def handoff_body(q):
    return dict(request_id=q['request_id'], request_sha256=q['request_sha256'],
                expected_snapshot_id=q['snapshot_id'], source_generation=q['source_generation'],
                source_device_id=q['source_device_id'], target_device_id=q['target_device_id'])


def handoff(registry, q, verb=None):
    path = '/sessions/' + q['registry_session_id'] + '/writer/handoff/'
    if verb:
        options = ({'headers': {'X-Vitral-Session-Writer': str(q['source_generation'])}}
                   if verb == 'release' else {})
        value = registry.call('POST', path + verb, body=handoff_body(q), key=q['request_id'], **options)
    else:
        value = registry.call('GET', path + q['request_id'] + '?request_sha256=' + q['request_sha256'])
    return validate_handoff(q, value)


def validate_handoff(q, value):
    expected = {k: q[k] for k in ('request_id', 'request_sha256', 'source_device_id', 'target_device_id', 'source_generation')}
    expected.update(recording_id=q['registry_session_id'], snapshot_id=q['snapshot_id'], target_generation=q['source_generation'] + 1)
    if (not isinstance(value, dict) or set(value) != set(expected) | {'state'} or
            any(value[k] != v or type(value[k]) is not type(v) for k, v in expected.items()) or
            not isinstance(value['state'], str) or value['state'] not in ('released', 'acquired')):
        raise SyncError('invalid_writer_response')
    return value


def record_writer(state, q, phase, generation, **extra):
    from csl_sync_writer import profile_binding, save_fence, writer_incarnation
    local = state.session(q['provider'], q['native_id'])
    local['writer'] = dict(endpoint=state.get('settings', {})['endpoint'], registry_id=q['registry_session_id'],
        snapshot_id=q['snapshot_id'], account_id=q['account_id'], device_id=q['expected_device_id'],
        request_id=q['request_id'], standalone_request=q['request_sha256'], generation=generation,
        state=phase, **extra)
    state.save_session(q['provider'], q['native_id'], local)
    save_fence(q['provider'], q['native_id'], phase, profile_binding(state),
               writer=writer_incarnation(local['writer']) if phase == 'active' else None)


def verify_local_owner(state, q, *, completed=False):
    from csl_sync_writer import check_fence, writer_incarnation
    fence = check_fence(state, q['provider'], q['native_id'])
    record = state.session(q['provider'], q['native_id']).get('writer', {})
    if not fence or record.get('request_id') != q['request_id'] or record.get('standalone_request') != q['request_sha256']:
        raise SyncError('writer_fenced')
    if completed:
        phase = 'released' if operation(q) == 'release' else 'active'
        if fence['state'] != phase or record.get('state') != phase or record.get('generation') != response(q)['generation']:
            raise SyncError('writer_fenced')
        if phase == 'active' and fence.get('writer') != writer_incarnation(record): raise SyncError('writer_fenced')
    return record


def return_failure(state, q):
    """Expose held authority only after exact durable conflict/fence validation."""
    from csl_standalone_return import load
    from csl_sync_writer import check_fence
    try:
        if operation(q) != 'stage': raise ValueError()
        value = load(state, q)
        if value is None or value['conflict'] is not True: raise ValueError()
        receipt = validate_handoff(q, value['acquired'])
        if receipt['state'] != 'acquired': raise ValueError()
        local = verify_local_owner(state, q)
        journal = read_private_json(state.root / 'standalone-writer' / (q['request_id'] + '-stage.json'))
        if journal != {'binding': binding(q), 'state': 'pending'}: raise ValueError()
        fence = check_fence(state, q['provider'], q['native_id'])
        if (fence['state'] != 'pending' or local.get('state') != 'pending' or
                type(local.get('generation')) is not int or local['generation'] != q['source_generation'] + 1 or
                local.get('return_conflict') is not True or local.get('registry_acquired') != receipt):
            raise ValueError()
        return validate_response(q, dict(schema_version=1, action='stage', request_id=q['request_id'],
            request_sha256=q['request_sha256'], error='native_return_conflict', retryable=False,
            acquired_receipt=receipt))
    except (SyncError, ValueError, KeyError, TypeError):
        raise SyncError('writer_outcome_unknown', retryable=True) from None


def verify_completed(state, registry, q):
    verify_local_owner(state, q, completed=True)
    if operation(q) == 'release':
        handoff(registry, q)  # acquired is also proof that the source remains released.
    else:
        row = remote_row(registry, q, snapshot=False)
        if not active_owner(row, q['expected_device_id'], response(q)['generation']):
            raise SyncError('writer_fenced')
        if operation(q) == 'stage' and handoff(registry, q)['state'] != 'acquired':
            raise SyncError('writer_fenced')
    return response(q)


def publish_writer_location(state, registry, provider, native_id):
    """Publish an acquired writer's durable stage placement under its native lock."""
    import sqlite3
    from csl_sync_fs import flush_directory

    local = state.session(provider, native_id)
    writer = local.get('writer', {})
    request_id = writer.get('request_id')
    digest = writer.get('standalone_request')
    generation = writer.get('generation')
    if (writer.get('state') != 'active' or not canonical_uuid(request_id) or
            not matches(r'[0-9a-f]{64}', digest) or type(generation) is not int or generation < 2):
        return
    published = {'request_id': request_id, 'request_sha256': digest}
    if local.get('writer_location_published') == published:
        return
    stage_path = state.root / 'standalone-writer' / (request_id + '-stage.json')
    try:
        stage = read_private_json(stage_path)
        if not stage or set(stage) != {'binding', 'state'} or stage['state'] != 'complete':
            return
        intent = stage['binding']
        if not isinstance(intent, dict) or set(intent) != (BASE - {'expected_watch_pid', 'expected_watch_birth'}) | {'cwd'}:
            return
        if (type(intent['schema_version']) is not int or intent['schema_version'] != 1 or
                intent['action'] != 'stage' or intent['provider'] != provider or intent['native_id'] != native_id or
                intent['request_id'] != request_id or intent['request_sha256'] != digest or
                intent['account_id'] != writer.get('account_id') or intent['registry_session_id'] != writer.get('registry_id') or
                intent['expected_device_id'] != intent['target_device_id'] or
                intent['target_device_id'] != writer.get('device_id') or
                writer.get('device_id') != state.get('device_id') or
                writer.get('endpoint') != state.get('settings', {}).get('endpoint') or
                type(intent['source_generation']) is not int or intent['source_generation'] + 1 != generation):
            return
        verify_local_owner(state, intent, completed=True)
        cwd = intent['cwd']
        if (not isinstance(cwd, str) or not Path(cwd).is_absolute() or
                len(cwd.encode('utf-8')) > 4096 or any(mark in cwd for mark in '\0\r\n')):
            return
        identifier = intent['registry_session_id']
        if not matches(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', identifier):
            return
        flush_directory(stage_path.parent)
        receipt = registry.call('POST', '/sessions/' + identifier + '/writer/location',
            body={**published, 'cwd': cwd}, headers={'X-Vitral-Session-Writer': str(generation)})
        if (receipt != dict(cwd=cwd, device_id=intent['target_device_id'], generation=generation) or
                type(receipt.get('generation')) is not int):
            return
        local['writer_location_published'] = published
        state.save_session(provider, native_id, local)
    except (SyncError, OSError, UnicodeError, sqlite3.Error):
        # An unavailable projection must not change the stage or sync outcome.
        # The first successful later sync of this writer can retry the exact intent.
        return


def recover_local_publication(state, q):
    """Finish only the local row-to-fence write belonging to this durable intent.

    The native lock excludes another local writer. A conflicting active
    incarnation is never replaced, even when an old operation journal exists.
    """
    from csl_sync_writer import check_fence, profile_binding, save_fence, writer_incarnation
    record = state.session(q['provider'], q['native_id']).get('writer', {})
    fence = check_fence(state, q['provider'], q['native_id'])
    if (record.get('request_id') != q['request_id'] or record.get('standalone_request') != q['request_sha256'] or
            record.get('registry_id') != q['registry_session_id'] or record.get('account_id') != q['account_id'] or
            record.get('device_id') != q['expected_device_id'] or
            record.get('endpoint') != state.get('settings', {}).get('endpoint')):
        raise SyncError('writer_fenced')
    phase = record.get('state')
    if phase not in ('pending', 'publishing', 'active', 'releasing', 'released'):
        raise SyncError('writer_fenced')
    if fence and fence.get('writer') and fence['writer'] != writer_incarnation(record):
        raise SyncError('writer_fenced')
    save_fence(q['provider'], q['native_id'], phase, profile_binding(state),
               writer=writer_incarnation(record) if phase == 'active' else None)
    return record


def execute(state, q):
    from csl_sync_auth import Tokens
    from csl_sync_http import Registry, HTTP
    from csl_sync_writer import NATIVE_LOCK_WAIT, Writer, native_lock, check_fence
    settings = state.get('settings', {})
    if not settings.get('enabled'): raise SyncError('sign_in_required')
    http = HTTP(timeout=7, attempts=1)
    registry = Registry(settings['endpoint'], Tokens(state.root, settings, http=http, allow_inflight_replay=False), http=http)
    if Writer(state, registry).attest(q['expected_device_id']) != q['account_id']:
        raise SyncError('writer_device_required')
    with native_lock(q['provider'], q['native_id'], wait=NATIVE_LOCK_WAIT):
        path = state.root / 'standalone-writer' / (q['request_id'] + '-' + operation(q) + '.json')
        intent = binding(q)
        previous = read_private_json(path)
        if previous and (set(previous) != {'binding', 'state'} or previous['binding'] != intent or previous['state'] not in ('pending', 'complete')):
            raise SyncError('writer_request_conflict')
        if previous and previous['state'] == 'complete':
            result = verify_completed(state, registry, q)
            if q['action'] == 'stage':
                publish_writer_location(state, registry, q['provider'], q['native_id'])
            return result
        if q['action'] == 'readback':
            if operation(q) == 'stage' and previous:
                from csl_standalone_return import load
                returning = load(state, q)
                if returning and returning['conflict']:
                    # Observational readback never repairs SQLite or the fence.
                    # Only an explicit stage retry may complete a partial closure.
                    return_failure(state, q)
                    raise SyncError('native_return_conflict', retryable=False)
            raise SyncError('writer_outcome_unknown', retryable=True)
        fence = check_fence(state, q['provider'], q['native_id'])
        local = state.session(q['provider'], q['native_id']).get('writer', {})
        admitted = previous and local.get('request_id') == q['request_id'] and local.get('standalone_request') == q['request_sha256']
        if admitted:
            local = recover_local_publication(state, q)
            verify_local_owner(state, q)
            terminal = 'released' if operation(q) == 'release' else 'active'
            if local.get('state') == terminal and local.get('generation') == response(q)['generation']:
                # The process may have died after publishing the final native
                # fence but before committing the completion journal. Verify
                # current ownership without requiring the old snapshot: the
                # watcher can already have uploaded a newer one at this point.
                result = verify_completed(state, registry, q)
                private_json(path, {'binding': intent, 'state': 'complete'}, durable=True)
                if q['action'] == 'stage':
                    publish_writer_location(state, registry, q['provider'], q['native_id'])
                return result
        elif fence and fence['state'] != 'active' and not (operation(q) == 'stage' and fence['state'] == 'released'):
            raise SyncError('writer_fenced')
        if operation(q) == 'stage':
            stage(state, registry, q, path, intent, admitted)
        else:
            probe(state, q)
            if not admitted:
                row = remote_row(registry, q)
                if not active_owner(row, q['source_device_id'], q['source_generation'], legacy=operation(q) == 'adopt_legacy'):
                    raise SyncError('writer_fenced')
                if row.get('sync', {}).get('complete') is not True: raise SyncError('source_incomplete')
                manifest = source_manifest(state, registry, q)
                if operation(q) == 'release':
                    from csl_standalone_return import capture
                    capture(state, q, manifest)
                # Intent precedes local fence, which precedes every remote effect.
                private_json(path, {'binding': intent, 'state': 'pending'}, durable=True)
            if operation(q) == 'adopt_legacy':
                record_writer(state, q, 'pending', 0)
                result = registry.call('POST', '/sessions/' + q['registry_session_id'] + '/writer/acquire',
                    body=dict(request_id=q['request_id'], expected_snapshot_id=q['snapshot_id'], expected_generation=0), key=q['request_id'])
                if not active_owner({'writer': result}, q['expected_device_id'], 1): raise SyncError('invalid_writer_response')
                row = remote_row(registry, q, snapshot=False)
                if not active_owner(row, q['expected_device_id'], 1): raise SyncError('writer_fenced')
                record_writer(state, q, 'active', 1)
            else:
                record_writer(state, q, 'releasing', q['source_generation'])
                try: receipt = handoff(registry, q)
                except SyncError as error:
                    if error.status != 404: raise
                    receipt = handoff(registry, q, 'release')
                record_writer(state, q, 'released', q['source_generation'], moved_to=q['target_device_id'])
        private_json(path, {'binding': intent, 'state': 'complete'}, durable=True)
        result = verify_completed(state, registry, q)
        if q['action'] == 'stage':
            publish_writer_location(state, registry, q['provider'], q['native_id'])
        return result


def stage(state, registry, q, journal, intent, previous):
    import zipfile
    import csl_claude
    from csl_provider_bundle import validate as validate_package
    from csl_resume import safe_destination, same_bytes, verify_native_content
    from csl_sync_providers import provider_home, _resolve, ProviderError
    from csl_sync_writer import Writer
    from csl_transfer import publish_session_file
    from csl_sync_fs import flush_directory
    import csl_standalone_return as returns
    cwd = Path(q['cwd'])
    if not cwd.is_dir(): raise SyncError('native_cwd_missing')
    refile = read_private_json(refile_path(state, q))
    if refile:
        # A retry after a crash mid-refile: the return publish was verified and
        # done before the intent was written. Finish the refile and the stage.
        finish_refile(refile)
        return finish_stage(state, registry, q)
    returning = returns.load(state, q)
    if returning and returning['conflict']:
        returns.held(state, q, returning)
    receipt = handoff(registry, q)
    if not previous and receipt['state'] != 'released': raise SyncError('writer_fenced')
    if returning and receipt['state'] == 'acquired':
        # A lost acquire ACK is an effect, even before the first package read.
        returns.acquired(state, q, returning, receipt)
    row = remote_row(registry, q)
    if receipt['state'] == 'acquired' and not active_owner(row, q['target_device_id'], q['source_generation'] + 1):
        raise SyncError('writer_fenced')
    # Only a completed local release with a frozen unchanged checkpoint can
    # admit an existing target. Acquisition alone never proves ancestry.
    if not previous:
        try:
            _, existing = _resolve(q['provider'], q['native_id'], None)
        except ProviderError as error:
            if error.code != 'session_not_found': raise
        else:
            if existing.exists(): returning = returns.prepare(state, registry, q, existing)
        private_json(journal, {'binding': intent, 'state': 'pending'}, durable=True)
    if returning:
        probe(state, returns.stopped_receipt_binding(returning['retired']['binding'], q))
        if returning['plan'] is None and returns.current_inventory(state, q, returning) != returning['retired']['files']:
            if returning['acquired'] is not None: returns.conflict(state, q, returning)
            raise SyncError('native_destination_conflict')
    record_writer(state, q, 'pending', q['source_generation'] + 1)
    # Acquisition precedes scoped package access. Lost ACK recovery reads the
    # same sealed request; no package or native file is admitted on uncertainty.
    if receipt['state'] != 'acquired': receipt = handoff(registry, q, 'acquire')
    if receipt['state'] != 'acquired': raise SyncError('invalid_writer_response')
    if returning:
        returns.acquired(state, q, returning, receipt)
        record_writer(state, q, 'pending', q['source_generation'] + 1, registry_acquired=receipt)
    if not active_owner(remote_row(registry, q), q['target_device_id'], q['source_generation'] + 1):
        raise SyncError('writer_fenced')
    with tempfile.TemporaryDirectory(prefix='standalone-', dir=state.root) as directory:
        directory = Path(directory)
        package = directory / 'registry.zip'
        with package.open('xb') as output:
            os.chmod(package, 0o600)
            registry.download('/sessions/' + q['registry_session_id'] + '/package?' + urlencode(
                {k: q[k] for k in ('snapshot_id', 'request_id', 'request_sha256')}), output, 4 * 1024**3,
                headers={'X-Vitral-Session-Writer': str(q['source_generation'] + 1)})
        try:
            with zipfile.ZipFile(package) as archive:
                manifest = validate_package(archive)
                entry = manifest_entry(q, manifest)
                try: _, target = _resolve(q['provider'], q['native_id'], None)
                except ProviderError as error:
                    if error.code != 'session_not_found': raise
                    if q['provider'] == 'claude': target = csl_claude.target_path(q['native_id'], cwd)
                    else:
                        stamp = datetime.fromisoformat(manifest['created_at'].replace('Z', '+00:00'))
                        if stamp.tzinfo is None: raise SyncError('invalid_native_timestamp')
                        stamp = stamp.astimezone(timezone.utc).strftime('%Y-%m-%dT%H-%M-%S')
                        target = provider_home('codex') / 'sessions' / stamp[:4] / stamp[5:7] / stamp[8:10] / ('rollout-' + stamp + '-' + q['native_id'] + '.jsonl')
                # A target already present before this operation could be live;
                # no overwrite/adoption without its own durable staged intent.
                if returning:
                    target = Path(returning['target'])
                if target.exists() and not previous and not returning: raise SyncError('native_destination_conflict')
                companion = target.with_suffix('') if q['provider'] == 'claude' else target.parent / q['native_id']
                plans = []
                for i, item in enumerate(entry['files']):
                    primary = item['file'] == entry['primary']
                    destination = target if primary else companion / item['relative_path'].removeprefix('session/')
                    safe_destination(destination, provider_home(q['provider']))
                    local = directory / str(i)
                    with archive.open(item['file']) as source, local.open('xb') as output:
                        os.chmod(local, 0o600)
                        while chunk := source.read(1024**2): output.write(chunk)
                    if primary: verify_native_content(local, q['provider'], q['native_id'])
                    if not returning and destination.exists() and not same_bytes(destination, item['sha256']): raise SyncError('native_destination_conflict')
                    plans.append((primary, local, destination, item['sha256']))
                if returning: returns.validate_plan(state, q, returning, entry, plans)
        except (ValueError, zipfile.BadZipFile, KeyError):
            if returning: returns.conflict(state, q, returning)
            raise SyncError('writer_package_mismatch') from None
        except SyncError as error:
            if returning and error.code in ('writer_package_mismatch', 'invalid_native_primary_content', 'native_destination_conflict'):
                returns.conflict(state, q, returning)
            raise
        if returning and not active_owner(remote_row(registry, q), q['target_device_id'], q['source_generation'] + 1):
            raise SyncError('writer_fenced')
        record_writer(state, q, 'publishing', q['source_generation'] + 1)
        if returning:
            try:
                returns.publish(state, q, returning, plans)
            except SyncError as error:
                if error.code == 'native_destination_conflict':
                    returns.conflict(state, q, returning)
                raise
            if q['provider'] == 'claude':
                digest = next(d for primary, _, _, d in plans if primary)
                refile_returning_claude(state, q, target, cwd, digest)
        else:
            for _, local, destination, digest in sorted(plans):
                safe_destination(destination, provider_home(q['provider']))
                if not destination.exists(): publish_session_file(local, destination)
                if not same_bytes(destination, digest): raise SyncError('native_destination_conflict')
                flush_directory(destination.parent)
        finish_stage(state, registry, q)


def finish_stage(state, registry, q):
    from csl_sync_writer import Writer
    Writer(state, registry).published(q['provider'], q['native_id'])
    state.select(q['provider'], q['native_id'], True)
    record_staged(state, q['provider'], q['native_id'], q['snapshot_id'])
    try: refile_path(state, q).unlink()
    except FileNotFoundError: pass


def refile_path(state, q):
    return state.root / 'standalone-writer' / (q['request_id'] + '-refile.json')


def refile_returning_claude(state, q, target, cwd, digest):
    """F14: a returning Claude conversation is updated where this machine already
    held it, but the Host may start it in another folder (the moved workspace).
    Claude finds a transcript only under its start folder's project key, so the
    updated transcript (and its companion directory) is published there and the
    old one is kept, renamed out of Claude's lookup. Never deletes a turn.

    A durable intent is written before the first step; a stage retry that finds
    it finishes these steps instead of re-verifying the return publish, which
    the refile itself changes (cl-verify, #432)."""
    import csl_claude
    target, wanted = Path(target), csl_claude.target_path(q['native_id'], cwd)
    if os.path.normcase(str(wanted)) == os.path.normcase(str(target)):
        return
    intent = {'target': str(target), 'wanted': str(wanted), 'digest': digest,
              'stamp': datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}
    private_json(refile_path(state, q), intent, durable=True)
    finish_refile(intent)


def finish_refile(intent):
    import shutil
    from csl_resume import safe_destination, same_bytes
    from csl_sync_fs import flush_directory
    from csl_sync_providers import provider_home
    from csl_transfer import publish_session_file
    root = provider_home('claude')
    target, wanted, digest = Path(intent['target']), Path(intent['wanted']), intent['digest']
    retired = target.with_name(target.name + '.returned-' + intent['stamp'])
    old_companion, new_companion = target.with_suffix(''), wanted.with_suffix('')
    retired_companion = old_companion.with_name(old_companion.name + '.returned-' + intent['stamp'])
    safe_destination(wanted, root)
    safe_destination(new_companion, root)
    # Companion first, atomically: a partial copy is never left under the new key.
    source_companion = old_companion if old_companion.is_dir() else retired_companion
    if source_companion.is_dir() and not new_companion.exists():
        new_companion.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tempfile.TemporaryDirectory(prefix='.csl-refile-', dir=new_companion.parent) as directory:
            copy = Path(directory) / 'companion'
            shutil.copytree(source_companion, copy, symlinks=True)
            os.rename(copy, new_companion)
    source = target if target.exists() else retired
    if wanted.exists():
        if not same_bytes(wanted, digest): raise SyncError('native_destination_conflict')
    else:
        if source.is_symlink() or not source.is_file() or not same_bytes(source, digest):
            raise SyncError('native_destination_conflict')
        publish_session_file(source, wanted)
        if not same_bytes(wanted, digest): raise SyncError('native_destination_conflict')
    flush_directory(wanted.parent)
    if target.exists():
        os.replace(target, retired)
    if old_companion.is_dir():
        os.replace(old_companion, retired_companion)
    flush_directory(target.parent)


def record_staged(state, provider, native_id, snapshot_id):
    """The staged bytes are the Registry snapshot the Host will verify.

    Record their exact inventory so a sync pass before the provider writes
    does not upload them again as a new snapshot. Best effort: without the
    record the next pass uploads as before.
    """
    from csl_sync_providers import ProviderError, raw_files
    try:
        files = {f['file_key']: f['sha256'] for f in raw_files(provider, native_id)}
    except (ProviderError, OSError):
        return
    current = state.session(provider, native_id)
    current['staged'] = {'snapshot_id': snapshot_id, 'files': files, 'at': time.time()}
    state.save_session(provider, native_id, current)
