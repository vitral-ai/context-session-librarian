"""Advisory target eligibility; never acquire, prepare or persist an intent."""
from copy import deepcopy
from contextlib import closing, nullcontext
import hashlib
import json
import os
from pathlib import Path
import stat
import time

import csl_standalone_writer as writer
from csl_sync_state import SyncError

MACHINE = {'host_id', 'environment_id', 'device_id', 'setup_sha256', 'writer_generation'}
RECORDING = {'registry_session_id', 'snapshot_id', 'package_manifest_sha256'}


def validate(value):
    try:
        if (not isinstance(value, dict) or set(value) != {'schema_version', 'action', 'intent',
                'request_sha256', 'nonce', 'expires_at'} or type(value['schema_version']) is not int or
                value['schema_version'] != 1 or value['action'] != 'target-probe' or
                not writer.canonical_uuid(value['nonce']) or type(value['expires_at']) is not int or
                not writer.matches(r'[0-9a-f]{64}', value['request_sha256'])):
            raise ValueError()
        q = value['intent']
        fields = {'schema_version', 'request_id', 'owner', 'provider', 'native_id', 'recording', 'source', 'target'}
        if (set(q) not in (fields, fields | {'workspace'}) or type(q['schema_version']) is not int or
                q['schema_version'] != 1 or not writer.canonical_uuid(q['request_id']) or
                not writer.canonical_uuid(q['native_id']) or q['provider'] not in ('codex', 'claude') or
                not writer.matches(r'[0-9a-f]{24}', q['owner'])):
            raise ValueError()
        for name in ('source', 'target'):
            machine = q[name]
            if (set(machine) != MACHINE | ({'keeper_session_id', 'process'} if name == 'source' else set()) or
                    not writer.matches(r'host-[0-9a-f]{16}', machine['host_id']) or
                    any(not writer.canonical_uuid(machine[k]) for k in ('device_id', 'environment_id')) or
                    not writer.matches(r'[0-9a-f]{64}', machine['setup_sha256']) or
                    type(machine['writer_generation']) is not int or
                    not 0 < machine['writer_generation'] < 2**53):
                raise ValueError()
        src, dst = q['source'], q['target']
        if (any(src[k] == dst[k] for k in ('device_id', 'host_id', 'environment_id')) or
                dst['writer_generation'] != src['writer_generation'] + 1 or
                not writer.stopped({k: src[k] for k in ('keeper_session_id', 'process')} |
                    {'end': {'exited_at': '2026-01-01T00:00:00Z', 'exit_status': 0}})):
            raise ValueError()
        recording = q['recording']
        if (set(recording) != RECORDING or not writer.snapshot_id(recording['snapshot_id']) or
                not writer.matches(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', recording['registry_session_id']) or
                not writer.matches(r'[0-9a-f]{64}', recording['package_manifest_sha256'])):
            raise ValueError()
        if 'workspace' in q:
            workspace = q['workspace']
            if (set(workspace) != {'generation', 'manifest_id'} or type(workspace['generation']) is not int or
                    not 0 <= workspace['generation'] < 2**53 or
                    not writer.matches(r'[0-9a-f]{64}', workspace['manifest_id'])):
                raise ValueError()
        if writer.manifest_digest(q) != value['request_sha256']:
            raise ValueError()
        if len(json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False,
                          separators=(',', ':')).encode('ascii')) > 8192:
            raise ValueError()
        return deepcopy(value)
    except (ValueError, KeyError, TypeError, AttributeError):
        raise SyncError('invalid_standalone_probe_request') from None


def flat(q, identity):
    """Reuse retirement validation without inventing a stage or destination cwd."""
    intent, target = q['intent'], q['intent']['target']
    return dict(schema_version=1, action='target-probe', account_id=intent['owner'],
        expected_device_id=target['device_id'], host_id=target['host_id'],
        environment_id=target['environment_id'], setup_sha256=target['setup_sha256'],
        provider=intent['provider'], native_id=intent['native_id'],
        registry_session_id=intent['recording']['registry_session_id'],
        snapshot_id=intent['recording']['snapshot_id'], manifest_sha256=intent['recording']['package_manifest_sha256'],
        request_id=intent['request_id'], request_sha256=q['request_sha256'],
        source_generation=intent['source']['writer_generation'],
        source_device_id=intent['source']['device_id'], target_device_id=target['device_id'],
        expected_watch_pid=identity['pid'], expected_watch_birth=identity['birth'])


def eligibility(state, registry, q):
    from csl_sync_providers import _resolve, provider_home, ProviderError
    from csl_sync_writer import check_fence
    from csl_standalone_return import inspect_retirement
    from csl_resume import safe_destination
    try:
        _, target = _resolve(q['provider'], q['native_id'], None)
    except ProviderError as error:
        if error.code == 'session_not_found':
            # Enumeration alone cannot prove absence when the provider tree is
            # unavailable. Do not turn permissions/identity uncertainty into yes.
            root = provider_home(q['provider'])
            if not root.is_dir(): raise SyncError('observation_unverified', retryable=True)
            fence = check_fence(state, q['provider'], q['native_id'])
            if fence or state.session(q['provider'], q['native_id']).get('writer'):
                return 'local_conflict', None
            return 'eligible_fresh', None
        if error.code in ('ambiguous_native_id', 'symlink_source', 'unsafe_source'):
            return 'local_conflict', None
        raise SyncError('observation_unverified', retryable=True) from None
    safe_destination(target, provider_home(q['provider']))
    result = inspect_retirement(state, registry, q, target, observational=True)
    return 'eligible_return', writer.manifest_digest(result['retired'])


def missing_lock(root, lock):
    """Prove absence without following a dangling/redirected ancestor."""
    from csl_sync_fs import reparse
    for path in (root, lock.parent, lock):
        try:
            info = path.lstat()
        except FileNotFoundError:
            if path == root: raise
            return True
        if reparse(path) or (path != lock and not stat.S_ISDIR(info.st_mode)):
            raise SyncError('observation_unverified', retryable=True)
    return False


def fresh_without_lock(state, q):
    """Error-propagating enumeration; never inspect retirement without a lock."""
    from csl_sync_providers import provider_home, _resolve, ProviderError
    from csl_sync_fs import reparse
    from csl_sync_writer import check_fence
    root = provider_home(q['provider'])
    roots = [root/'projects'] if q['provider'] == 'claude' else [root/'sessions', root/'archived_sessions']
    pending, count = [], 0
    for path in roots:
        try: info = path.lstat()
        except FileNotFoundError: continue
        if reparse(path) or not stat.S_ISDIR(info.st_mode):
            raise SyncError('observation_unverified', retryable=True)
        pending.append(path)
    while pending:
        directory = pending.pop()
        # scandir raises traversal failures rather than hiding them like glob.
        with os.scandir(directory) as entries:
            for entry in entries:
                count += 1
                if count > 100000: raise SyncError('observation_unverified', retryable=True)
                path = Path(entry.path)
                info = entry.stat(follow_symlinks=False)
                if reparse(path): raise SyncError('observation_unverified', retryable=True)
                if stat.S_ISDIR(info.st_mode): pending.append(path)
                elif not stat.S_ISREG(info.st_mode):
                    raise SyncError('observation_unverified', retryable=True)
    try:
        _resolve(q['provider'], q['native_id'], None)
    except ProviderError as error:
        if error.code != 'session_not_found': raise
    else:
        return False
    return not check_fence(state, q['provider'], q['native_id']) and not state.session(q['provider'], q['native_id']).get('writer')


def observe(root, value):
    from csl_sync_observe import ObservedState, ObservedTokens, existing_lock, watcher, current_watcher
    from csl_sync_http import HTTP, Registry
    from csl_sync_writer import Writer
    from csl_sync_providers import provider_home, ProviderError
    q = validate(value)
    answer = {k: q[k] for k in ('schema_version', 'request_sha256', 'nonce', 'expires_at')}
    answer.update(request_id=q['intent']['request_id'], status='unverified')
    if q['expires_at'] <= time.time(): return answer
    try:
        with closing(ObservedState(root)) as state:
            identity = watcher(state)
            request = flat(q, identity)
            settings = state.get('settings', {})
            if not settings.get('enabled'): return answer
            # Exact Host transport owns enrollment verification; this local
            # identity-bound overlay must still match its target Host/environment.
            if state.get('host_binding') != dict(account_id=request['account_id'],
                    device_id=request['expected_device_id'], binding={k: request[k] for k in ('host_id', 'environment_id')}):
                return answer
            registry = Registry(settings['endpoint'], ObservedTokens(state.root), http=HTTP(timeout=7, attempts=1))
            if Writer(state, registry).attest(request['expected_device_id']) != request['account_id']:
                return answer
            key = hashlib.sha256(request['native_id'].encode()).hexdigest()
            native = provider_home(request['provider'])
            lock = native / '.csl-writers' / (key + '.lock')
            missing = missing_lock(native, lock)
            with nullcontext() if missing else existing_lock(lock):
                try:
                    if missing:
                        if not fresh_without_lock(state, request): return answer
                        status, proof = 'eligible_fresh', None
                    else:
                        status, proof = eligibility(state, registry, request)
                except SyncError as error:
                    if error.code not in ('native_destination_conflict', 'writer_fenced', 'invalid_writer_fence'):
                        raise
                    status, proof = 'local_conflict', None
                if missing:
                    # An advisory fresh-path observation reserves nothing. It
                    # may not inspect a return without its existing lock, and
                    # any concurrently appearing lock makes this uncertain.
                    if status != 'eligible_fresh': return answer
                    if not missing_lock(native, lock) or not fresh_without_lock(state, request):
                        return answer
                current_watcher(state.root, identity)
                if q['expires_at'] <= time.time(): return answer
                answer['status'] = status
                if proof is not None: answer['retirement_proof_sha256'] = proof
                return answer
    except (SyncError, OSError, KeyError, TypeError, ProviderError):
        return answer
