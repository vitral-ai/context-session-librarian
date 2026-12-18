"""Closed source checkpoint binding for stopped, unacquired cancellation."""
from copy import deepcopy
import json
import re
from urllib.parse import urlencode

from csl_sync_state import SyncError, private_json, read_private_json
from csl_sync_fs import observational_reads, flush_directory
import csl_standalone_writer as writer

PROVIDER_BUSY_RECOVERY_V1 = True
PROVIDER_BUSY_RECONCILE_ONLY_V1 = True
RECONCILE_ONLY = 'vitral.reconcile_only.v1'

INTENT = {'schema_version', 'recovery_id', 'owner', 'recording_id', 'native_id', 'snapshot_id',
          'request_id', 'request_sha256', 'source_device_id', 'target_device_id',
          'source_generation', 'target_generation'}
PINNED = {'workspace_manifest_id', 'workspace_generation'}
BUSY = 'target_provider_busy_v1'
EVIDENCE = {'source_stopped_proof_sha256', 'target_terminal_evidence_sha256'}


def validate_intent(value):
    try:
        if not isinstance(value, dict):
            raise ValueError()
        # Absence is a positive assertion bound into cancel_sha256. Neither a
        # missing pair nor generation zero establishes an absent workspace.
        if set(value) == INTENT | PINNED:
            if (not writer.matches(r'[0-9a-f]{64}', value['workspace_manifest_id']) or
                    type(value['workspace_generation']) is not int or
                    not 0 <= value['workspace_generation'] < 2**53):
                raise ValueError()
        elif set(value) != INTENT | {'workspace_absent'} or value['workspace_absent'] is not True:
            raise ValueError()
        if (type(value['schema_version']) is not int or value['schema_version'] != 1 or
                not writer.matches(r'[0-9a-f]{24}', value['owner']) or
                not writer.matches(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', value['recording_id']) or
                not writer.snapshot_id(value['snapshot_id']) or
                any(not writer.canonical_uuid(value[k]) for k in
                    ('recovery_id', 'request_id', 'native_id', 'source_device_id', 'target_device_id')) or
                value['recovery_id'] == value['request_id'] or
                value['source_device_id'] == value['target_device_id'] or
                not writer.matches(r'[0-9a-f]{64}', value['request_sha256']) or
                any(type(value[k]) is not int for k in
                    ('source_generation', 'target_generation')) or
                not 0 < value['source_generation'] < 2**53 - 2 or
                value['target_generation'] != value['source_generation'] + 1):
            raise ValueError()
        return deepcopy(value)
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_standalone_cancel_request') from None


def validate(value):
    """Readback intentionally has neither watcher arguments nor effect authority."""
    try:
        action = value['action']
        fields = {'schema_version', 'action', 'intent'}
        if action == 'cancel':
            fields |= {'authorization', 'source_stopped_proof', 'expected_watch_pid', 'expected_watch_birth'}
        elif action != 'cancel-readback':
            raise ValueError()
        if (set(value) != fields or type(value['schema_version']) is not int or value['schema_version'] != 1):
            raise ValueError()
        intent = validate_intent(value['intent'])
        if action == 'cancel':
            # The token remains opaque. Registry owns signature/claim validation;
            # no locally decoded token can authorize a fence transition.
            token = value['authorization']
            birth = value['expected_watch_birth']
            if (not isinstance(token, str) or len(token) > 16 * 1024 or
                    re.fullmatch(r'[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+', token) is None or
                    type(value['expected_watch_pid']) is not int or
                    not 1 <= value['expected_watch_pid'] <= 2147483647 or
                    not isinstance(birth, list) or not 1 <= len(birth) <= 8 or
                    any(type(v) not in (int, str) or isinstance(v, str) and len(v) > 128 for v in birth) or
                    not isinstance(value['source_stopped_proof'], dict)):
                raise ValueError()
        if len(json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False,
                          separators=(',', ':')).encode('ascii')) > 8192:
            raise ValueError()
        return deepcopy(value) | {'intent': intent}
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_standalone_cancel_request') from None


def receipt(intent, value, proof_digest):
    """Accept only the closed exact durable Registry cancellation receipt."""
    expected = validate_intent(intent) | dict(cancel_sha256=writer.manifest_digest(intent),
        state='canceled', restored_device_id=intent['source_device_id'],
        restored_generation=intent['target_generation'] + 1,
        source_stopped_proof_sha256=proof_digest)
    evidence = EVIDENCE
    kinds = (BUSY,)
    if 'workspace_absent' not in expected:
        evidence = evidence | {'workspace_preparation_sha256'}
        kinds += ('target_terminal_v1', 'legacy_target_terminal_v1')
    if (not isinstance(value, dict) or set(value) != set(expected) | evidence | {'evidence_kind'} or
            any(type(value[k]) is not type(v) or value[k] != v for k, v in expected.items()) or
            any(not writer.matches(r'[0-9a-f]{64}', value[k]) for k in evidence) or
            value['evidence_kind'] not in kinds):
        raise SyncError('invalid_writer_response')
    return deepcopy(value)


def registry_path(intent, *, readback=False):
    intent = validate_intent(intent)
    path = '/sessions/' + intent['recording_id'] + '/writer/handoff/' + intent['request_id'] + '/cancel'
    if readback:
        path += '?' + urlencode(dict(request_sha256=intent['request_sha256'],
            recovery_id=intent['recovery_id'], cancel_sha256=writer.manifest_digest(intent)))
    return path


def completed_release(state, intent):
    """Recover omitted Host/provider scope from the exact old private journal.

    The .24/.25 release journal shape is sufficient. Return inventory, introduced
    later, is deliberately not required for cancellation.
    """
    intent = validate_intent(intent)
    try:
        saved = read_private_json(state.root / 'standalone-writer' / (intent['request_id'] + '-release.json'))
        if (not isinstance(saved, dict) or set(saved) != {'binding', 'state'} or
                saved['state'] != 'complete' or not isinstance(saved['binding'], dict)):
            raise ValueError()
        release = saved['binding']
        # Transport incarnation was never persisted in this journal. Validate
        # its original closed schema using a syntactic placeholder only; this
        # does not admit a watcher or perform an effect.
        writer.validate(release | dict(expected_watch_pid=1, expected_watch_birth=['journal-validation']))
        expected = dict(action='release', account_id=intent['owner'],
            expected_device_id=intent['source_device_id'], native_id=intent['native_id'],
            registry_session_id=intent['recording_id'], snapshot_id=intent['snapshot_id'],
            request_id=intent['request_id'], request_sha256=intent['request_sha256'],
            source_device_id=intent['source_device_id'], target_device_id=intent['target_device_id'],
            source_generation=intent['source_generation'])
        if (any(type(release[k]) is not type(v) or release[k] != v for k, v in expected.items()) or
                state.get('device_id') != intent['source_device_id']):
            raise ValueError()
        return deepcopy(release)
    except (ValueError, KeyError, TypeError, AttributeError):
        raise SyncError('writer_fenced') from None


def recovery_binding(state, intent, release, proof):
    from csl_sync_writer import profile_binding
    full, digest, _ = stopped_checkpoint(proof, release)
    return dict(intent=validate_intent(intent), cancel_sha256=writer.manifest_digest(intent),
                release=deepcopy(release), profile=profile_binding(state),
                source_stopped_proof=full, source_stopped_proof_sha256=digest)


def validate_recovery(state, intent, value):
    """Pure validation shared by POST recovery and observational readback."""
    try:
        if (not isinstance(value, dict) or set(value) != {'binding', 'receipt', 'state'} or
                value['state'] not in ('pending', 'complete') or not isinstance(value['binding'], dict)):
            raise ValueError()
        release = completed_release(state, intent)
        expected = recovery_binding(state, intent, release, value['binding']['source_stopped_proof'])
        if value['binding'] != expected:
            raise ValueError()
        if value['receipt'] is not None:
            receipt(intent, value['receipt'], expected['source_stopped_proof_sha256'])
        elif value['state'] == 'complete':
            raise ValueError()
        return deepcopy(value)
    except (ValueError, KeyError, TypeError, AttributeError):
        raise SyncError('writer_fenced') from None


def recovery_path(state, intent):
    intent = validate_intent(intent)
    # One slot per original handoff prevents another recovery UUID replacing a
    # pending cancellation after an ambiguous POST.
    return state.root / 'standalone-cancel' / (intent['request_id'] + '.json')


def _exchange(state, registry, q, release):
    """Persist intent before effects; caller owns source/native admission.

    This does not reconcile a local fence. A durable Registry receipt alone
    cannot make the source locally ready, including after a lost reply.
    """
    q = validate(q)
    if q['action'] != 'cancel' or q['authorization'] == RECONCILE_ONLY or completed_release(state, q['intent']) != release:
        raise SyncError('writer_fenced')
    intent = q['intent']
    path = recovery_path(state, intent)
    binding = recovery_binding(state, intent, release, q['source_stopped_proof'])
    saved = read_private_json(path)
    if saved is None:
        saved = dict(binding=binding, receipt=None, state='pending')
        private_json(path, saved, durable=True)
    else:
        saved = validate_recovery(state, intent, saved)
        if saved['binding'] != binding:
            raise SyncError('writer_request_conflict')
    if saved['receipt'] is not None:
        return saved
    # private_json persists the file inside the journal directory. Also make
    # the directory's link from the profile durable, including on exact replay.
    flush_directory(state.root)
    # Always look up the exact original attempt first. Only a scoped missing
    # receipt admits a same-recovery POST; uncertainty preserves the journal.
    try:
        value = registry.call('GET', registry_path(intent, readback=True))
    except SyncError as error:
        if error.status != 404:
            raise
        value = registry.call('POST', registry_path(intent),
            body=dict(intent=intent, authorization=q['authorization']),
            key=intent['recovery_id'],
            headers={'X-Vitral-Session-Writer': str(intent['source_generation'])})
    value = receipt(intent, value, binding['source_stopped_proof_sha256'])
    saved = saved | dict(receipt=value)
    private_json(path, saved, durable=True)
    return saved


def stopped_checkpoint(value, release):
    """Validate the full Host checkpoint before deriving its native subset.

    `release` is the validated binding from the completed private release journal,
    not a source scope supplied by the cancellation caller.
    """
    try:
        if (not isinstance(value, dict) or set(value) != {
                'collector', 'keeper_session_id', 'process', 'end', 'recording', 'writer_generation'} or
                writer.operation(release) != 'release' or
                type(value['writer_generation']) is not int or
                value['writer_generation'] != release['source_generation']):
            raise ValueError()
        collector = value['collector']
        expected_collector = dict(account_id=release['account_id'],
                                  device_id=release['expected_device_id'],
                                  setup_sha256=release['setup_sha256'])
        recording = value['recording']
        expected_recording = dict(registry_session_id=release['registry_session_id'],
                                  snapshot_id=release['snapshot_id'],
                                  package_manifest_sha256=release['manifest_sha256'])
        if (not isinstance(collector, dict) or collector != expected_collector or
                set(collector) != set(expected_collector) or
                not isinstance(recording, dict) or recording != expected_recording or
                set(recording) != set(expected_recording)):
            raise ValueError()
        native = {key: value[key] for key in ('keeper_session_id', 'process', 'end')}
        if not writer.stopped(native) or native != release['stopped_proof']:
            raise ValueError()
        # Hash the entire checkpoint, without a wrapper or subset projection.
        # Return detached objects so later caller mutations cannot change the
        # proof that is persisted alongside the recovery intent.
        return deepcopy(value), writer.manifest_digest(value), deepcopy(native)
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_standalone_cancel_request') from None


def reconcile(state, registry, intent, *, observe=False, repair_proof=None):
    """Caller holds the admitted source native lock; GET never repairs closure.

    Explicit cancellation owns recovery of a SQLite/fence split. An observation
    can only confirm a closure already durable in all three local records.
    """
    from csl_sync_writer import check_fence, writer_incarnation
    saved = validate_recovery(state, intent, read_private_json(recovery_path(state, intent)))
    if saved['receipt'] is None:
        raise SyncError('writer_outcome_unknown', retryable=True)
    release = saved['binding']['release']
    generation = saved['receipt']['restored_generation']
    if repair_proof is not None:
        # A local repair has no authority to create a cancellation. Match the
        # original stopped checkpoint and independently read back the commit.
        if (saved['receipt']['evidence_kind'] != BUSY or
                saved['binding'] != recovery_binding(state, intent, release, repair_proof)):
            raise SyncError('writer_request_conflict')
        remote = registry.call('GET', registry_path(intent, readback=True))
        if receipt(intent, remote, saved['binding']['source_stopped_proof_sha256']) != saved['receipt']:
            raise SyncError('writer_fenced')
    # An old receipt is never authority to restore a writer that moved again.
    row = writer.remote_row(registry, release)
    if not writer.active_owner(row, intent['source_device_id'], generation):
        raise SyncError('writer_fenced')
    fence = check_fence(state, release['provider'], release['native_id'])
    local = state.session(release['provider'], release['native_id']).get('writer', {})
    expected = dict(endpoint=state.get('settings', {})['endpoint'], registry_id=intent['recording_id'],
        snapshot_id=intent['snapshot_id'], account_id=intent['owner'], device_id=intent['source_device_id'],
        request_id=intent['request_id'], standalone_request=intent['request_sha256'])
    if (not fence or any(type(local.get(k)) is not type(v) or local.get(k) != v for k, v in expected.items()) or
            not (local.get('state') == 'released' and local.get('generation') == intent['source_generation'] or
                 local.get('state') == 'active' and local.get('generation') == generation) or
            fence['state'] not in ('released', 'active')):
        raise SyncError('writer_fenced')
    active = local.get('state') == 'active' and local.get('generation') == generation
    closed = active and fence['state'] == 'active' and fence.get('writer') == writer_incarnation(local)
    if fence['state'] == 'active' and not closed:
        raise SyncError('writer_fenced')
    if observe:
        if not closed or saved['state'] != 'complete':
            raise SyncError('observation_unverified', retryable=True)
        return saved['receipt']
    if not closed:
        writer.record_writer(state, release, 'active', generation)
    if saved['state'] != 'complete':
        private_json(recovery_path(state, intent), saved | dict(state='complete'), durable=True)
    return saved['receipt']


@observational_reads()
def observe(root, q):
    """Pure cancellation readback; a pending local fence is never repaired here."""
    from contextlib import closing
    import hashlib
    from csl_sync_observe import ObservedState, ObservedTokens, existing_lock, watcher, current_watcher
    from csl_sync_http import Registry, HTTP
    from csl_sync_writer import Writer
    q = validate(q)
    if q['action'] != 'cancel-readback':
        raise SyncError('invalid_standalone_cancel_request')
    intent = q['intent']
    try:
        with closing(ObservedState(root)) as state:
            identity = watcher(state)
            release = completed_release(state, intent)
            saved = validate_recovery(state, intent, read_private_json(recovery_path(state, intent)))
            settings = state.get('settings', {})
            if not settings.get('enabled'):
                raise SyncError('observation_unverified', retryable=True)
            http = HTTP(timeout=7, attempts=1)
            registry = Registry(settings['endpoint'], ObservedTokens(state.root), http=http)
            if Writer(state, registry).attest(intent['source_device_id']) != intent['owner']:
                raise SyncError('writer_device_required')
            from csl_sync_providers import provider_home
            key = hashlib.sha256(release['native_id'].encode()).hexdigest()
            native = provider_home(release['provider'])
            with existing_lock(native / '.csl-writers' / (key + '.lock'), native_root=native):
                value = registry.call('GET', registry_path(intent, readback=True))
                value = receipt(intent, value, saved['binding']['source_stopped_proof_sha256'])
                if value != saved['receipt']:
                    raise SyncError('observation_unverified', retryable=True)
                answer = reconcile(state, registry, intent, observe=True)
                current_watcher(state.root, identity)
                return answer
    except (OSError, KeyError, TypeError):
        raise SyncError('observation_unverified', retryable=True) from None


def queued(q):
    return isinstance(q, dict) and q.get('action') == 'cancel' and 'intent' in q


def validate_response(q, value):
    q = validate(q)
    return receipt(q['intent'], value, writer.manifest_digest(q['source_stopped_proof']))


def execute(state, q):
    """Effectful cancellation is admitted only by the ordinary watcher worker."""
    from csl_sync_auth import Tokens
    from csl_sync_http import HTTP, Registry
    from csl_sync_writer import NATIVE_LOCK_WAIT, Writer, native_lock
    q = validate(q)
    if q['action'] != 'cancel':
        raise SyncError('invalid_standalone_cancel_request')
    settings = state.get('settings', {})
    if not settings.get('enabled'):
        raise SyncError('sign_in_required')
    intent = q['intent']
    release = completed_release(state, intent)
    http = HTTP(timeout=7, attempts=1)
    registry = Registry(settings['endpoint'], Tokens(state.root, settings, http=http,
                        allow_inflight_replay=False), http=http)
    if Writer(state, registry).attest(intent['source_device_id']) != intent['owner']:
        raise SyncError('writer_device_required')
    with native_lock(release['provider'], release['native_id'], wait=NATIVE_LOCK_WAIT):
        # Require the installed source Host to still prove the exact stopped
        # keeper/process scope before any cancellation or local reconciliation.
        writer.probe(state, release)
        if q['authorization'] == RECONCILE_ONLY:
            return reconcile(state, registry, intent, repair_proof=q['source_stopped_proof'])
        previous = read_private_json(recovery_path(state, intent))
        if previous is None or validate_recovery(state, intent, previous)['receipt'] is None:
            writer.verify_local_owner(state, release, completed=True)
        saved = _exchange(state, registry, q, release)
        if saved['receipt'] is None:
            raise SyncError('writer_outcome_unknown', retryable=True)
        return reconcile(state, registry, intent)
