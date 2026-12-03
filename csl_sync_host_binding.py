"""Owner-attested local Host metadata, serialized by the collector lock."""
import re
import urllib.parse
import uuid

from csl_sync_state import SyncError

FIELDS = {'schema_version', 'account_id', 'device_id', 'expected_binding', 'binding'}
QUEUED_FIELDS = FIELDS | {'operation', 'expected_watch_pid', 'expected_watch_birth'}


def canonical_uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def valid_binding(value):
    return value is None or (isinstance(value, dict) and set(value) == {'host_id', 'environment_id'}
        and isinstance(value['host_id'], str) and re.fullmatch(r'host-[0-9a-f]{16}', value['host_id']) is not None
        and canonical_uuid(value['environment_id']))


def validate(value):
    if (not isinstance(value, dict) or set(value) != FIELDS
            or type(value['schema_version']) is not int or value['schema_version'] != 1
            or not isinstance(value['account_id'], str) or re.fullmatch(r'[0-9a-f]{24}', value['account_id']) is None
            or not canonical_uuid(value['device_id'])
            or not valid_binding(value['expected_binding']) or not valid_binding(value['binding'])):
        raise SyncError('invalid_host_binding_request')
    return value


def queued(value):
    return isinstance(value, dict) and set(value) == QUEUED_FIELDS and value.get('operation') == 'bind-host-environment'


def validate_queued(value):
    if not queued(value): raise SyncError('invalid_host_binding_request')
    validate({key: value[key] for key in FIELDS})
    return value


def validate_response(request, value):
    if (not isinstance(value, dict) or set(value) != {'schema_version', 'device_id', 'binding', 'persisted', 'published'}
            or type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['device_id'] != request['device_id'] or value['binding'] != request['binding']
            or value['persisted'] is not True or type(value['published']) is not bool):
        raise SyncError('host_binding_outcome_unknown', retryable=True)
    return value


def registration_environment(state, registry):
    """An old owner's binding must never follow a later sign-in on this profile."""
    record = state.get('host_binding')
    settings = state.get('settings', {})
    if record is None or settings.get('kind', 'local') != 'local': return settings.get('environment')
    if (not isinstance(record, dict) or set(record) != {'account_id', 'device_id', 'binding'}
            or not valid_binding(record['binding'])):
        raise SyncError('host_binding_conflict')
    from csl_sync_http import checked_url
    # Fresh consent marks registration pending. Identity attestation itself does
    # not depend on that local flag, so the same identity can republish its link.
    token_url = urllib.parse.urlsplit(checked_url(settings['token_endpoint']))
    endpoint = urllib.parse.urlunsplit((token_url.scheme, token_url.netloc, '/session-registry/authorize', '', ''))
    identity = registry.http.request(endpoint, 'POST', data=b'{"action":"write"}',
        headers={'Authorization': 'Bearer ' + registry.tokens.access_token(), 'Content-Type': 'application/json'}, retry=False)
    if (identity.get('kind') != 'collector' or identity.get('device_id') != state.get('device_id')):
        raise SyncError('host_binding_owner_mismatch')
    if record['device_id'] != identity['device_id'] or record['account_id'] != identity.get('account_id'):
        return settings.get('environment')
    binding = record['binding']
    return binding['environment_id'] if binding else state.get('settings', {}).get('environment')


def execute(state, request):
    # Caller owns the installation lock, either directly or inherited from watch.
    from csl_sync import attest_installation
    from csl_sync_auth import Tokens
    from csl_sync_engine import Collector
    from csl_sync_http import Registry
    settings = state.get('settings', {})
    if settings.get('kind') != 'local':
        raise SyncError('host_binding_unsupported_kind')
    identity = attest_installation(state)
    if identity != {'account_id': request['account_id'], 'device_id': request['device_id']}:
        raise SyncError('host_binding_owner_mismatch')
    record = state.get('host_binding')
    if record is not None and (not isinstance(record, dict)
            or record.get('account_id') != request['account_id'] or record.get('device_id') != request['device_id']
            or set(record) != {'account_id', 'device_id', 'binding'} or not valid_binding(record.get('binding'))):
        raise SyncError('host_binding_owner_mismatch')
    current = record['binding'] if record else None
    # Exact desired state is a safe replay even after the local-save ACK was lost.
    if current != request['binding'] and current != request['expected_binding']:
        raise SyncError('host_binding_conflict')
    state.set('host_binding', dict(identity, binding=request['binding']))
    published = False
    try:
        receipt = Collector(state, Registry(settings['endpoint'], Tokens(state.root, settings)), None).register()
        expected_environment = request['binding']['environment_id'] if request['binding'] else settings.get('environment')
        published = (isinstance(receipt, dict) and receipt.get('id') == request['device_id']
                     and receipt.get('kind') == 'local' and 'environment' in receipt
                     and receipt['environment'] == expected_environment)
    except (SyncError, OSError):
        # Local persistence is definitive. The next ordinary pass retries the
        # same device registration; no checkpoints or auth state are reset.
        pass
    return dict(schema_version=1, device_id=request['device_id'], binding=request['binding'],
                persisted=True, published=published)


def bind(state, request):
    from csl_sync_watch import watch_identity, pass_lock
    from csl_sync_mutation import submit
    owner = watch_identity(state)
    if owner:
        wire = dict(request, operation='bind-host-environment',
                    expected_watch_pid=owner['pid'], expected_watch_birth=owner['birth'])
        return submit(state, wire)
    # A concurrent watcher start wins the same lock; never bypass it on busy.
    with pass_lock(state.root):
        return execute(state, request)
