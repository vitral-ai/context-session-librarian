"""Identity-bound display projection without Host mutation or CLI dependencies."""
import re
import urllib.parse
import uuid

from csl_sync_state import SyncError


def canonical_uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def valid_binding(value):
    return value is None or (isinstance(value, dict) and set(value) == {'host_id', 'environment_id'}
        and isinstance(value['host_id'], str) and re.fullmatch(r'host-[0-9a-f]{16}', value['host_id']) is not None
        and canonical_uuid(value['environment_id']))


def registration_environment(state, registry):
    """An old owner's binding must never follow a later sign-in on this profile."""
    record = state.get('host_binding')
    settings = state.get('settings', {})
    if record is None or settings.get('kind', 'local') != 'local': return settings.get('environment')
    if (not isinstance(record, dict) or set(record) != {'account_id', 'device_id', 'binding'}
            or not valid_binding(record['binding'])):
        raise SyncError('host_binding_conflict')
    from csl_sync_http import Registry, checked_url
    # Fresh consent marks registration pending. Identity attestation itself does
    # not depend on that local flag, so the same identity can republish its link.
    token_url = urllib.parse.urlsplit(checked_url(settings['token_endpoint']))
    origin = urllib.parse.urlunsplit((token_url.scheme, token_url.netloc, '', '', ''))
    identity = Registry(origin, registry.tokens, http=registry.http).call(
        'POST', '/session-registry/authorize', body={'action': 'write'})
    if (identity.get('kind') != 'collector' or identity.get('device_id') != state.get('device_id')):
        raise SyncError('host_binding_owner_mismatch')
    if record['device_id'] != identity['device_id'] or record['account_id'] != identity.get('account_id'):
        return settings.get('environment')
    binding = record['binding']
    return binding['environment_id'] if binding else state.get('settings', {}).get('environment')


