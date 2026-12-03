"""Closed workspace envelopes for the continuously locked collector worker."""
from csl_sync_state import SyncError
from csl_workspace_spool import canonical_uuid, sha, request_digest

PUSH_FIELDS = {'schema_version', 'expected_watch_pid', 'expected_watch_birth',
               'provider', 'native_id', 'request_id', 'request_sha256', 'action'}


def validate_push(request):
    try:
        birth = request['expected_watch_birth']
        if (set(request) != PUSH_FIELDS or type(request['schema_version']) is not int or
                request['schema_version'] != 1 or request['action'] not in ('publish', 'readback') or
                request['provider'] not in ('codex', 'claude') or
                type(request['expected_watch_pid']) is not int or
                not 1 <= request['expected_watch_pid'] <= 2147483647 or
                not isinstance(birth, list) or not 1 <= len(birth) <= 8 or
                any(type(item) not in (int, str) or
                    isinstance(item, str) and len(item) > 128 for item in birth) or
                not canonical_uuid(request['native_id']) or
                not canonical_uuid(request['request_id']) or not sha(request['request_sha256'])):
            raise ValueError()
        return request
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_workspace_request') from None


def check_spool(request, spool):
    """The queue carries references; only the immutable spool supplies content."""
    value = spool.publish
    if any(value[field] != request[key] for field, key in
           (('provider', 'provider'), ('native_id', 'native_id'),
            ('request_id', 'request_id'), ('digest', 'request_sha256'))):
        raise SyncError('workspace_request_conflict')


def validate_fetch(request):
    try:
        if (set(request) != PUSH_FIELDS | {'manifest_id', 'source_generation'} or
                request['action'] not in ('fetch', 'readback', 'retained') or
                not sha(request['manifest_id']) or
                type(request['source_generation']) is not int or
                not 0 <= request['source_generation'] <= 2**63 - 1):
            raise ValueError()
        common = {key: value for key, value in request.items() if key in PUSH_FIELDS}
        common['action'] = 'readback'
        validate_push(common)
        commitment = {key: request[key] for key in
                      ('request_id', 'provider', 'native_id', 'manifest_id', 'source_generation')}
        commitment['v'] = 1
        if request_digest(commitment) != request['request_sha256']:
            raise ValueError()
        return request
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_workspace_request') from None
