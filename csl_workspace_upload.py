"""One bounded workspace object batch; authentication stays in Registry."""
import re
import time

from csl_sync_state import SyncError
from csl_workspace_spool import sha, canonical_uuid

MISSING_BATCH = 4096
UPLOAD_BATCH = 4
# .54: one call stops after this long, but always after at least one whole
# object (at most 8 MiB), so a slow link still makes durable progress; the
# collector's one client slot is then free between slices.
UPLOAD_SLICE_SECONDS = 10


def workspace_path(session_id):
    if isinstance(session_id, dict):
        if (session_id.get('provider') not in ('codex', 'claude') or
                not canonical_uuid(session_id.get('native_id'))):
            raise SyncError('invalid_workspace_request')
        return '/sessions/' + session_id['provider'] + '/' + session_id['native_id'] + '/workspace'
    if (not isinstance(session_id, str) or
            re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', session_id) is None):
        raise SyncError('invalid_server_response')
    return '/sessions/' + session_id + '/workspace'


def writer_headers(generation):
    if type(generation) is not int or not 0 <= generation <= 2**63 - 1:
        raise SyncError('writer_fenced')
    return {'X-Vitral-Session-Writer': str(generation)} if generation else {}


def payload(value):
    """Remove only documented ambient Registry metadata before closed validation."""
    if isinstance(value, dict):
        return {key: item for key, item in value.items() if key != 'server_time'}
    return value


def upload_batch(registry, session_id, spool, cursor, headers):
    """Return the next durable cursor, yielding between collector passes.

    The caller freezes identity and request before entering this function and
    first resolves any uncertain commit. A partial batch keeps its cursor;
    another missing-check skips any packs whose successful ACK was lost.
    """
    objects = spool.publish['objects']
    if type(cursor) is not int or not 0 <= cursor <= len(objects):
        raise SyncError('workspace_request_conflict')
    if cursor == len(objects):
        return cursor
    base = workspace_path(session_id)
    batch = objects[cursor:cursor + MISSING_BATCH]
    response = payload(registry.call('POST', base + '/objects/missing',
                                     body={'ids': batch}, headers=headers))
    missing = response.get('missing') if isinstance(response, dict) else None
    if (not isinstance(response, dict) or set(response) != {'missing'} or
            not isinstance(missing, list) or len(missing) > len(batch) or
            any(not sha(item) for item in missing) or
            len(set(missing)) != len(missing) or not set(missing) <= set(batch)):
        raise SyncError('invalid_server_response')
    if not set(missing) <= set(spool.publish['spooled']):
        raise SyncError('workspace_objects_missing')
    started = time.monotonic()
    sent = 0
    for identifier in missing[:UPLOAD_BATCH]:
        if sent and time.monotonic() - started >= UPLOAD_SLICE_SECONDS:
            return cursor  # the next missing-check skips what was stored
        stored = payload(registry.call('PUT', base + '/objects/' + identifier,
                                       binary=spool.object(identifier), headers=headers))
        if (not isinstance(stored, dict) or set(stored) != {'id', 'stored'} or
                stored['id'] != identifier or type(stored['stored']) is not bool):
            raise SyncError('invalid_server_response')
        sent += 1
    return cursor + len(batch) if len(missing) <= UPLOAD_BATCH else cursor
