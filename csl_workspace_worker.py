"""Installed-only workspace operations under the inherited watcher lock."""
import re
import tempfile

from csl_sync_http import HTTP, ERROR_CODES
from csl_sync_state import SyncError, read_private_json
from csl_workspace_spool import Spool, MAX_MANIFEST
from csl_workspace_upload import workspace_path
from csl_workspace_commitment import operation_digest, publish_action


def resolved_session_id(registry, publish, expected=None):
    value = registry.call('GET', workspace_path(publish) + '/state')
    identifier = value.get('registry_session_id') if isinstance(value, dict) else None
    if (not isinstance(identifier, str) or
            re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', identifier) is None or
            value.get('state') not in ('none', 'saved')):
        raise SyncError('invalid_server_response')
    if expected is not None and identifier != expected:
        raise SyncError('workspace_request_conflict')
    return identifier


def manifest_loader(registry, binding):
    """Read immutable manifest metadata from the same authenticated response."""
    headers = {'X-Vitral-Workspace-Generation': None}
    with tempfile.TemporaryFile() as sink:
        registry.download(workspace_path(binding) + '/manifests/' + binding['manifest_id'],
                          sink, MAX_MANIFEST, response_headers=headers)
        sink.seek(0)
        raw = sink.read(MAX_MANIFEST + 1)
    generation = headers['X-Vitral-Workspace-Generation']
    if (not isinstance(generation, str) or
            re.fullmatch(r'0|[1-9][0-9]{0,18}', generation) is None or
            int(generation) > 2**63 - 1):
        raise SyncError('manifest_mismatch')
    return raw, int(generation)


def check_profile(binding, *, account_id, device_id, endpoint):
    if any(binding.get(key) != value for key, value in
           (('account_id', account_id), ('device_id', device_id), ('endpoint', endpoint))):
        raise SyncError('workspace_request_conflict')


def local_binding(state, registry, publish, account):
    from csl_sync_writer import write_headers
    headers = write_headers(state, publish['provider'], publish['native_id'], registry)
    generation = int(headers.get('X-Vitral-Session-Writer', '0'))
    device = state.get('device_id')
    if 'device_id' in publish and (publish['device_id'] != device or publish['generation'] != generation):
        raise SyncError('writer_fenced')
    record = state.session(publish['provider'], publish['native_id']).get('writer') or {}
    binding = dict(account_id=account, endpoint=registry.endpoint, device_id=device,
                session_id=resolved_session_id(registry, publish, record.get('registry_id')), generation=generation,
                provider=publish['provider'], native_id=publish['native_id'],
                request_id=publish['request_id'], host_sha256=publish['digest'],
                manifest_id=publish['manifest_id'], parent=publish['parent'],
                pin=publish.get('pin') == 'move')
    action = publish_action(publish)
    if action == 'pin':
        binding['action'] = action
    binding['request_sha256'] = operation_digest(action, binding)
    return binding


class WorkspaceHTTP(HTTP):
    error_codes = ERROR_CODES | {
        'workspace_head_moved', 'workspace_objects_missing', 'workspace_request_conflict',
        'workspace_request_unknown', 'workspace_none', 'digest_mismatch',
        'workspace_request_digest_mismatch', 'device_removed', 'workspace_pin_limit',
    }

    def error_metadata(self, failure, detail):
        from csl_workspace_spool import sha
        head = detail.get('reason') if isinstance(detail, dict) else None
        if (failure.code == 'workspace_head_moved' and failure.status == 409 and
                (head == 'none' or sha(head))):
            failure.workspace_head = head


def execute(state, request):
    from csl_standalone_writer import installed_host
    from csl_sync_auth import Tokens
    from csl_sync_http import Registry
    from csl_sync_writer import NATIVE_LOCK_WAIT, Writer, native_lock
    from csl_workspace import check_spool
    from csl_workspace_publish import advance as push
    from csl_workspace_fetch import Destination, advance as fetch, retained

    settings = state.get('settings', {})
    if not settings.get('enabled'):
        raise SyncError('sign_in_required')
    http = WorkspaceHTTP(timeout=7, attempts=1)
    registry = Registry(settings['endpoint'], Tokens(state.root, settings, http=http,
                        allow_inflight_replay=False), http=http)
    device = state.get('device_id')
    account = Writer(state, registry).attest(device)
    host_home, _ = installed_host(state)
    restoring = 'manifest_id' in request
    operation = 'workspace-fetch' if restoring else 'workspace-push'
    journal = (state.root / operation / request['provider'] / request['native_id'] /
               (request['request_id'] + '.json'))
    with native_lock(request['provider'], request['native_id'], wait=NATIVE_LOCK_WAIT):
        if restoring:
            binding = {key: request[key] for key in
                       ('provider', 'native_id', 'request_id', 'request_sha256',
                        'manifest_id', 'source_generation')}
            binding.update(account_id=account, endpoint=registry.endpoint)
            if request['action'] == 'retained':
                return retained(binding, lambda: manifest_loader(registry, binding))
            return fetch(registry, Destination(host_home, request['native_id'], request['request_id']),
                         binding, journal, lambda: manifest_loader(registry, binding),
                         readback=request['action'] == 'readback')

        spool = Spool(host_home, request['provider'], request['native_id'], request['request_id'])
        check_spool(request, spool)
        previous = read_private_json(journal)
        if previous is not None:
            binding = previous.get('binding')
            if not isinstance(binding, dict):
                raise SyncError('workspace_request_conflict')
            check_profile(binding, account_id=account, device_id=device, endpoint=registry.endpoint)
            if previous.get('phase') == 'uploading' and request['action'] != 'readback':
                if binding != local_binding(state, registry, spool.publish, account):
                    raise SyncError('writer_fenced')
        elif request['action'] == 'readback':
            raise SyncError('workspace_outcome_unknown', retryable=True)
        else:
            binding = local_binding(state, registry, spool.publish, account)
        return push(registry, spool, binding, journal, readback=request['action'] == 'readback')
