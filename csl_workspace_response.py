"""Small request-bound Host receipts; never relay server bodies or credentials."""
from csl_sync_state import SyncError

_TERMINAL = {
    'writer_fenced': 'writer_fenced',
    'workspace_head_moved': 'workspace_head_moved',
    'workspace_objects_missing': 'workspace_objects_missing',
    'limit_exceeded': 'limit',
    'quota_exceeded': 'limit',
    'standalone_host_binding_required': 'not_paired',
    'workspace_spool_limit': 'limit',
    'sign_in_required': 'not_paired',
    'writer_device_required': 'not_paired',
    'invalid_workspace_spool': 'invalid_workspace_spool',
    'invalid_workspace_destination': 'invalid_workspace_destination',
    'manifest_mismatch': 'manifest_mismatch',
    'workspace_request_conflict': 'workspace_request_conflict',
}


def failure(request, error):
    """Unclassified failures preserve the exact operation and spool for retry."""
    code = _TERMINAL.get(error.code, 'unresolved')
    retryable = code == 'unresolved' or error.retryable
    if error.code == 'writer_watch_changed':
        code, retryable = 'collector_not_running', True
    return dict(request_id=request['request_id'], digest=request['request_sha256'],
                error=code, retryable=retryable)


def validate(request, answer):
    """Validate worker success before any JSON is exposed to the Host."""
    try:
        common = {'request_id', 'digest', 'result', 'manifest_id'}
        fetch = 'manifest_id' in request
        fields = common if fetch else common | {'generation', 'committed_at'}
        if (not isinstance(answer, dict) or set(answer) != fields or
                answer['request_id'] != request['request_id'] or
                answer['digest'] != request['request_sha256'] or
                answer['result'] != ('fetched' if fetch else 'committed')):
            raise ValueError()
        from csl_workspace_spool import sha
        if not sha(answer['manifest_id']):
            raise ValueError()
        if fetch:
            if answer['manifest_id'] != request['manifest_id']:
                raise ValueError()
        else:
            from csl_workspace_receipt import valid_time
            if (type(answer['generation']) is not int or answer['generation'] < 0 or
                    not valid_time(answer['committed_at'])):
                raise ValueError()
        return answer
    except (KeyError, TypeError, ValueError, AttributeError):
        raise SyncError('workspace_outcome_unknown', retryable=True) from None
