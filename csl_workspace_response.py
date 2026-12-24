"""Small request-bound Host receipts; never relay server bodies or credentials."""
from csl_sync_state import SyncError

_TERMINAL = {
    'writer_fenced': 'writer_fenced',
    'workspace_head_moved': 'workspace_head_moved',
    'workspace_objects_missing': 'workspace_objects_missing',
    'workspace_pin_limit': 'workspace_pin_limit',
    'limit_exceeded': 'limit',
    'quota_exceeded': 'limit',
    'standalone_host_binding_required': 'not_paired',
    'workspace_spool_limit': 'limit',
    'sign_in_required': 'not_paired',
    'device_removed': 'not_paired',
    'writer_device_required': 'not_paired',
    'invalid_workspace_spool': 'invalid_workspace_spool',
    'invalid_workspace_destination': 'invalid_workspace_destination',
    'manifest_mismatch': 'manifest_mismatch',
    'workspace_request_conflict': 'workspace_request_conflict',
}


def identity(request):
    fetch = 'manifest_id' in request
    value = dict(request_id=request['request_id'])
    value['request_sha256' if fetch else 'digest'] = request['request_sha256']
    if fetch:
        value['manifest_id'] = request['manifest_id']
    return value


def valid_head(head):
    from csl_workspace_spool import sha
    return head == 'none' or sha(head)


def failure(request, error):
    """Unclassified failures preserve the exact operation and spool for retry."""
    code = _TERMINAL.get(error.code, 'unresolved')
    try:  # DIAGNOSTIC (Cold1217 only, never merged): the underlying code of a failed push.
        import json as _json, os as _os, time as _time
        from pathlib import Path as _Path
        home = _os.environ.get('CSL_HOME') or ''
        target = (_Path(home) if home else _Path.home()) / 'workspace-diagnostic.log'
        with open(target, 'a', encoding='utf-8') as log:
            log.write(_json.dumps(dict(time=_time.time(), request_id=request.get('request_id'), native_id=request.get('native_id'),
                                       action=request.get('action'), error=error.code, retryable=error.retryable,
                                       status=getattr(error, 'status', None), mapped=code)) + '\n')
    except Exception:
        pass
    retryable = code == 'unresolved' or error.retryable
    if error.code == 'writer_watch_changed':
        code, retryable = 'collector_not_running', True
    answer = identity(request)
    if code == 'workspace_head_moved':
        head = getattr(error, 'workspace_head', None)
        if 'manifest_id' not in request and valid_head(head):
            answer['head'] = head
        else:
            code, retryable = 'unresolved', True
    answer.update(error=code, retryable=retryable)
    return answer


def validate(request, answer):
    """Validate closed worker receipts before exposing them to the Host."""
    try:
        expected = identity(request)
        fetch = 'manifest_id' in request
        if (not isinstance(answer, dict) or
                any(answer.get(key) != value for key, value in expected.items())):
            raise ValueError()
        if 'error' in answer:
            fields = set(expected) | {'error', 'retryable'}
            if (answer['error'] not in set(_TERMINAL.values()) | {'unresolved', 'collector_not_running'} or
                    type(answer['retryable']) is not bool):
                raise ValueError()
            if answer['error'] == 'workspace_head_moved':
                fields.add('head')
                if fetch or not valid_head(answer.get('head')):
                    raise ValueError()
            if set(answer) != fields:
                raise ValueError()
            return answer
        fields = set(expected) | {'result', 'manifest_id'}
        if not fetch:
            fields |= {'generation', 'committed_at'}
            if 'pin' in answer:
                if answer['pin'] is not True:
                    raise ValueError()
                fields.add('pin')
        result = ('retained' if request.get('action') == 'retained' else 'fetched') if fetch else 'committed'
        if (set(answer) != fields or answer['result'] != result):
            raise ValueError()
        from csl_workspace_spool import sha
        if not sha(answer['manifest_id']):
            raise ValueError()
        if not fetch:
            from csl_workspace_receipt import valid_time
            if (type(answer['generation']) is not int or answer['generation'] < 0 or
                    not valid_time(answer['committed_at'])):
                raise ValueError()
        return answer
    except (KeyError, TypeError, ValueError, AttributeError):
        raise SyncError('workspace_outcome_unknown', retryable=True) from None
