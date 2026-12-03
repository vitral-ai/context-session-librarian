"""Exact workspace commit receipts; mutable head is never replay evidence."""
from datetime import datetime, timezone
import re
from urllib.parse import urlencode

from csl_sync_state import SyncError
from csl_workspace_upload import workspace_path, payload

FIELDS = {'request_id', 'request_sha256', 'session_id', 'device_id', 'generation',
          'parent', 'manifest_id', 'pin', 'result', 'committed_at'}


def valid_time(value):
    try:
        if (not isinstance(value, str) or len(value) > 40 or
                re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)', value) is None):
            return False
        committed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return committed.utcoffset() == timezone.utc.utcoffset(committed)
    except (ValueError, TypeError, OverflowError):
        return False


def validate(receipt, binding):
    """Bind every authority/content field to the durable local intent."""
    receipt = payload(receipt)
    try:
        if (not isinstance(receipt, dict) or set(receipt) != FIELDS or
                any(receipt[key] != binding[key] for key in FIELDS - {'result', 'committed_at', 'session_id'}) or
                receipt['session_id'] != binding['session_id'] or
                not isinstance(receipt['session_id'], str) or
                re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', receipt['session_id']) is None or
                type(receipt['pin']) is not bool or
                type(receipt['generation']) is not int or receipt['generation'] < 0 or
                receipt['result'] != ('pinned' if binding.get('action') == 'pin' else 'committed') or
                not valid_time(receipt['committed_at'])):
            raise ValueError()
        return receipt
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        raise SyncError('invalid_workspace_receipt', retryable=True) from None


def lookup(registry, binding):
    address = binding if 'provider' in binding else binding['session_id']
    path = (workspace_path(address) + '/requests/' + binding['request_id'] +
            '?' + urlencode({'request_sha256': binding['request_sha256']}))
    try:
        result = registry.call('GET', path)
    except SyncError as error:
        if error.status == 404:
            return None
        raise
    return validate(result, binding)


def host_response(receipt, binding):
    receipt = validate(receipt, binding)
    answer = {'request_id': receipt['request_id'], 'digest': binding['host_sha256'],
            'result': 'committed', 'manifest_id': receipt['manifest_id'],
            'generation': receipt['generation'], 'committed_at': receipt['committed_at']}

    if binding.get('action') == 'pin':
        answer['pin'] = True
    return answer
