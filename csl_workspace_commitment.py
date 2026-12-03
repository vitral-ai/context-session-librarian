"""Registry operation commitment, separate from the Host spool commitment."""
import hashlib
import struct

from csl_sync_state import SyncError
from csl_workspace_spool import canonical_uuid, sha


def operation_digest(action, binding):
    """Hash the ordered, length-prefixed authenticated Registry tuple."""
    try:
        generation = binding['generation']
        parent = binding['parent']
        manifest = binding['manifest_id']
        if (action not in ('commit', 'pin') or type(generation) is not int or
                not 0 <= generation <= 2**63 - 1 or
                not canonical_uuid(binding['request_id']) or
                not (parent == 'none' or sha(parent)) or not sha(manifest) or
                type(binding['pin']) is not bool or
                action == 'pin' and (parent != manifest or not binding['pin'])):
            raise ValueError()
        fields = ['vitral-workspace-operation/1', action, binding['account_id'],
                  binding['session_id'], binding['device_id'], str(generation),
                  binding['request_id'], parent, 'move' if binding['pin'] else 'none',
                  manifest]
        digest = hashlib.sha256()
        for field in fields:
            if not isinstance(field, str) or not field or len(field) > 512:
                raise ValueError()
            raw = field.encode('utf-8')
            digest.update(struct.pack('>I', len(raw)))
            digest.update(raw)
        return digest.hexdigest()
    except (ValueError, TypeError, KeyError, UnicodeError, OverflowError):
        raise SyncError('invalid_workspace_request') from None


def publish_action(publish):
    """Only an exact, object-free current-head move request is a pin."""
    return ('pin' if publish.get('pin') == 'move' and
            publish['parent'] == publish['manifest_id'] and
            publish['spooled'] == [] else 'commit')
