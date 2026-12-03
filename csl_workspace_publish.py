"""Bounded publish steps with a durable exact-request commit boundary."""
from csl_workspace_commitment import publish_action
from csl_sync_state import SyncError, private_json, read_private_json
from csl_workspace_receipt import host_response, lookup, validate
from csl_workspace_upload import upload_batch, workspace_path, writer_headers


def advance(registry, spool, binding, journal, *, readback=False):
    """Caller holds the watcher/native locks and has verified frozen authority.

    This function never derives a new binding from mutable remote state. The
    committing journal is durable before the first manifest POST. Every retry
    reads the exact immutable receipt before issuing any further write.
    """
    if (any(binding[key] != spool.publish[field] for key, field in
            (('request_id', 'request_id'), ('host_sha256', 'digest'),
             ('manifest_id', 'manifest_id'), ('parent', 'parent'))) or
            binding['pin'] is not (spool.publish.get('pin') == 'move')):
        raise SyncError('workspace_request_conflict')
    action = publish_action(spool.publish)
    if binding.get('action', 'commit') != action:
        raise SyncError('workspace_request_conflict')
    previous = read_private_json(journal)
    if previous is not None:
        if (set(previous) not in ({'binding', 'phase', 'cursor'},
                                 {'binding', 'phase', 'cursor', 'receipt'}) or
                previous.get('binding') != binding or
                previous.get('phase') not in ('uploading', 'committing', 'complete') or
                type(previous.get('cursor')) is not int or
                not 0 <= previous['cursor'] <= len(spool.publish['objects'])):
            raise SyncError('workspace_request_conflict')
        if previous['phase'] == 'complete':
            return host_response(previous.get('receipt'), binding)
    elif readback:
        raise SyncError('workspace_outcome_unknown', retryable=True)
    else:
        spool.inventory_bytes()
        previous = dict(binding=binding, phase='uploading', cursor=0)
        private_json(journal, previous, durable=True)

    headers = writer_headers(binding['generation'])
    address = binding if 'provider' in binding else binding['session_id']
    if previous['phase'] == 'uploading':
        if readback:
            raise SyncError('workspace_pending', retryable=True)
        cursor = (len(spool.publish['objects']) if action == 'pin' else
                  upload_batch(registry, address, spool, previous['cursor'], headers))
        previous['cursor'] = cursor
        if cursor != len(spool.publish['objects']):
            private_json(journal, previous, durable=True)
            raise SyncError('workspace_pending', retryable=True)
        previous['phase'] = 'committing'
        private_json(journal, previous, durable=True)

    receipt = lookup(registry, binding)
    if receipt is None:
        if readback:
            raise SyncError('workspace_outcome_unknown', retryable=True)
        headers.update({'X-Vitral-Workspace-Request-SHA256': binding['request_sha256'],
                        'X-Vitral-Workspace-Parent': binding['parent']})
        if binding['pin']:
            headers['X-Vitral-Workspace-Pin'] = 'move'
        if action == 'pin':
            result = registry.call('POST', workspace_path(address) + '/pin',
                body={'manifest_id': binding['manifest_id']}, headers=headers, key=binding['request_id'])
        else:
            result = registry.call('POST', workspace_path(address) + '/manifests',
                binary=spool.manifest, headers=headers, key=binding['request_id'])
        receipt = validate(result, binding)
    previous.update(phase='complete', receipt=receipt)
    private_json(journal, previous, durable=True)
    return host_response(receipt, binding)
