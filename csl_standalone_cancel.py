"""Closed source checkpoint binding for stopped, unacquired cancellation."""
from copy import deepcopy

from csl_sync_state import SyncError
import csl_standalone_writer as writer


def stopped_checkpoint(value, release):
    """Validate the full Host checkpoint before deriving its native subset.

    `release` is the validated binding from the completed private release journal,
    not a source scope supplied by the cancellation caller.
    """
    try:
        if (not isinstance(value, dict) or set(value) != {
                'collector', 'keeper_session_id', 'process', 'end', 'recording', 'writer_generation'} or
                writer.operation(release) != 'release' or
                type(value['writer_generation']) is not int or
                value['writer_generation'] != release['source_generation']):
            raise ValueError()
        collector = value['collector']
        expected_collector = dict(account_id=release['account_id'],
                                  device_id=release['expected_device_id'],
                                  setup_sha256=release['setup_sha256'])
        recording = value['recording']
        expected_recording = dict(registry_session_id=release['registry_session_id'],
                                  snapshot_id=release['snapshot_id'],
                                  package_manifest_sha256=release['manifest_sha256'])
        if (not isinstance(collector, dict) or collector != expected_collector or
                set(collector) != set(expected_collector) or
                not isinstance(recording, dict) or recording != expected_recording or
                set(recording) != set(expected_recording)):
            raise ValueError()
        native = {key: value[key] for key in ('keeper_session_id', 'process', 'end')}
        if not writer.stopped(native) or native != release['stopped_proof']:
            raise ValueError()
        # Hash the entire checkpoint, without a wrapper or subset projection.
        # Return detached objects so later caller mutations cannot change the
        # proof that is persisted alongside the recovery intent.
        return deepcopy(value), writer.manifest_digest(value), deepcopy(native)
    except (ValueError, TypeError, KeyError, AttributeError):
        raise SyncError('invalid_standalone_cancel_request') from None
