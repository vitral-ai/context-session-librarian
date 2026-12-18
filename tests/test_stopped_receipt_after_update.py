import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import csl_standalone_writer as writer
from csl_sync_mutation import encoded
from csl_sync_state import SyncError

ACCOUNT, DEVICE = 'acct-1', '1bcdfb48-0000-4000-8000-000000000000'
PROOF = {'keeper_session_id': 'live-1', 'process': {'pid': 7}, 'end': {'exit_status': 0}}


def query(setup):
    return {'provider': 'codex', 'native_id': 'n', 'host_id': 'h', 'environment_id': 'e', 'account_id': ACCOUNT,
            'expected_device_id': DEVICE, 'setup_sha256': setup, 'stopped_proof': PROOF}


def receipt(account=ACCOUNT, device=DEVICE, setup='a' * 64):
    return {'schema_version': 1, 'host_id': 'h', 'environment_id': 'e', 'provider': 'codex', 'native_id': 'n',
            'collector': {'account_id': account, 'device_id': device, 'setup_sha256': setup}, **PROOF}


class StoppedReceiptAfterUpdate(unittest.TestCase):
    def run_probe(self, value, q):
        def host(command, *, stdout, **_):
            stdout.write(encoded(value))
            return subprocess.CompletedProcess(command, 0)
        with patch.object(writer, 'installed_host', return_value=(Path('/h'), Path('/h/vitral-host'))), \
                patch.object(writer.subprocess, 'run', side_effect=host):
            writer.probe(None, q)

    def test_the_same_collector_after_an_update_proves_the_stop(self):
        # The keeper started before the guided update; only the digest moved.
        self.run_probe(receipt(setup='a' * 64), query('b' * 64))

    def test_another_device_or_account_does_not(self):
        for value in (receipt(device='99b3b6f7-0000-4000-8000-000000000000'), receipt(account='acct-2'),
                      receipt(setup='not-a-digest')):
            with self.subTest(value=value['collector']), self.assertRaises(SyncError):
                self.run_probe(value, query('b' * 64))


if __name__ == '__main__':
    unittest.main()
