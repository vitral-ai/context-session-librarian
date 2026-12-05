"""Cancellation binds the complete existing Host stopped checkpoint."""
import copy
import hashlib
import json
import unittest

from test_sync_mutation import request
from csl_sync_state import SyncError
from csl_standalone_cancel import stopped_checkpoint


class CancelCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.release = request(action='release', source_generation=2,
                               target_device_id='77777777-7777-4777-8777-777777777777')
        self.proof = dict(
            collector=dict(account_id=self.release['account_id'],
                           device_id=self.release['expected_device_id'],
                           setup_sha256=self.release['setup_sha256']),
            recording=dict(registry_session_id=self.release['registry_session_id'],
                           snapshot_id=self.release['snapshot_id'],
                           package_manifest_sha256=self.release['manifest_sha256']),
            writer_generation=2, **copy.deepcopy(self.release['stopped_proof']))

    def test_exact_full_checkpoint_hash_and_detached_native_subset(self):
        self.proof['recording']['snapshot_id'] = 'checkpoint-\u00e9'
        self.release['snapshot_id'] = 'checkpoint-\u00e9'
        full, digest, native = stopped_checkpoint(self.proof, self.release)
        raw = json.dumps(self.proof, ensure_ascii=True, allow_nan=False,
                         sort_keys=True, separators=(',', ':')).encode('ascii')
        self.assertEqual(digest, hashlib.sha256(raw).hexdigest())
        self.assertNotEqual(digest, hashlib.sha256(json.dumps(native, sort_keys=True,
                            separators=(',', ':')).encode('ascii')).hexdigest())
        self.proof['process']['pid'] = 999
        self.assertEqual(full['process']['pid'], 123)
        self.assertEqual(native['process']['pid'], 123)

    def test_rejects_scope_drift_and_open_or_partial_checkpoint(self):
        cases = []
        for section in ('collector', 'recording'):
            for key in self.proof[section]:
                bad = copy.deepcopy(self.proof)
                bad[section][key] = 'different'
                cases.append(bad)
            bad = copy.deepcopy(self.proof)
            bad[section]['extra'] = 'no'
            cases.append(bad)
        for change in ({'writer_generation': True}, {'writer_generation': 3},
                       {'extra': None}, {'collector': None}, {'process': None}):
            cases.append(copy.deepcopy(self.proof) | change)
        cases.append({key: self.proof[key] for key in ('keeper_session_id', 'process', 'end')})
        bad = copy.deepcopy(self.proof)
        bad['process']['pid'] += 1
        cases.append(bad)
        for bad in cases:
            with self.subTest(proof=bad), self.assertRaises(SyncError):
                stopped_checkpoint(bad, self.release)


if __name__ == '__main__':
    unittest.main()
