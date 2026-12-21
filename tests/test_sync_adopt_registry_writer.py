"""R9-11: a collector records the writer the registry handed it after a takeover."""
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_state import State, SyncError

ENDPOINT = 'https://example.test/registry'
ACCOUNT = 'a' * 24


class AdoptRegistryWriterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csl-adopt-writer-')
        homes = Path(self.tmp.name) / 'providers'
        self.env = patch.dict(os.environ, {'CODEX_HOME': str(homes / 'codex'), 'CLAUDE_CONFIG_DIR': str(homes / 'claude')})
        self.env.start()
        self.state = State(Path(self.tmp.name) / 'state')
        self.state.set('settings', {'endpoint': ENDPOINT})
        self.device = self.state.get('device_id')
        self.attested = patch('csl_sync_writer.Writer.attest', side_effect=self.attest)
        self.attested.start()
        self.attest_ok = True

    def tearDown(self):
        self.attested.stop(); self.env.stop()
        self.state.close(); self.tmp.cleanup()

    def attest(self, device):
        if not self.attest_ok or device != self.device:
            raise SyncError('writer_device_required')
        return ACCOUNT

    def response(self, **writer):
        return {'id': 'ss_x', 'provider': 'codex', 'native_id': 'native', 'snapshot_id': 'snap',
                'writer': dict(dict(device_id=self.device, generation=4, state='active'), **writer)}

    def adopt(self, local, response):
        from csl_sync_writer import adopt_registry_writer
        return adopt_registry_writer(self.state, None, 'codex', 'native', local, response)

    def test_records_the_handed_writer_and_writes_as_it(self):
        from csl_sync_writer import profile_binding, read_fence, write_headers
        local = {'files': {}, 'view': {}}
        headers = self.adopt(local, self.response())
        self.assertEqual(headers, {'X-Vitral-Session-Writer': '4'})
        record = local['writer']
        self.assertEqual((record['device_id'], record['generation'], record['state'], record['account_id'],
                          record['registry_id'], record['endpoint']), (self.device, 4, 'active', ACCOUNT, 'ss_x', ENDPOINT))
        self.assertEqual(self.state.session('codex', 'native')['writer'], record)
        fence = read_fence('codex', 'native')
        self.assertEqual((fence['state'], fence['binding']), ('active', profile_binding(self.state)))
        # Later passes write as that writer.
        self.assertEqual(write_headers(self.state, 'codex', 'native', object()), {'X-Vitral-Session-Writer': '4'})
        # Replayed with the record present: nothing changes.
        self.assertIsNone(self.adopt(local, self.response(generation=9)))
        self.assertEqual(local['writer']['generation'], 4)

    def test_refuses_anything_but_this_device_handed_an_active_writer(self):
        from csl_sync_writer import read_fence, save_fence, profile_binding
        cases = {
            'another device': self.response(device_id='other'),
            'legacy': self.response(state='legacy', generation=0),
            'released': self.response(state='released'),
            'generation zero': self.response(generation=0),
            'another conversation': dict(self.response(), native_id='other'),
            'no writer': {'id': 'ss_x', 'provider': 'codex', 'native_id': 'native'},
        }
        for name, response in cases.items():
            local = {'files': {}, 'view': {}}
            self.assertIsNone(self.adopt(local, response), name)
            self.assertNotIn('writer', local, name)
        # A local writer record already exists.
        local = {'writer': {'state': 'released', 'device_id': self.device}}
        self.assertIsNone(self.adopt(local, self.response()))
        self.assertEqual(local['writer']['state'], 'released')
        # The device is not attested again.
        self.attest_ok = False
        self.assertIsNone(self.adopt({}, self.response()))
        self.attest_ok = True
        # A fence that moved away, or of another profile, stays.
        for status, binding in (('released', profile_binding(self.state)),
                                ('active', dict(profile_binding(self.state), profile='/elsewhere'))):
            save_fence('codex', 'native', status, binding)
            local = {}
            self.assertIsNone(self.adopt(local, self.response()), status)
            self.assertNotIn('writer', local)
            self.assertEqual(read_fence('codex', 'native')['state'], status)


if __name__ == '__main__':
    unittest.main()
