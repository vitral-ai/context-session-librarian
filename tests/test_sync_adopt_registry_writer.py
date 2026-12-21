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


class AdoptRemovedWriterTests(AdoptRegistryWriterTests):
    """R9-11b: a released, unchanged conversation asks the registry once."""

    def released(self, generation=3, **extra):
        from csl_sync_writer import profile_binding, save_fence
        record = dict(endpoint=ENDPOINT, registry_id='ss_x', snapshot_id='old', device_id=self.device,
                      account_id=ACCOUNT, generation=generation, state='released', **extra)
        self.state.save_session('codex', 'native', {'files': {}, 'view': {}, 'writer': record})
        save_fence('codex', 'native', 'released', profile_binding(self.state))
        return record

    def registry(self, answer):
        calls = []

        class Registry:
            def call(_, method, path, **kwargs):
                calls.append((method, path, kwargs))
                if isinstance(answer, Exception):
                    raise answer
                return answer
        return Registry(), calls

    def adopt_removed(self, registry):
        from csl_sync_writer import adopt_removed_writer
        return adopt_removed_writer(self.state, registry, 'codex', 'native')

    def test_adopts_the_handed_writer_once(self):
        from csl_sync_writer import profile_binding, read_fence, write_headers
        self.released()
        registry, calls = self.registry(dict(device_id=self.device, generation=4, state='active', snapshot_id='snap', recording_id='ss_x'))
        self.assertTrue(self.adopt_removed(registry))
        self.assertEqual(calls, [('POST', '/sessions/ss_x/writer/adopt',
                                  {'body': {}, 'headers': {'X-Vitral-Writer-Adopt': '1'}})])
        record = self.state.session('codex', 'native')['writer']
        self.assertEqual((record['state'], record['generation'], record['snapshot_id'], record['account_id']),
                         ('active', 4, 'snap', ACCOUNT))
        fence = read_fence('codex', 'native')
        self.assertEqual((fence['state'], fence['binding']), ('active', profile_binding(self.state)))
        self.assertEqual(write_headers(self.state, 'codex', 'native', object()), {'X-Vitral-Session-Writer': '4'})
        # Never asked again.
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(len(calls), 1)

    def test_a_refusal_is_final_and_a_network_error_is_retried(self):
        from csl_sync_writer import read_fence
        self.released()
        registry, calls = self.registry(SyncError('network_error', retryable=True))
        self.assertFalse(self.adopt_removed(registry))
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(len(calls), 2)
        registry, calls = self.registry(SyncError('writer_in_use', status=409))
        self.assertFalse(self.adopt_removed(registry))
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.state.session('codex', 'native')['writer']['state'], 'released')
        self.assertEqual(read_fence('codex', 'native')['state'], 'released')

    def test_only_this_devices_released_record_asks(self):
        from csl_sync_writer import profile_binding, save_fence
        registry, calls = self.registry(dict(device_id=self.device, generation=9, state='active', snapshot_id='s', recording_id='ss_x'))
        cases = {
            'active': dict(state='active'), 'another device': dict(device_id='other'),
            'another endpoint': dict(endpoint='https://elsewhere.test/registry'),
        }
        for name, change in cases.items():
            record = self.released()
            record.update(change)
            self.state.save_session('codex', 'native', {'files': {}, 'view': {}, 'writer': record})
            self.assertFalse(self.adopt_removed(registry), name)
        # Another profile's fence.
        self.released()
        save_fence('codex', 'native', 'released', dict(profile_binding(self.state), profile='/elsewhere'))
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(calls, [])

    def test_an_answer_not_for_this_device_or_not_newer_is_not_recorded(self):
        answers = [dict(device_id='other', generation=4, state='active', snapshot_id='s', recording_id='ss_x'),
                   dict(device_id=None, generation=3, state='active', snapshot_id='s', recording_id='ss_x'),
                   dict(device_id=None, generation=4, state='released', snapshot_id='s', recording_id='ss_x'),
                   dict(device_id=None, generation=4, state='active', snapshot_id='s', recording_id='ss_other'),
                   dict(device_id=None, generation=4, state='active', recording_id='ss_x')]
        for answer in answers:
            if answer['device_id'] is None:
                answer['device_id'] = self.device
            self.released()
            registry, _ = self.registry(answer)
            self.assertFalse(self.adopt_removed(registry), answer)
            self.assertEqual(self.state.session('codex', 'native')['writer']['state'], 'released')
        # The device is not attested again.
        self.released()
        self.attest_ok = False
        registry, _ = self.registry(dict(device_id=self.device, generation=4, state='active', snapshot_id='s', recording_id='ss_x'))
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(self.state.session('codex', 'native')['writer']['state'], 'released')

    def test_a_synced_conversation_without_a_record_asks_by_its_name(self):
        # cl-verify: the walked R9-11 sessions have no local writer record.
        from csl_sync_writer import profile_binding, read_fence, save_fence
        synced = {'files': {'main': {}}, 'view': {}, 'status': 'synced'}
        registry, calls = self.registry(dict(device_id=self.device, generation=4, state='active',
                                             snapshot_id='snap', recording_id='ss_new'))
        # Not yet synced, nothing synced, or this profile's active fence: never asks.
        for local in ({'files': {'main': {}}, 'view': {}, 'status': 'syncing'}, {'files': {}, 'view': {}, 'status': 'synced'}):
            self.state.save_session('codex', 'native', local)
            self.assertFalse(self.adopt_removed(registry))
        self.state.save_session('codex', 'native', dict(synced))
        save_fence('codex', 'native', 'active', profile_binding(self.state))
        self.assertFalse(self.adopt_removed(registry))
        self.assertEqual(calls, [])
        # No fence: asks by provider and conversation, records the recording it names.
        from csl_sync_writer import fence_path
        fence_path('codex', 'native').unlink()
        self.assertTrue(self.adopt_removed(registry))
        self.assertEqual(calls[0][:2], ('POST', '/sessions/codex/native/writer/adopt'))
        record = self.state.session('codex', 'native')['writer']
        self.assertEqual((record['registry_id'], record['generation'], record['state']), ('ss_new', 4, 'active'))
        self.assertEqual(read_fence('codex', 'native')['state'], 'active')
        # A refusal for another conversation is final.
        self.state.save_session('codex', 'other', dict(synced))
        from csl_sync_writer import adopt_removed_writer
        refusing, refused = self.registry(SyncError('writer_in_use', status=409))
        self.assertFalse(adopt_removed_writer(self.state, refusing, 'codex', 'other'))
        self.assertFalse(adopt_removed_writer(self.state, refusing, 'codex', 'other'))
        self.assertEqual(len(refused), 1)
