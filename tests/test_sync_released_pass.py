"""R8-4: a conversation this device released in a move is not a failed pass."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from csl_sync_engine import Collector
from csl_sync_http import HTTP, Registry
from csl_sync_state import State
from csl_sync_writer import profile_binding, save_fence
from sync_support import FakeProvider, FakeTokens, Peer


class ReleasedConversationPassTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.native = root / 'native'
        self.native.mkdir()
        patcher = patch('csl_sync_providers.provider_home', return_value=self.native)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.path = root / 'session.jsonl'
        self.path.write_bytes(b'{"type":"user"}\n')
        self.state = State(root / 'state')
        self.addCleanup(self.state.close)
        self.peer = Peer()
        self.addCleanup(self.peer.close)
        self.collector = Collector(self.state, Registry(self.peer.url, FakeTokens(), http=HTTP(sleep=lambda _: None)),
                                   FakeProvider(self.path))

    def release(self, binding=None):
        writer = dict(state='released', device_id=self.state.get('device_id'), generation=1,
                      registry_id='registry-session', account_id='account', snapshot_id='released-snapshot')
        self.state.save_session('codex', 'fake-session', {'files': {}, 'view': {}, 'status': 'pending', 'writer': writer})
        save_fence('codex', 'fake-session', 'released', binding or profile_binding(self.state))

    def test_released_conversation_is_reported_released_not_failed(self):
        self.release()
        result = self.collector.run(days=None, providers=['codex'])
        self.assertEqual(result['errors'], 0)
        self.assertEqual([r['status'] for r in result['sessions']], ['released'])
        self.assertIsNone(self.state.get('last_error'))

    def test_a_fence_held_by_another_profile_still_fails_the_pass(self):
        other = dict(profile_binding(self.state), profile='/another/profile')
        self.release(other)
        result = self.collector.run(days=None, providers=['codex'])
        self.assertEqual(result['errors'], 1)
        self.assertEqual(result['sessions'][0]['error'], 'writer_fenced')


if __name__ == '__main__':
    unittest.main()
