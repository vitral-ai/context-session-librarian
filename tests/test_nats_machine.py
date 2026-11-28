from pathlib import Path
import json
import shlex
import subprocess
import tempfile
from types import SimpleNamespace
from threading import Condition, Event
import unittest
from unittest.mock import Mock, patch
import uuid

from csl_bridge_store import Store, encode
from csl_nats_machine import Machine, read_private, write_private


class MachineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store = Store(self.root / 'bridge', create=True)
        self.addCleanup(self.store.close)
        self.thread = str(uuid.uuid4())
        self.profile = self.root / 'claude'
        self.config = self.root / 'vi.json'
        self.routes = self.root / 'routes.json'
        self.launcher = Path(__file__).resolve().parents[1] / 'csl'
        self.connector = SimpleNamespace(store=self.store, agents={}, locks={}, waiters={}, ready=Mock(),
                                         attached_threads={self.thread}, changed=Condition())
        runtime = self.connector.ready.return_value
        runtime.call.return_value = {'thread': {'id': self.thread, 'status': {'type': 'idle'}}}
        self.receivers = SimpleNamespace(connector=self.connector, path=self.config, stop=Mock(), start=Mock())
        ready = Event()
        ready.set()
        self.receivers.start.return_value = ready
        self.metadata = self.root / 'machine.json'
        write_private(self.metadata, encode({
            'machine': 'threadripper', 'credentials': str(self.root / 'machine.creds'),
            'credentials_dir': str(self.root / 'creds'), 'mailbox_dir': str(self.root / 'mailboxes'),
            'claude_configs': [str(self.profile)], 'sender_routes': str(self.routes), 'launcher': str(self.launcher),
        }))
        write_private(self.root / 'machine.creds', 'synthetic credential')
        write_private(self.config, encode({'tenant': 'vi', 'servers': ['tls://localhost:4222'], 'cafile': '/fixture/ca',
                                         'connector_home': str(self.store.home), 'agents': {}}))
        self.machine = Machine(self.receivers, self.metadata)
        signing = patch('csl_nats_machine.enrollment_credentials', return_value='fixture agent credential')
        signing.start()
        self.addCleanup(signing.stop)

    def apply(self, action, cli):
        request = {'action': action, 'name': 'worker', 'cli': cli}
        if action == 'onboard':
            request.update(thread=self.thread, jwt='fixture', seed='fixture')
        return self.machine.apply(encode(request).encode())

    def test_codex_mapping_and_offboard_are_repeatable(self):
        for _ in range(2):
            self.assertEqual(self.apply('onboard', 'codex'), {'state': 'ready', 'step': 'onboarded'})
            self.assertEqual(self.connector.agents, {'worker': self.thread})
        creds = self.root / 'creds' / 'worker.creds'
        self.assertEqual(creds.stat().st_mode & 0o777, 0o600)
        self.assertEqual(read_private(self.routes)['senders'], {'worker': str(self.config)})
        for _ in range(2):
            self.assertEqual(self.apply('offboard', 'codex'), {'state': 'ready', 'step': 'offboarded'})
        self.assertEqual(self.store.agents(), {})
        self.assertEqual(read_private(self.config)['agents'], {})
        self.assertEqual(read_private(self.routes)['senders'], {})

    def test_claude_hooks_are_session_scoped_and_offboard_preserves_other_hooks(self):
        settings = self.profile / 'settings.json'
        unrelated = {'hooks': {'Stop': [{'hooks': [{'type': 'command', 'command': 'existing-command'}]}]}}
        write_private(settings, encode(unrelated))
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')
        hook = read_private(settings)['hooks']['UserPromptSubmit'][0]['hooks'][0]['command']
        process = subprocess.run(shlex.split(hook), text=True, capture_output=True, check=True, input=json.dumps({
            'session_id': str(uuid.uuid4()), 'hook_event_name': 'UserPromptSubmit',
        }))
        self.assertEqual((process.stdout, process.stderr), ('', ''))
        self.assertEqual(self.apply('offboard', 'claude')['state'], 'ready')
        for event, groups in read_private(settings)['hooks'].items():
            self.assertEqual(groups, unrelated['hooks'].get(event, []))

    def test_interrupted_change_recovers_on_connector_restart(self):
        with patch.object(self.machine, 'sender', side_effect=OSError):
            self.assertEqual(self.apply('onboard', 'codex'), {'state': 'failed', 'step': 'sender_routes'})
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.assertEqual(read_private(self.config)['agents'], {})
        Machine(self.receivers, self.metadata).resume_pending()
        self.assertEqual(read_private(self.config)['agents']['worker']['session'], self.thread)
        self.assertEqual(self.store.rows('SELECT * FROM nats_provisioning'), [])
