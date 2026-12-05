from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from csl_bridge_engine import claim_connector
from csl_bridge_hooks import surface_nats
from csl_bridge_store import BridgeError, Store, encode
from csl_nats import ClaudeInbox, Ledger, delivery_fingerprint


class ClaudeFallbackTests(unittest.TestCase):
    def setUp(self):
        try:
            from nats.errors import TimeoutError
        except ImportError:
            self.skipTest('Requires nats-py')
        self.timeout = TimeoutError
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.home = root / 'connector'
        self.mailbox = root / 'claude'
        self.config = root / 'nats.json'
        self.session = str(uuid.uuid4())
        for path in (self.home, self.mailbox):
            store = Store(path, create=True)
            self.addCleanup(store.close)
            if path == self.mailbox:
                with store.transaction() as db:
                    db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.session))
                self.claude_store = store
            else:
                self.connector_store = store
        self.inbox = ClaudeInbox(self.claude_store, 'vi', 'worker', self.session)
        self.events = []
        self.outputs = []
        self.member = {
            'v': 1, 'id': str(uuid.uuid4()), 'kind': 'message', 'from': 'alice', 'to': 'worker',
            'body': 'Offline Claude digest member', 'urgency': 'normal',
        }
        self.digest = dict(self.member, id=str(uuid.uuid4()), kind='digest', body='',
                           items=[self.member], **{'from': 'csl-control'})
        self.frame = SimpleNamespace(
            subject='csl.vi.agent.worker.inbox', reply='$JS.ACK.CSL_MSG.agent-worker.1.42.2.1234.0',
            data=encode(self.digest).encode(), in_progress=AsyncMock(),
            ack_sync=AsyncMock(side_effect=lambda **_: self.events.append(('broker_ack', self.digest['id']))),
        )
        self.subscription = SimpleNamespace(fetch=AsyncMock(return_value=[self.frame]))
        self.client = SimpleNamespace(
            root='csl.vi', agent='worker', consumer='agent-worker', broker='east', consumer_created='first',
            connection=SimpleNamespace(close=AsyncMock()),
            pull=AsyncMock(return_value=self.subscription),
            request=AsyncMock(return_value={'expired': [], 'busy': []}),
            receipt=AsyncMock(side_effect=lambda ident, state, **_: self.events.append((state, ident))),
        )
        self.endpoint = {'session': self.session, 'cli': 'claude', 'mailbox_home': str(self.mailbox),
                         'credentials': str(root / 'fixture.creds'), 'claude_config': str(root)}
        self.settings = {'connector_home': self.home, 'tenant': 'vi', 'agents': {'worker': self.endpoint}}
        self.enterContext(patch('csl_nats_claude_fallback.config', return_value=self.settings))
        self.windows = self.enterContext(patch('csl_bridge_claude_notify.live_session_records',
                                               return_value=[{'pid': 728, 'procStart': '112'}]))
        self.enterContext(patch('csl_native_window.parent_window', return_value=728))
        self.connect = self.enterContext(patch('csl_nats_claude_fallback.Client.connect_active',
                                               new=AsyncMock(return_value=self.client)))

    def hook(self, event='PostToolUse', **payload):
        def emit(value):
            self.events.append(('render', None))
            self.outputs.append(value)

        surface_nats(self.mailbox, 'vi', 'worker', event,
                     {'session_id': self.session, 'hook_event_name': event, **payload},
                     10, emit, str(self.config))

    def test_broker_pull_uses_existing_mailbox_and_ack_ledger(self):
        self.hook()
        self.connect.assert_awaited_once_with(self.settings, 'worker')
        self.subscription.fetch.assert_awaited_once_with(10, timeout=.5)
        self.assertEqual(len(self.outputs), 1)
        self.assertIn(self.member['body'], self.outputs[0])
        for ident in (self.member['id'], self.digest['id']):
            self.assertLess(self.events.index(('delivered', ident)), self.events.index(('render', None)))
            self.assertLess(self.events.index(('render', None)), self.events.index(('broker_ack', self.digest['id'])))
            self.assertLess(self.events.index(('broker_ack', self.digest['id'])), self.events.index(('acked', ident)))
        ledger = Ledger(self.connector_store, 'vi', 'worker', self.session)
        self.assertTrue(ledger.broker_confirmed(self.digest['id'], 'east'))
        self.hook()  # authentic redelivery after another hook, with the same persisted store
        self.assertEqual(len(self.outputs), 1)
        self.frame.ack_sync.assert_awaited()

    def test_live_socket_or_connector_lock_suppresses_the_broker_pull(self):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(str(self.home / 'connector.sock'))
            server.listen(2)
            self.hook()
        with claim_connector(self.home):
            self.hook()
        self.connect.assert_not_awaited()

    def test_paused_source_or_mismatched_session_cannot_pull(self):
        self.assertTrue(self.inbox.move_guard(str(uuid.uuid4()), pause=True))
        self.hook()
        self.connect.assert_not_awaited()
        with self.claude_store.transaction() as db:
            db.execute('UPDATE nats_claude_turns SET move_operation=NULL')
        self.endpoint['session'] = str(uuid.uuid4())
        with self.assertRaisesRegex(BridgeError, 'adapter binding'):
            self.hook()
        self.connect.assert_not_awaited()

    def test_duplicate_window_warns_new_hook_and_retains_waiting_mail(self):
        self.inbox.stage(self.member, delivery_fingerprint(self.member), config_path=self.config)
        self.windows.return_value = [{'pid': 728, 'procStart': '112'}, {'pid': 729, 'procStart': '113'}]
        with patch('csl_native_window.parent_window', return_value=729):
            self.hook('SessionStart')
        self.assertIn('already open elsewhere: PID 728', self.outputs[0])
        self.assertNotIn(self.member['body'], self.outputs[0])
        self.assertTrue(self.inbox.waiting_for_window())
        self.connect.assert_not_awaited()
        self.frame.ack_sync.assert_not_awaited()
        self.windows.return_value = self.windows.return_value[:1]
        self.connect.side_effect = OSError('unavailable')
        self.hook()
        self.hook()
        self.assertEqual(sum(self.member['body'] in message for message in self.outputs), 1)
        self.assertFalse(self.inbox.waiting_for_window())

    def test_no_verified_window_neither_pulls_nor_surfaces(self):
        self.inbox.stage(self.member, delivery_fingerprint(self.member), config_path=self.config)
        self.windows.return_value = []
        self.hook('SessionStart')
        self.assertIn('waiting for a verified live window', self.outputs[0])
        self.assertTrue(self.inbox.waiting_for_window())
        self.connect.assert_not_awaited()
        self.frame.ack_sync.assert_not_awaited()

    def test_second_window_during_offline_pull_holds_staged_payload_before_emit(self):
        first = [{'pid': 728, 'procStart': '112'}]
        both = first + [{'pid': 729, 'procStart': '113'}]
        self.windows.side_effect = [first, first, both]
        with patch('csl_native_window.parent_window', return_value=729):
            self.hook()
        self.connect.assert_awaited_once()
        self.assertIn('already open elsewhere: PID 728', self.outputs[0])
        self.assertNotIn(self.member['body'], self.outputs[0])
        self.assertTrue(self.inbox.waiting_for_window())
        self.frame.ack_sync.assert_not_awaited()

    def test_hook_from_outside_the_only_discovered_window_does_not_pull(self):
        with patch('csl_native_window.parent_window', return_value=None):
            self.hook('SessionStart')
        self.assertIn('already open elsewhere: PID 728', self.outputs[0])
        self.connect.assert_not_awaited()

    def test_stop_from_turn_owner_recovers_idle_while_a_duplicate_holds_the_mail(self):
        first = [{'pid': 728, 'procStart': '112'}]
        both = first + [{'pid': 729, 'procStart': '113'}]
        self.windows.side_effect = [first, first, both]
        self.hook('UserPromptSubmit')
        self.assertTrue(self.inbox.waiting_for_window())
        self.assertNotIn(self.member['body'], self.outputs[0])
        self.frame.ack_sync.assert_not_awaited()

        self.windows.side_effect = None
        self.windows.return_value = both
        with patch('csl_native_window.parent_window', return_value=729):
            self.hook('Stop')
        self.assertEqual(self.claude_store.rows('SELECT running FROM nats_claude_turns')[0]['running'], 1)
        self.hook('Stop')
        self.assertEqual(self.claude_store.rows('SELECT running FROM nats_claude_turns')[0]['running'], 0)
        self.assertTrue(self.inbox.waiting_for_window())
        self.frame.ack_sync.assert_not_awaited()

        self.windows.return_value = first
        with patch('csl_bridge_claude_notify.wake', return_value='728:112') as wake:
            self.inbox.wake_waiting(self.endpoint['claude_config'])
        wake.assert_called_once_with(self.session, self.endpoint['claude_config'])
        self.assertTrue(self.inbox.waiting_for_window())

    def test_wake_reconciles_a_departed_exact_turn_owner_but_keeps_waiting_mail(self):
        self.inbox.surface(str, Mock(), 1, event='UserPromptSubmit', window='boot:728:112')
        self.inbox.stage(self.member, delivery_fingerprint(self.member), config_path=self.config)
        with (patch('csl_native_window.window_departed', side_effect=[False, True]) as departed,
              patch('csl_bridge_claude_notify.wake', return_value='729:113') as wake):
            self.inbox.wake_waiting(self.endpoint['claude_config'])
            wake.assert_not_called()
            self.inbox.wake_waiting(self.endpoint['claude_config'])
        self.assertEqual([call.args for call in departed.call_args_list], [('boot:728:112',)] * 2)
        wake.assert_called_once_with(self.session, self.endpoint['claude_config'])
        self.assertTrue(self.inbox.waiting_for_window())

    def test_upgraded_unowned_turn_requires_reopen_after_duplicate_stop(self):
        from csl_comms_status import diagnosis
        from csl_nats_check import readiness

        self.inbox.stage(self.member, delivery_fingerprint(self.member), config_path=self.config)
        with self.claude_store.transaction() as db:
            db.execute('ALTER TABLE nats_claude_turns DROP COLUMN running_window')
            db.execute('UPDATE nats_claude_turns SET running=1')
        sole = self.windows.return_value
        self.windows.return_value = sole + [{'pid': 729, 'procStart': '113'}]
        warning = StringIO()
        with redirect_stderr(warning):
            self.hook('Stop')
        self.assertIn('Close all windows for this session, then reopen it once', warning.getvalue())
        self.frame.ack_sync.assert_not_awaited()
        self.assertFalse(self.outputs)

        self.windows.return_value = sole
        with patch('csl_bridge_claude_notify.wake') as wake:
            self.inbox.wake_waiting(self.endpoint['claude_config'])
        wake.assert_not_called()
        self.assertTrue(self.inbox.waiting_for_window())
        with (patch('csl_nats_hierarchy.has_instructions', return_value=True),
              patch('csl_nats_hierarchy.read_instructions', return_value=('', None)),
              patch('csl_bridge_claude_notify.endpoint', return_value=(sole[0], None, None))):
            step = readiness(None, 'worker', self.endpoint, claude=self.inbox)
            self.assertEqual(step, 'reopen_required')
            _, reason, remedy = diagnosis({'name': 'worker'}, {'step': step}, [])
            self.assertEqual(reason, 'Claude turn owner unknown')
            self.assertIn('Close all windows for this registered session, then reopen it once', remedy)
            self.connect.side_effect = OSError('offline')
            self.hook('SessionStart', source='resume')
            self.assertIsNone(readiness(None, 'worker', self.endpoint, claude=self.inbox))
        self.assertEqual(len(self.outputs), 1)
        self.assertIn(self.member['body'], self.outputs[0])
        self.assertFalse(self.inbox.waiting_for_window())
        self.assertEqual(self.claude_store.rows('SELECT running FROM nats_claude_turns')[0]['running'], 0)
        self.frame.ack_sync.assert_not_awaited()

    def test_broker_failure_still_surfaces_local_rows_once(self):
        from csl_nats import delivery_fingerprint

        self.inbox.stage(self.member, delivery_fingerprint(self.member), config_path=self.config)
        self.connect.side_effect = OSError('unavailable')
        self.hook()
        self.hook()
        self.assertEqual(len(self.outputs), 1)
        self.assertIn(self.member['body'], self.outputs[0])
        self.frame.ack_sync.assert_not_awaited()

    def test_reopens_confirmed_broker_ack_without_replaying_native_output(self):
        record = self.client.receipt.side_effect

        def fail_control_ack(ident, state, **options):
            if state == 'acked':
                raise OSError('control unavailable after broker ACK')
            return record(ident, state, **options)

        self.client.receipt.side_effect = fail_control_ack
        self.hook()
        ledger = Ledger(self.connector_store, 'vi', 'worker', self.session)
        row, = ledger.pending('east', 'first')
        self.assertEqual(row['ack_state'], 'broker_acked')
        self.frame.ack_sync.assert_awaited_once()

        self.subscription.fetch.return_value = []
        self.client.receipt.side_effect = record
        self.hook()
        self.assertEqual(len(self.outputs), 1)
        self.frame.ack_sync.assert_awaited_once()
        self.assertEqual(ledger.pending('east', 'first'), [])
