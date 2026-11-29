import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock
import uuid

from csl_bridge_hooks import surface_nats
from csl_bridge_store import Store
from csl_nats import ControlRejected
from csl_nats_turns import prepare, record, report


class ControllerTurnTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(Path(directory.name) / 'fixture', create=True)
        self.addCleanup(self.store.close)
        self.route = ('vi', 'worker', str(uuid.uuid4()))
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', self.route[1:])
            prepare(db)

    async def test_retry_uses_the_original_id_and_order_after_reopen(self):
        with self.store.transaction() as db:
            record(db, self.route, 'running')
            record(db, self.route, 'idle')
            record(db, ('other', *self.route[1:]), 'idle')
        request = AsyncMock(side_effect=TimeoutError)
        client = SimpleNamespace(request=request)
        with self.assertRaises(TimeoutError):
            await report(client, self.store, self.route)
        original = request.await_args.args[1]
        request.side_effect = lambda operation, body, **kwargs: body
        reopened = Store(self.store.home)
        self.addCleanup(reopened.close)
        self.assertTrue(await report(client, reopened, self.route))
        calls = request.await_args_list
        self.assertEqual(calls[1].args, ('ctl.turn', original))
        self.assertEqual([call.args[1]['state'] for call in calls], ['running', 'running', 'idle'])
        self.assertEqual(reopened.rows('SELECT tenant FROM nats_turn_events'), [{'tenant': 'other'}])

    async def test_older_control_keeps_transition_for_after_upgrade(self):
        with self.store.transaction() as db:
            record(db, self.route, 'running')
        request = AsyncMock(side_effect=ControlRejected('not_found', 'unknown control operation'))
        client = SimpleNamespace(request=request)
        self.assertFalse(await report(client, self.store, self.route))
        self.assertEqual(len(self.store.rows('SELECT id FROM nats_turn_events')), 1)

    def test_claude_records_idle_only_when_stop_finishes_the_turn(self):
        from csl_nats import ClaudeInbox

        tenant, worker, thread = self.route
        inbox = ClaudeInbox(self.store, tenant, worker, thread)
        envelope = {'id': str(uuid.uuid4()), 'to': worker, 'from': 'lead', 'kind': 'message', 'body': 'stop mail'}
        output = Mock()

        def hook(event, **fields):
            surface_nats(self.store.home, tenant, worker, event,
                         {'session_id': thread, 'hook_event_name': event, **fields}, 10, output)

        hook('UserPromptSubmit')
        inbox.stage(envelope, None, config_path='/fixture')
        hook('Stop')
        self.assertEqual(json.loads(output.call_args.args[0])['decision'], 'block')
        self.assertEqual(self.store.rows('SELECT state FROM nats_turn_events'), [{'state': 'running'}])
        hook('Stop', stop_hook_active=True)
        hook('Stop', stop_hook_active=True)
        self.assertEqual(self.store.rows('SELECT state FROM nats_turn_events ORDER BY seq'),
                         [{'state': 'running'}, {'state': 'idle'}])
        output.assert_called_once()
