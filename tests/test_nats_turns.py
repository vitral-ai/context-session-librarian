import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from csl_bridge_hooks import surface_nats
from csl_bridge_store import BridgeError, Store
from csl_nats import Client, ControlRejected, receive_loop
from csl_nats_turns import causal_original, codex_completion, complete, prepare, record, report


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

    async def test_optional_completion_replays_exactly_and_old_control_gets_plain_idle(self):
        completion = {'provider': 'codex', 'turn_id': str(uuid.uuid4())}
        with self.store.transaction() as db:
            record(db, self.route, 'idle', completion)
        request = AsyncMock(side_effect=TimeoutError)
        client = SimpleNamespace(request=request, turn_completion_v1=True)
        with self.assertRaises(TimeoutError):
            await report(client, self.store, self.route)
        original = request.await_args.args[1]
        self.assertEqual(original['completion'], completion)
        request.side_effect = lambda operation, body, **kwargs: body
        with self.store.transaction() as db:
            record(db, self.route, 'idle', completion)
        reopened = Store(self.store.home)
        self.addCleanup(reopened.close)
        self.assertTrue(await report(client, reopened, self.route))
        self.assertEqual(request.await_args_list[1].args, ('ctl.turn', original))
        with self.store.transaction() as db:
            record(db, self.route, 'idle', completion)
        client.turn_completion_v1 = False
        self.assertTrue(await report(client, reopened, self.route))
        self.assertEqual(set(request.await_args.args[1]), {'id', 'state', 'at'})

    def test_codex_completion_requires_exact_unambiguous_full_input_and_leaves_unknown_fields_out(self):
        handoff, incoming, tid = (str(uuid.uuid4()) for _ in range(3))
        turn = {'id': tid, 'status': 'completed', 'itemsView': 'full', 'startedAt': 1796294808,
                'durationMs': 15000, 'items': [
                    {'type': 'userMessage', 'clientId': handoff},
                    {'type': 'agentMessage', 'phase': 'commentary', 'text': 'Preparing'},
                    {'type': 'agentMessage', 'phase': 'final_answer', 'text': 'é' * 600},
                ]}
        evidence = codex_completion(turn, handoff, incoming)
        self.assertEqual(evidence['incoming_ids'], [incoming])
        self.assertEqual(evidence['handoff_id'], handoff)
        self.assertIs(evidence['tool_activity'], False)
        self.assertEqual(evidence['duration_ms'], 15000)
        self.assertEqual(len(evidence['final_text'].encode()), 1024)
        self.assertIsNone(codex_completion(dict(turn, itemsView='summary'), handoff, incoming))
        for later_input in ({'type': 'userMessage'}, {'type': 'userMessage', 'clientId': incoming}):
            self.assertIsNone(codex_completion(dict(turn, items=[*turn['items'], later_input]), handoff, incoming))
        incomplete = dict(turn, durationMs=None, items=[turn['items'][0], {'type': 'unknown'}])
        self.assertEqual(set(codex_completion(incomplete, handoff, incoming)),
                         {'provider', 'turn_id', 'handoff_id', 'incoming_ids', 'started_at'})
        called_tool = dict(turn, items=[*turn['items'], {'type': 'mcpToolCall'}])
        with patch('csl_bridge_store.contains_findings', return_value=True):
            evidence = codex_completion(called_tool, handoff, incoming)
        self.assertIs(evidence['tool_activity'], True)
        self.assertNotIn('final_text', evidence)

    def test_digest_attribution_uses_one_original_and_omits_multiple(self):
        task = {'id': str(uuid.uuid4()), 'kind': 'message', 'message_kind': 'task'}
        digest = {'id': str(uuid.uuid4()), 'kind': 'digest', 'items': [task]}
        self.assertEqual(causal_original(digest), task['id'])
        self.assertIsNone(causal_original(dict(digest, items=[task, dict(task, id=str(uuid.uuid4()))])))
        self.assertIsNone(causal_original(dict(task, message_kind='urgent')))

    async def test_wall_clock_rollback_after_ack_and_restart_keeps_increasing_time(self):
        now = datetime(2026, 11, 29, 12, tzinfo=timezone.utc)
        request = AsyncMock(side_effect=lambda operation, body, **kwargs: body)
        with patch('csl_nats_turns.datetime', wraps=datetime) as clock:
            clock.now.return_value = now
            with self.store.transaction() as db:
                record(db, self.route, 'idle')
            await report(SimpleNamespace(request=request), self.store, self.route)
            self.assertEqual(self.store.rows('SELECT * FROM nats_turn_events'), [])
            reopened = Store(self.store.home)
            self.addCleanup(reopened.close)
            clock.now.return_value = now - timedelta(minutes=10)
            with reopened.transaction() as db:
                prepare(db)
                record(db, self.route, 'running')
            await report(SimpleNamespace(request=request), reopened, self.route)
        first, second = [call.args[1] for call in request.await_args_list]
        self.assertEqual(datetime.fromisoformat(second['at']) - datetime.fromisoformat(first['at']),
                         timedelta(microseconds=1))

    def test_migration_normalizes_existing_fifo_without_changing_ids(self):
        with self.store.transaction() as db:
            db.execute('DROP TABLE nats_turn_clock')
            fixtures = [(str(uuid.uuid4()), 'idle', '2026-11-29T12:00:00+00:00'),
                        (str(uuid.uuid4()), 'running', '2026-11-29T11:50:00+00:00')]
            db.executemany('INSERT INTO nats_turn_events(tenant,agent,session,id,state,at) VALUES (?,?,?,?,?,?)',
                           [(*self.route, *event) for event in fixtures])
            prepare(db)
        events = self.store.rows('SELECT id,at FROM nats_turn_events ORDER BY seq')
        self.assertEqual([event['id'] for event in events], [event[0] for event in fixtures])
        self.assertEqual(events[0]['at'], fixtures[0][2])
        self.assertEqual(events[1]['at'], '2026-11-29T12:00:00.000001+00:00')

    async def test_older_control_keeps_transition_for_after_upgrade(self):
        with self.store.transaction() as db:
            record(db, self.route, 'running')
        request = AsyncMock(side_effect=ControlRejected('not_found', 'unknown control operation'))
        client = SimpleNamespace(request=request)
        self.assertFalse(await report(client, self.store, self.route))
        self.assertEqual(len(self.store.rows('SELECT id FROM nats_turn_events')), 1)

    async def test_control_upgrade_retries_the_same_event_on_the_live_connection(self):
        with self.store.transaction() as db:
            record(db, self.route, 'idle')
        tenant, agent, thread = self.route
        connector = SimpleNamespace(store=self.store, stop=Event())
        ticks = 0

        async def fetch(*args, **kwargs):
            nonlocal ticks
            ticks += 15
            if ticks == 30:
                connector.stop.set()
            return []

        receipt = ControlRejected('not_found', 'unknown control operation')
        request = AsyncMock()
        client = SimpleNamespace(connection=SimpleNamespace(close=AsyncMock(), is_closed=False),
                                 broker='fixture', request=request,
                                 pull=AsyncMock(return_value=SimpleNamespace(fetch=fetch)))

        async def reply(operation, body, **kwargs):
            if not ticks:
                raise receipt
            return body

        request.side_effect = reply
        settings = {'tenant': tenant, 'agents': {agent: {'credentials': Path('/fixture/creds')}}}
        with (patch.dict(sys.modules, {'nats.errors': SimpleNamespace(Error=ConnectionError, TimeoutError=TimeoutError)}),
              patch.object(Client, 'connect_active', AsyncMock(return_value=client)) as connect,
              patch('csl_nats_hierarchy.HierarchySubscription',
                    return_value=SimpleNamespace(subscribed=True, refresh=AsyncMock())),
              patch('csl_nats_renewal.renew_if_due', AsyncMock(return_value=False)),
              patch('csl_nats.time', wraps=time) as clock):
            clock.monotonic.side_effect = lambda: ticks
            await receive_loop(connector, settings, agent, thread, '/fixture')
        connect.assert_awaited_once()
        self.assertEqual(request.await_count, 2)
        self.assertEqual(request.await_args_list[0], request.await_args_list[1])
        self.assertEqual(self.store.rows('SELECT * FROM nats_turn_events'), [])

    async def test_complete_is_sent_between_earlier_and_later_native_events(self):
        def request(operation, body, **kwargs):
            if operation == 'ctl.hello':
                return {'ordered_complete': True}
            return {'id': body['id'], 'state': 'complete' if operation == 'ctl.complete' else body['state']}

        client = SimpleNamespace(request=AsyncMock(side_effect=request))
        with self.store.transaction() as db:
            record(db, self.route, 'running')
            completion = record(db, self.route, 'complete', {'with': 'lead', 'task': 'fixture'})
            record(db, self.route, 'idle')
        self.assertTrue(await report(client, self.store, self.route))
        calls = client.request.await_args_list
        self.assertEqual([call.args[0] for call in calls], ['ctl.turn', 'ctl.hello', 'ctl.complete', 'ctl.turn'])
        self.assertEqual(calls[2].args[1], {
            'id': completion, 'with': 'lead', 'task': 'fixture', 'at': calls[2].args[1]['at'],
        })
        self.assertEqual(self.store.rows('SELECT * FROM nats_turn_events'), [])

    def test_cli_completion_uses_the_enrolled_claude_mailbox_and_can_return_pending(self):
        tenant, agent, thread = self.route
        settings = {'tenant': tenant, 'connector_home': Path('/other'),
                    'agents': {agent: {'cli': 'claude', 'session': thread, 'mailbox_home': self.store.home}}}
        with patch('csl_nats_turns.time.monotonic', side_effect=[0, 20]):
            result = complete(settings, agent, {'with': 'lead'})
        self.assertEqual(result['state'], 'pending')
        event, = self.store.rows('SELECT id,state,options FROM nats_turn_events')
        self.assertEqual(event['id'], result['id'])
        self.assertEqual(event['state'], 'complete')
        self.assertEqual(json.loads(event['options']), {'with': 'lead'})

    async def test_definite_complete_refusal_does_not_strand_a_later_turn(self):
        with self.store.transaction() as db:
            completion = record(db, self.route, 'complete', {'with': self.route[1]})
            record(db, self.route, 'running')
        request = AsyncMock()
        client = SimpleNamespace(ordered_complete=True, request=request)
        with self.assertRaisesRegex(BridgeError, 'different agent'):
            complete({}, self.route[1], {'with': self.route[1]})

        async def response(operation, body, **kwargs):
            if operation == 'ctl.complete':
                raise ControlRejected('invalid', 'invalid pair')
            return body

        request.side_effect = response
        self.assertTrue(await report(client, self.store, self.route))
        self.assertEqual([call.args[0] for call in request.await_args_list], ['ctl.complete', 'ctl.turn'])
        self.assertEqual(self.store.rows('SELECT id,failure FROM nats_turn_events'),
                         [{'id': completion, 'failure': 'invalid'}])

    async def test_unknown_outcome_leaves_complete_in_fifo(self):
        with self.store.transaction() as db:
            completion = record(db, self.route, 'complete', {})
            record(db, self.route, 'running')
        request = AsyncMock(side_effect=ControlRejected('invalid', 'control operation unavailable'))
        with self.assertRaises(ControlRejected):
            await report(SimpleNamespace(ordered_complete=True, request=request), self.store, self.route)
        request.assert_awaited_once()
        self.assertEqual(self.store.rows('SELECT failure FROM nats_turn_events WHERE id=?', (completion,)),
                         [{'failure': None}])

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

    def test_claude_reconciles_legacy_running_state_once_without_clearing_complete(self):
        from csl_nats import ClaudeInbox

        inbox = ClaudeInbox(self.store, *self.route)
        inbox.reconcile_turn()
        self.assertEqual(self.store.rows('SELECT state FROM nats_turn_events'), [])
        with self.store.transaction() as db:
            db.execute('UPDATE nats_claude_turns SET running=1')
        inbox.reconcile_turn()
        with self.store.transaction() as db:
            record(db, self.route, 'complete', {})
        ClaudeInbox(self.store, *self.route).reconcile_turn()
        self.assertEqual(self.store.rows('SELECT state FROM nats_turn_events ORDER BY seq'),
                         [{'state': 'running'}, {'state': 'complete'}])
