from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, call, patch
import uuid

from csl_bridge_store import BridgeError, Store
from csl_nats import ControlRejected, Ledger, receive_one, recover_acks
from csl_nats_check import check, readiness


class OwnerCheckTests(unittest.TestCase):
    def test_owner_machine_check_reuses_authenticated_admin_connection(self):
        from codex_sessions import build_parser
        from csl_agents import execute

        args = build_parser().parse_args(['agents', 'check', '--machine', 'laptop',
                                         '--nats-config', '/fixture/config.json', '--owner-creds', '/fixture/owner'])
        operations = []

        async def request(verb, body, **_):
            self.assertEqual(verb, 'ctl.admin')
            self.assertEqual(body['action'], 'check')
            operations.append(body)
            if body.get('machine') == 'laptop':
                return {'agents': [{'name': 'worker', 'machine': 'laptop'}]}
            if 'to' in body:
                return {'id': body['id'], 'state': 'queued', 'times': {}}
            return {'id': body['id'], 'state': 'replied', 'times': {'replied': 'fixture'}}

        async def owner(config, credentials, operation):
            self.assertEqual((config, credentials), (Path('/fixture/config.json'), Path('/fixture/owner')))
            return await operation(SimpleNamespace(request=request))

        output = StringIO()
        with (patch('csl_nats_enrollment.with_owner', side_effect=owner) as connection,
              patch.dict(sys.modules, {'nats.errors': SimpleNamespace(TimeoutError=TimeoutError)}),
              patch('csl_nats_check.asyncio.sleep', AsyncMock()),
              redirect_stdout(output)):
            execute(args)
        connection.assert_awaited_once()
        self.assertEqual(operations[0], {'action': 'check', 'machine': 'laptop'})
        self.assertEqual(operations[1]['to'], 'worker')
        self.assertEqual(operations[2], {'action': 'check', 'id': operations[1]['id']})
        self.assertEqual(json.loads(output.getvalue())['agents'][0]['state'], 'replied')


class CheckTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.message_id = str(uuid.uuid4())
        self.envelope = {'v': 1, 'id': self.message_id, 'kind': 'check', 'from': 'csl-control',
                         'to': 'worker', 'body': 'CSL delivery check.', 'urgency': 'normal'}
        self.message = SimpleNamespace(subject='csl.vi.agent.worker.inbox',
                                       reply='$JS.ACK.CSL_MSG.agent-worker.1.42.2.1234.0',
                                       data=json.dumps(self.envelope).encode(), ack_sync=AsyncMock())
        self.client = SimpleNamespace(root='csl.vi', agent='worker', consumer='agent-worker',
                                      receipt=AsyncMock(), request=AsyncMock(), broker='east',
                                      consumer_created='fixture-consumer',
                                      consumer_incarnation=AsyncMock(return_value='fixture-consumer'),
                                      connection=SimpleNamespace(request=AsyncMock()))
        self.deliver = Mock(side_effect=AssertionError('No native delivery for checks'))
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name) / 'bridge'
        self.thread = str(uuid.uuid4())
        self.store = Store(self.home, create=True)
        self.addCleanup(self.store.close)
        self.ledger = Ledger(self.store, 'vi', 'worker', self.thread)

    async def test_auto_reply_and_acks_without_native_delivery(self):
        steps = []
        self.client.receipt.side_effect = lambda _id, state: steps.append(state)
        self.client.request.side_effect = lambda verb, body: steps.append(verb) or body
        self.message.ack_sync.side_effect = lambda **_: steps.append('jetstream')
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver,
                                          check_probe=lambda: None))
        self.assertEqual(steps, ['delivered', 'jetstream', 'acked', 'ctl.check_result'])
        self.client.request.assert_awaited_once_with('ctl.check_result', {'id': self.message_id, 'state': 'replied'})
        self.deliver.assert_not_called()

    async def test_unloaded_binding_acks_envelope_and_reports_missing_step(self):
        self.client.request.return_value = {'id': self.message_id, 'state': 'failed'}
        await receive_one(self.client, self.ledger, self.message, self.deliver,
                          check_probe=lambda: 'agent_not_loaded')
        self.assertEqual(self.client.receipt.await_args_list,
                         [call(self.message_id, 'delivered'), call(self.message_id, 'acked')])
        self.client.request.assert_awaited_once_with('ctl.check_result',
            {'id': self.message_id, 'state': 'failed', 'step': 'agent_not_loaded'})

    async def test_queue_stall_is_failed_after_ack_with_or_without_capability(self):
        self.client.queue_stalled_v1 = True
        terminal = {'id': self.message_id, 'state': 'failed', 'step': 'queue_stalled'}
        self.client.request.side_effect = [TimeoutError, dict(terminal, step='no_reply')]
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver,
                              check_probe=lambda: 'queue_stalled')
        self.message.ack_sync.assert_awaited_once()
        self.assertEqual(self.client.receipt.await_args_list,
                         [call(self.message_id, 'delivered'), call(self.message_id, 'acked')])
        [held] = self.ledger.pending('east')
        self.assertEqual(held['check_step'], 'queue_stalled')
        self.client.queue_stalled_v1 = False
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.assertEqual(self.client.request.await_args_list, [
            call('ctl.check_result', terminal), call('ctl.check_result', dict(terminal, step='no_reply')),
        ])
        self.deliver.assert_not_called()

    async def test_missing_instructions_reported_after_delivered_and_ack(self):
        steps = []
        self.client.receipt.side_effect = lambda _id, state: steps.append(state)
        self.message.ack_sync.side_effect = lambda **_: steps.append('jetstream')
        self.client.request.side_effect = lambda verb, body: steps.append(verb) or body
        with patch('csl_nats_hierarchy.instruction_path', return_value=self.home / 'missing.md'):
            await receive_one(self.client, self.ledger, self.message, self.deliver,
                              check_probe=lambda: readiness(None, 'worker', {'session': self.thread}))
        self.assertEqual(steps, ['delivered', 'jetstream', 'acked', 'ctl.check_result'])
        self.client.request.assert_awaited_once_with('ctl.check_result',
            {'id': self.message_id, 'state': 'failed', 'step': 'hierarchy_instructions_missing'})
        self.deliver.assert_not_called()

    async def test_broker_ack_failure_has_no_control_ack_or_terminal_result(self):
        probe = Mock(return_value=None)
        self.message.ack_sync.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver, check_probe=probe)
        self.client.receipt.assert_awaited_once_with(self.message_id, 'delivered')
        self.client.request.assert_not_awaited()
        self.assertEqual(self.ledger.pending('east', self.client.consumer_created)[0]['ack_state'], 'ack_intent')
        self.client.broker = 'east-restarted'
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.client.connection.request.assert_not_awaited()
        self.client.broker = 'east'
        self.client.connection.request.side_effect = TimeoutError
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.client.request.assert_not_awaited()
        self.client.connection.request.side_effect = None
        self.client.request.return_value = {'id': self.message_id, 'state': 'replied'}
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.client.connection.request.assert_awaited_with(self.message.reply, b'+ACK', timeout=1)
        self.client.request.assert_awaited_once_with('ctl.check_result', {'id': self.message_id, 'state': 'replied'})
        self.assertEqual(self.ledger.pending('east'), [])
        probe.assert_called_once_with()

    async def test_lost_terminal_receipt_recovers_after_adapter_and_broker_restart(self):
        probe = Mock(return_value='agent_not_loaded')
        terminal = {'id': self.message_id, 'state': 'failed', 'step': 'agent_not_loaded'}
        self.client.request.side_effect = [TimeoutError, terminal]
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver, check_probe=probe)
        self.assertEqual(self.ledger.pending('east')[0]['ack_state'], 'broker_acked')
        self.client.broker = 'east-restarted'
        reopened = Store(self.home)
        try:
            ledger = Ledger(reopened, 'vi', 'worker', self.thread)
            await recover_acks(self.client, ledger, (TimeoutError,))
            self.assertEqual(ledger.pending('east-restarted'), [])
            self.assertTrue(ledger.broker_confirmed(self.message_id, 'east'))
            self.assertFalse(ledger.broker_confirmed(self.message_id, 'east-restarted'))
        finally:
            reopened.close()
        self.assertEqual(self.client.request.await_args_list, [call('ctl.check_result', terminal)] * 2)
        self.client.connection.request.assert_not_awaited()
        self.message.ack_sync.assert_awaited_once()
        probe.assert_called_once_with()

    async def test_forged_or_wrong_route_check_is_rejected_without_side_effects(self):
        for replacement in ({'from': 'other'}, {'to': 'wrong'}, {'body': 'ordinary content'}):
            with self.subTest(replacement=replacement), self.assertRaises(BridgeError):
                self.message.data = json.dumps(dict(self.envelope, **replacement)).encode()
                await receive_one(self.client, None, self.message, self.deliver, check_probe=Mock())
        self.client.receipt.assert_not_awaited()
        self.message.ack_sync.assert_not_awaited()

    def test_provider_readiness_is_session_bound(self):
        from csl_nats_hierarchy import INSTRUCTIONS

        files = self.enterContext(patch('csl_nats_hierarchy.read_instructions', return_value=(INSTRUCTIONS, 0o600)))
        thread = str(uuid.uuid4())
        runtime = Mock()
        runtime.call.return_value = {'thread': {'id': thread, 'status': {'type': 'active'}}}
        connector = SimpleNamespace(agents={'worker': thread}, store=SimpleNamespace(agents=lambda: {'worker': thread}),
                                    client_only=False, attached_threads={thread}, ready=lambda: runtime)
        self.assertIsNone(readiness(connector, 'worker', {'session': thread}))
        runtime.call.assert_called_once_with('thread/read', {'threadId': thread, 'includeTurns': False})
        files.return_value = b'# Other instructions\n', 0o600
        self.assertEqual(readiness(connector, 'worker', {'session': thread}), 'hierarchy_instructions_missing')
        runtime.call.assert_called_once()
        files.return_value = INSTRUCTIONS, 0o600
        self.assertEqual(readiness(connector, 'worker', {'session': str(uuid.uuid4())}), 'agent_not_loaded')
        runtime.call.return_value['thread']['status']['type'] = 'notLoaded'
        self.assertEqual(readiness(connector, 'worker', {'session': thread}), 'agent_not_loaded')
        with patch('csl_bridge_claude_notify.endpoint') as endpoint:
            self.assertIsNone(readiness(connector, 'worker', {
                'cli': 'claude', 'session': thread, 'claude_config': '/fixture',
            }))
            endpoint.assert_called_once_with('/fixture', thread)
        from csl_nats_hierarchy import instruction_path
        self.assertEqual(files.call_args.args, (instruction_path(),))

    async def test_machine_check_reports_each_scoped_member_and_exact_times(self):
        requests = []

        async def request(operation, body, **kwargs):
            self.assertEqual(operation, 'ctl.check')
            requests.append(body)
            if body == {'machine': 'laptop'}:
                return {'agents': [{'name': 'one', 'machine': 'laptop'}, {'name': 'two', 'machine': 'laptop'}]}
            return {'id': body['id'], 'state': 'replied', 'times': {'delivered': 'a', 'acked': 'b', 'replied': 'c'}}

        self.client.request.side_effect = request
        with patch.dict(sys.modules, {'nats.errors': SimpleNamespace(TimeoutError=TimeoutError)}):
            result = await check(self.client, machine='laptop')
        self.assertEqual(requests[0], {'machine': 'laptop'})
        self.assertEqual([row['agent'] for row in result['agents']], ['one', 'two'])
        self.assertEqual(result['agents'][1]['times'], {'delivered': 'a', 'acked': 'b', 'replied': 'c'})


    async def test_lost_create_receipt_and_transient_lookups_keep_the_same_check_id(self):
        attempts = []

        async def request(operation, body, **kwargs):
            attempts.append(body)
            if len(attempts) in (1, 4):
                raise TimeoutError
            if len(attempts) == 2:
                raise ControlRejected('not_found', 'Check unavailable')
            if len(attempts) == 3:
                return {'id': body['id'], 'state': 'queued', 'times': {'queued': 'a'}}
            return {'id': body['id'], 'state': 'replied', 'times': {'acked': 'b'}}

        self.client.request.side_effect = request
        with (patch.dict(sys.modules, {'nats.errors': SimpleNamespace(TimeoutError=TimeoutError)}),
              patch('csl_nats_check.asyncio.sleep', AsyncMock())):
            result = await check(self.client, agent='worker')
        self.assertEqual(attempts[0], attempts[2])
        self.assertEqual(attempts[1], attempts[3])
        self.assertEqual({entry['id'] for entry in attempts}, {attempts[0]['id']})
        self.assertEqual(result['agents'][0]['times'], {'queued': 'a', 'acked': 'b'})
        self.assertEqual(result['agents'][0]['state'], 'replied')
