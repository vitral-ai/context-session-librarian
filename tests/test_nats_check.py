import json
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from csl_bridge_store import BridgeError
from csl_nats import ControlRejected, receive_one
from csl_nats_check import check, readiness


class CheckTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.message_id = str(uuid.uuid4())
        self.envelope = {'v': 1, 'id': self.message_id, 'kind': 'check', 'from': 'csl-control',
                         'to': 'worker', 'body': 'CSL delivery check.', 'urgency': 'normal'}
        self.message = SimpleNamespace(subject='csl.vi.agent.worker.inbox',
                                       reply='$JS.ACK.CSL_MSG.agent-worker.1.42.2.1234.0',
                                       data=json.dumps(self.envelope).encode(), ack_sync=AsyncMock())
        self.client = SimpleNamespace(root='csl.vi', agent='worker', consumer='agent-worker',
                                      receipt=AsyncMock(), request=AsyncMock())
        self.deliver = Mock(side_effect=AssertionError('No native delivery for checks'))

    async def test_auto_reply_and_acks_without_native_delivery(self):
        steps = []
        self.client.receipt.side_effect = lambda _id, state: steps.append(state)
        self.client.request.side_effect = lambda verb, body: steps.append(verb) or body
        self.message.ack_sync.side_effect = lambda **_: steps.append('jetstream')
        self.assertTrue(await receive_one(self.client, None, self.message, self.deliver, check_probe=lambda: None))
        self.assertEqual(steps, ['delivered', 'acked', 'ctl.check_result', 'jetstream'])
        self.client.request.assert_awaited_once_with('ctl.check_result', {'id': self.message_id, 'state': 'replied'})
        self.deliver.assert_not_called()

    async def test_unloaded_binding_reports_missing_step_and_no_acked_timestamp(self):
        self.client.request.return_value = {'id': self.message_id, 'state': 'failed'}
        await receive_one(self.client, None, self.message, self.deliver, check_probe=lambda: 'agent_not_loaded')
        self.client.receipt.assert_awaited_once_with(self.message_id, 'delivered')
        self.client.request.assert_awaited_once_with('ctl.check_result',
            {'id': self.message_id, 'state': 'failed', 'step': 'agent_not_loaded'})

    async def test_forged_or_wrong_route_check_is_rejected_without_side_effects(self):
        for replacement in ({'from': 'other'}, {'to': 'wrong'}, {'body': 'ordinary content'}):
            with self.subTest(replacement=replacement), self.assertRaises(BridgeError):
                self.message.data = json.dumps(dict(self.envelope, **replacement)).encode()
                await receive_one(self.client, None, self.message, self.deliver, check_probe=Mock())
        self.client.receipt.assert_not_awaited()
        self.message.ack_sync.assert_not_awaited()

    def test_provider_readiness_is_session_bound(self):
        thread = str(uuid.uuid4())
        connector = SimpleNamespace(agents={'worker': thread}, store=SimpleNamespace(agents=lambda: {'worker': thread}),
                                    current=Mock(return_value={'thread_id': thread, 'status': 'idle'}))
        self.assertIsNone(readiness(connector, 'worker', {'session': thread}))
        self.assertEqual(readiness(connector, 'worker', {'session': str(uuid.uuid4())}), 'agent_not_loaded')
        with patch('csl_bridge_claude_notify.endpoint') as endpoint:
            self.assertIsNone(readiness(connector, 'worker', {
                'cli': 'claude', 'session': thread, 'claude_config': '/fixture',
            }))
            endpoint.assert_called_once_with('/fixture', thread)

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
