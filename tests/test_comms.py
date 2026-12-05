"""Client protocol tests for owner CSL communications."""

from argparse import ArgumentParser
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from csl_bridge_store import BridgeError
from csl_comms import add_commands, channel


class ChannelTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = Mock()
        self.client.request = AsyncMock()

    async def test_allow_checks_both_directions(self):
        async def check_endpoint(client, *, agent, directional_from):
            self.assertIs(client, self.client)
            self.assertNotEqual(agent, directional_from)
            return {'agents': [{'agent': agent, 'state': 'replied'}]}

        self.client.request.return_value = {'a': 'worker-a', 'b': 'worker-b', 'allowed': True}
        with patch('csl_nats_check.check', side_effect=check_endpoint) as check:
            self.assertEqual(await channel(self.client, 'worker-a', 'worker-b', remove=False), [True, True])
        self.client.request.assert_awaited_once()
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.admin', {'action': 'pairs', 'pair_action': 'allow', 'a': 'worker-a', 'b': 'worker-b'},
        ))
        self.assertEqual({(call.kwargs['directional_from'], call.kwargs['agent'])
                          for call in check.await_args_list}, {('worker-a', 'worker-b'), ('worker-b', 'worker-a')})

    async def test_directional_receipt_lookup_keeps_the_exact_pair_and_id(self):
        from csl_nats_check import check
        try:
            import nats  # noqa: F401
        except ImportError:
            self.skipTest('Optional NATS SDK is absent')

        async def request(operation, body, **options):
            self.assertEqual(operation, 'ctl.admin')
            self.assertEqual(body, {'action': 'comms-channel-check', 'from': 'worker-a',
                                    'to': 'worker-b', 'id': body['id']})
            state = 'queued' if self.client.request.await_count == 1 else 'replied'
            return {'id': body['id'], 'state': state}

        self.client.request.side_effect = request
        result = await check(self.client, agent='worker-b', directional_from='worker-a')
        self.assertEqual(result['agents'][0]['state'], 'replied')
        first, second = [call.args[1] for call in self.client.request.await_args_list]
        self.assertEqual(first, second)

    async def test_remove_checks_two_directions_and_refuses_pending(self):
        self.client.request.side_effect = [
            {'a': 'worker-a', 'b': 'worker-b', 'allowed': False},
            {'from': 'worker-a', 'to': 'worker-b', 'allowed': False, 'pending': False},
            {'from': 'worker-b', 'to': 'worker-a', 'allowed': False, 'pending': True},
        ]
        with patch('csl_nats_check.check') as check:
            self.assertEqual(await channel(self.client, 'worker-a', 'worker-b', remove=True), [True, False])
        check.assert_not_called()
        requests = [call.args[1] for call in self.client.request.await_args_list]
        self.assertEqual(requests, [
            {'action': 'pairs', 'pair_action': 'deny', 'a': 'worker-a', 'b': 'worker-b'},
            {'action': 'comms-channel-check', 'from': 'worker-a', 'to': 'worker-b'},
            {'action': 'comms-channel-check', 'from': 'worker-b', 'to': 'worker-a'},
        ])

    async def test_bad_pair_readback_does_not_probe(self):
        self.client.request.return_value = {'a': 'worker-b', 'b': 'worker-a', 'allowed': True}
        with patch('csl_nats_check.check') as check:
            with self.assertRaisesRegex(BridgeError, 'not confirmed'):
                await channel(self.client, 'worker-a', 'worker-b', remove=False)
        check.assert_not_called()

    async def test_probe_failure_preserves_confirmed_pair_result(self):
        self.client.request.return_value = {'a': 'worker-a', 'b': 'worker-b', 'allowed': True}
        with patch('csl_nats_check.check', side_effect=[
            {'agents': [{'agent': 'worker-b', 'state': 'replied'}]}, OSError(),
        ]):
            first, second = await channel(self.client, 'worker-a', 'worker-b', remove=False)
        self.assertTrue(first)
        self.assertIsInstance(second, OSError)

    def test_cli_rejects_same_endpoint_before_transport(self):
        parser = ArgumentParser()
        add_commands(parser.add_subparsers(required=True))
        args = parser.parse_args(['comms', 'channel', 'worker-a', 'worker-a',
                                  '--owner-creds', '/fixture/owner', '--nats-config', '/fixture/nats'])
        with patch('csl_comms.run_owner') as run, self.assertRaisesRegex(SystemExit, 'distinct'):
            args.func(args)
        run.assert_not_called()
