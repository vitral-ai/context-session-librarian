"""Client protocol tests for owner CSL communications."""

from argparse import ArgumentParser
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from csl_bridge_store import BridgeError
from csl_comms import (add_commands, channel, change_registry_channel, decide_channel_request,
                      list_channel_requests, list_registry_channels)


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


class ChannelRegistryTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.record = {'a': 'worker-a', 'b': 'worker-b', 'created_by': 'worker-b',
                       'opened_by': 'worker-b', 'opened_at': '2026-12-06T03:00:00Z', 'state': 'open'}
        self.client = Mock(agent='worker-b', comms_channels_v1=True, comms_channel_requests_v1=True,
                           request=AsyncMock(return_value=self.record))
        self.pending = {'request_id': 'worker-a.worker-b.fixture-token', 'a': 'worker-a', 'b': 'worker-b',
                        'created_by': 'worker-b', 'recipient': 'worker-a', 'state': 'pending',
                        'requested_at': '2026-12-06T03:00:00Z', 'expires_at': '2026-12-07T03:00:00Z'}

    async def test_create_and_remove_use_authenticated_registry(self):
        self.assertEqual(await change_registry_channel(self.client, 'worker-b', 'worker-a', remove=False),
                         self.record)
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.channels', {'action': 'create', 'a': 'worker-b', 'b': 'worker-a'},
        ))
        self.client.request.return_value = dict(self.record, state='closed')
        await change_registry_channel(self.client, 'worker-a', 'worker-b', remove=True)
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.channels', {'action': 'remove', 'a': 'worker-a', 'b': 'worker-b'},
        ))
        self.client.request.return_value = dict(self.record, b='other-worker')
        with self.assertRaisesRegex(BridgeError, 'not confirmed'):
            await change_registry_channel(self.client, 'worker-a', 'worker-b', remove=False)

    async def test_created_by_is_exact_and_owner_uses_admin(self):
        self.client.request.return_value = {'channels': [self.record]}
        self.assertEqual(await list_registry_channels(self.client, 'worker-b', owner=True), [self.record])
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.admin', {'action': 'comms-channels', 'channel_action': 'list', 'created_by': 'worker-b'},
        ))
        with self.assertRaisesRegex(BridgeError, 'outside the creator filter'):
            await list_registry_channels(self.client, 'worker-a')
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.channels', {'action': 'list', 'created_by': 'worker-a'},
        ))

    async def test_owner_mutates_registry_then_checks_both_directions(self):
        with patch('csl_nats_check.check', new_callable=AsyncMock) as check:
            async def probe(client, *, agent, directional_from):
                self.assertNotEqual(agent, directional_from)
                return {'agents': [{'agent': agent, 'state': 'replied'}]}
            check.side_effect = probe
            self.assertEqual(await channel(self.client, 'worker-b', 'worker-a', remove=False),
                             [True, True])
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.admin', {'action': 'comms-channels', 'channel_action': 'create', 'a': 'worker-b', 'b': 'worker-a'},
        ))
        self.assertEqual(check.await_count, 2)

    async def test_missing_capability_stops_before_mutation(self):
        self.client.comms_channels_v1 = False
        with self.assertRaisesRegex(BridgeError, 'does not support'):
            await change_registry_channel(self.client, 'worker-a', 'worker-b', remove=False)
        self.client.request.assert_not_awaited()

    async def test_legacy_registry_cannot_open_without_consent_support(self):
        self.client.comms_channel_requests_v1 = False
        with self.assertRaisesRegex(BridgeError, 'does not support channel consent'):
            await change_registry_channel(self.client, 'worker-a', 'worker-b', remove=False)
        self.client.request.assert_not_awaited()

    async def test_pending_is_confirmed_without_claiming_channel_open(self):
        self.client.request.return_value = self.pending
        self.assertEqual(await change_registry_channel(self.client, 'worker-b', 'worker-a', remove=False),
                         self.pending)
        self.client.request.return_value = dict(self.pending, recipient='unrelated')
        with self.assertRaisesRegex(BridgeError, 'invalid consent'):
            await change_registry_channel(self.client, 'worker-b', 'worker-a', remove=False)

    async def test_accept_and_decline_preserve_opaque_request_id(self):
        request = self.pending['request_id']
        self.client.agent = 'worker-a'
        self.client.request.return_value = dict(self.record, opened_by='worker-a')
        accepted = await decide_channel_request(self.client, 'accept', request)
        self.assertEqual((accepted['created_by'], accepted['opened_by']), ('worker-b', 'worker-a'))
        self.assertEqual(self.client.request.await_args.args, ('ctl.channels', {'action': 'accept', 'request_id': request}))
        self.client.request.return_value = dict(self.pending, state='declined')
        self.assertEqual((await decide_channel_request(self.client, 'decline', request))['state'], 'declined')
        self.assertEqual(self.client.request.await_args.args, ('ctl.channels', {'action': 'decline', 'request_id': request}))

    async def test_pending_request_status_is_agent_scoped(self):
        self.client.request.return_value = {'requests': [self.pending]}
        self.assertEqual(await list_channel_requests(self.client), [self.pending])
        self.client.agent = 'unrelated'
        with self.assertRaisesRegex(BridgeError, 'outside the caller scope'):
            await list_channel_requests(self.client)
        self.assertEqual(await list_channel_requests(self.client, owner=True), [self.pending])
