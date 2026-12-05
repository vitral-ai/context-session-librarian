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

    async def test_allow_and_deny_confirm_both_endpoints(self):
        async def check_endpoint(client, *, agent, owner):
            self.assertIs(client, self.client)
            self.assertTrue(owner)
            return {'agents': [{'agent': agent, 'state': 'replied'}]}

        for remove in (False, True):
            self.client.request.reset_mock()
            self.client.request.return_value = {'a': 'worker-a', 'b': 'worker-b', 'allowed': not remove}
            with patch('csl_nats_check.check', side_effect=check_endpoint) as check:
                self.assertEqual(await channel(self.client, 'worker-a', 'worker-b', remove=remove),
                                 ['worker-a', 'worker-b'])
            self.client.request.assert_awaited_once()
            self.assertEqual(self.client.request.await_args.args, (
                'ctl.admin', {'action': 'pairs', 'pair_action': 'deny' if remove else 'allow',
                              'a': 'worker-a', 'b': 'worker-b'},
            ))
            self.assertEqual({call.kwargs['agent'] for call in check.await_args_list},
                             {'worker-a', 'worker-b'})

    async def test_bad_pair_readback_does_not_probe(self):
        self.client.request.return_value = {'a': 'worker-b', 'b': 'worker-a', 'allowed': True}
        with patch('csl_nats_check.check') as check:
            with self.assertRaisesRegex(BridgeError, 'not confirmed'):
                await channel(self.client, 'worker-a', 'worker-b', remove=False)
        check.assert_not_called()

    async def test_probe_failure_preserves_confirmed_pair_result(self):
        self.client.request.return_value = {'a': 'worker-a', 'b': 'worker-b', 'allowed': True}
        with patch('csl_nats_check.check', side_effect=[
            {'agents': [{'agent': 'worker-a', 'state': 'replied'}]}, OSError(),
        ]):
            self.assertEqual(await channel(self.client, 'worker-a', 'worker-b', remove=False), ['worker-a'])

    def test_cli_rejects_same_endpoint_before_transport(self):
        parser = ArgumentParser()
        add_commands(parser.add_subparsers(required=True))
        args = parser.parse_args(['comms', 'channel', 'worker-a', 'worker-a',
                                  '--owner-creds', '/fixture/owner', '--nats-config', '/fixture/nats'])
        with patch('csl_comms.run_owner') as run, self.assertRaisesRegex(SystemExit, 'distinct'):
            args.func(args)
        run.assert_not_called()
