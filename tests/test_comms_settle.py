from argparse import ArgumentParser
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from csl_bridge_store import BridgeError
from csl_comms import add_commands
from csl_comms_settle import select_channels, settle_request


class CommsSettleTests(IsolatedAsyncioTestCase):
    def setUp(self):
        parser = ArgumentParser()
        add_commands(parser.add_subparsers(required=True))
        self.parser = parser
        self.client = Mock(comms_settle_v1=True, request=AsyncMock(return_value={'held_count': 1}))

    def parse(self, *args):
        return self.parser.parse_args(['comms', *args, '--created-by', 'worker-a',
                                       '--from', 'worker-a', '--nats-config', '/fixture/nats'])

    def test_no_duration_means_indefinite_and_explicit_duration_is_seconds(self):
        with patch('csl_comms_settle.run_settle') as run:
            indefinite = self.parse('settle')
            indefinite.func(indefinite)
            run.assert_called_once_with(indefinite, 'settle')
            run.reset_mock()
            timed = self.parse('settle', '--for', '4h', '--renew')
            timed.func(timed)
            run.assert_called_once_with(timed, 'renew', ttl_seconds=14400)

    def test_dash_pair_must_resolve_to_one_exact_registry_pair(self):
        records = [{'a': 'aa-bb', 'b': 'cc'}, {'a': 'aa', 'b': 'bb-cc'}]
        with self.assertRaisesRegex(BridgeError, 'disambiguate'):
            select_channels(records, ['aa-bb-cc'])
        self.assertEqual(select_channels(records, ['aa-bb:cc']), [{'a': 'aa-bb', 'b': 'cc'}])

    async def test_creator_subset_only_passes_exact_open_pair(self):
        registry = [{'a': 'worker-a', 'b': 'worker-b', 'state': 'open'},
                    {'a': 'worker-a', 'b': 'worker-c', 'state': 'closed'}]
        with patch('csl_comms.list_registry_channels', AsyncMock(return_value=registry)):
            await settle_request(self.client, 'settle', 'worker-a', ['worker-a-worker-b'], ttl_seconds=7200)
            self.assertEqual(self.client.request.await_args.args, (
                'ctl.settle', {'action': 'settle', 'created_by': 'worker-a',
                               'channels': [{'a': 'worker-a', 'b': 'worker-b'}], 'ttl_seconds': 7200},
            ))
            with self.assertRaises(BridgeError):
                await settle_request(self.client, 'settle', 'worker-a', ['worker-a:worker-c'])
        self.client.request.assert_awaited_once()

    async def test_owner_status_uses_admin_and_no_selection_means_all(self):
        await settle_request(self.client, 'status', 'worker-a', [], owner=True)
        self.assertEqual(self.client.request.await_args.args, (
            'ctl.admin', {'action': 'comms-settle', 'settle_action': 'status', 'created_by': 'worker-a'},
        ))

    def test_resume_selects_exact_ids_and_disallows_overlap(self):
        first, second = ('b4cc3c04-610b-47e0-a4b7-98a0ee17e73d', '960cc323-0fa3-49d8-abbf-e4aaab434389')
        with patch('csl_comms_settle.run_settle') as run:
            args = self.parse('resume', '--deliver', first, '--drop', second)
            args.func(args)
            run.assert_called_once_with(args, 'resume', mode='select', deliver_ids=[first], drop_ids=[second])
            run.reset_mock()
            for flags in ((), ('--all', '--drop', first), ('--deliver', first, '--drop', first)):
                args = self.parse('resume', *flags)
                with self.assertRaises(SystemExit):
                    args.func(args)
            run.assert_not_called()
