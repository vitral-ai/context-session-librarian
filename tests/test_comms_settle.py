from argparse import ArgumentParser
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from csl_bridge_store import BridgeError
from csl_comms import add_commands
from csl_comms_settle import select_channels, settle_request, settle_response


class CommsSettleTests(IsolatedAsyncioTestCase):
    def setUp(self):
        parser = ArgumentParser()
        add_commands(parser.add_subparsers(required=True))
        self.parser = parser
        self.result = {'created_by': 'worker-a', 'held_count': 1, 'channels': []}
        self.client = Mock(agent='worker-a', comms_settle_v1=True, request=AsyncMock(return_value=self.result))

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

    async def test_latest_text_is_projected_only_for_creator_status(self):
        update = {'a': 'worker-a', 'b': 'worker-b', 'agent': 'worker-b',
                  'id': 'b4cc3c04-610b-47e0-a4b7-98a0ee17e73d', 'accepted_at': '2026-12-06T03:10:00Z',
                  'text': 'Fixture status'}
        held = {'id': update['id'], 'a': 'worker-a', 'b': 'worker-b', 'from': 'worker-b', 'to': 'worker-a',
                'accepted_at': update['accepted_at'], 'text': 'Held body must stay private'}
        self.client.request.return_value = dict(self.result, latest_status=[update], held=[held])
        self.assertEqual(await settle_request(self.client, 'status', 'worker-a', [], owner=True), self.result)
        self.assertEqual(await settle_request(self.client, 'status', 'worker-a', []),
                         dict(self.result, latest_status=[update]))
        self.client.agent = 'worker-b'
        self.assertEqual(await settle_request(self.client, 'status', 'worker-a', []), self.result)
        projected = await settle_request(self.client, 'held', 'worker-a', [], owner=True)
        self.assertEqual(projected['held'], [{key: value for key, value in held.items() if key != 'text'}])
        self.assertNotIn('latest_status', projected)

    def test_response_refuses_wrong_creator_or_an_unselected_channel(self):
        body = {'created_by': 'worker-a', 'channels': [{'a': 'worker-a', 'b': 'worker-b'}]}
        with self.assertRaisesRegex(BridgeError, 'out-of-scope'):
            settle_response(dict(self.result, created_by='worker-c'), 'status', body, show_latest=False)
        channel = {'a': 'worker-a', 'b': 'worker-c', 'held_count': 1, 'settled_at': '2026-12-06T03:10:00Z'}
        with self.assertRaisesRegex(BridgeError, 'out-of-scope'):
            settle_response(dict(self.result, channels=[channel]), 'status', body, show_latest=False)

    def test_resume_readback_cannot_claim_an_unrequested_drop(self):
        first, second = ('b4cc3c04-610b-47e0-a4b7-98a0ee17e73d', '960cc323-0fa3-49d8-abbf-e4aaab434389')
        body = {'created_by': 'worker-a', 'mode': 'select', 'deliver_ids': [first], 'drop_ids': [second]}
        self.assertEqual(settle_response(dict(self.result, delivered=[first], dropped=[second]),
                                         'resume', body, show_latest=False)['dropped'], [second])
        with self.assertRaisesRegex(BridgeError, 'out-of-scope'):
            settle_response(dict(self.result, dropped=[first]), 'resume', body, show_latest=False)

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
