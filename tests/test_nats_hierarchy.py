from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from csl_bridge_store import BridgeError
from csl_nats_hierarchy import Hierarchy, HierarchySubscription


class HierarchyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'agent-notes' / 'AGENTS-HIERARCHY.md'
        self.document = Hierarchy(self.path, 'vi')
        self.subject = 'csl.vi.agent.worker.wake'
        self.connection = SimpleNamespace(subscribe=AsyncMock(), flush=AsyncMock())
        self.client = SimpleNamespace(root='csl.vi', agent='worker', connection=self.connection, request=AsyncMock())

    async def test_fetch_hints_revision_race_and_reconnect(self):
        subscription = HierarchySubscription(self.client, self.document)
        await subscription.start()
        self.assertEqual(self.connection.subscribe.call_args.args, (self.subject,))
        hint = self.connection.subscribe.call_args.kwargs['cb']

        async def fetch(operation, body):
            if not body:
                await hint(SimpleNamespace(subject=self.subject, data=b'{"hierarchy_revision": 2}'))
                return {'revision': 1, 'markdown': '# First'}
            return {'revision': 2, 'markdown': '# Second'}

        self.client.request.side_effect = fetch
        await subscription.refresh()
        self.assertTrue(subscription.pending)
        await subscription.refresh()
        self.assertFalse(subscription.pending)
        self.assertEqual(self.document.current(), 2)
        self.assertIn('# Second', self.path.read_text())

        await hint(SimpleNamespace(subject=self.subject, data=b'{"count": 1}'))
        await hint(SimpleNamespace(subject='csl.vi.agent.other.wake', data=b'{"hierarchy_revision": 3}'))
        await subscription.refresh()
        self.assertEqual(self.client.request.await_count, 2)
        self.client.request.side_effect = None
        self.client.request.return_value = {'revision': 2}
        mtime = self.path.stat().st_mtime_ns
        await HierarchySubscription(self.client, Hierarchy(self.path, 'vi')).refresh()
        self.client.request.assert_awaited_with('ctl.hierarchy', {'revision': 2})
        self.assertEqual(self.path.stat().st_mtime_ns, mtime)

    async def test_recovery_repairs_a_missed_wake_on_the_same_connection(self):
        self.client.request.side_effect = [
            {'revision': 1, 'markdown': '# First'},
            {'revision': 2, 'markdown': '# New without a wake'},
        ]
        subscription = HierarchySubscription(self.client, self.document)
        await subscription.refresh()
        self.assertFalse(subscription.pending)
        await subscription.refresh(reconcile=True)
        self.client.request.assert_awaited_with('ctl.hierarchy', {'revision': 1})
        self.assertEqual(self.document.current(), 2)

    async def test_entire_encoded_response_is_bounded(self):
        self.client.request.return_value = {'revision': 1, 'markdown': '\n' * (40 * 1024) + '# Heading'}
        with self.assertRaisesRegex(BridgeError, '64 KiB'):
            await HierarchySubscription(self.client, self.document).refresh()
        self.assertFalse(self.path.exists())

    def test_stale_and_other_tenant_responses_cannot_replace_file(self):
        self.document.install(4, '# Current')
        self.document.install(3, '# Earlier')
        self.assertIn('# Current', self.path.read_text())
        with self.assertRaises(BridgeError):
            Hierarchy(self.path, 'other').install(5, '# Other')
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
