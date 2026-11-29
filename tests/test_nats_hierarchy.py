import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from csl_bridge_store import BridgeError
from csl_nats_hierarchy import (INSTRUCTIONS, Hierarchy, HierarchySubscription, has_instructions,
                                install_instructions, instruction_path)


class InstructionTests(unittest.TestCase):
    def test_insert_preserves_existing_bytes_mode_and_repeat_does_not_rewrite(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'AGENTS.md'
            before = b'\xef\xbb\xbf# Existing instructions\r\n\r\nKeep this text.\r\n'
            path.write_bytes(before)
            path.chmod(0o640)
            with patch('csl_nats_hierarchy.instruction_path', return_value=path):
                install_instructions()
            after = path.read_bytes()
            self.assertTrue(has_instructions(after))
            self.assertTrue(after.startswith(b'\xef\xbb\xbf' + INSTRUCTIONS.replace(b'\n', b'\r\n')))
            self.assertTrue(after.endswith(before[3:]))
            original = path.stat()
            with patch('csl_nats_hierarchy.instruction_path', return_value=path):
                install_instructions()
            self.assertEqual(path.read_bytes(), after)
            self.assertEqual(path.stat().st_ino, original.st_ino)
            self.assertEqual(path.stat().st_mode & 0o777, 0o640)

    def test_missing_file_is_private_and_symlink_is_never_followed(self):
        with TemporaryDirectory() as directory:
            target = Path(directory) / 'AGENTS.md'
            with patch('csl_nats_hierarchy.instruction_path', return_value=target):
                install_instructions()
            self.assertEqual(target.read_bytes(), INSTRUCTIONS)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)
            link = Path(directory) / 'linked.md'
            link.symlink_to(target)
            with (patch('csl_nats_hierarchy.instruction_path', return_value=link), self.assertRaises(OSError)):
                install_instructions()
            self.assertTrue(link.is_symlink())
            self.assertEqual(target.read_bytes(), INSTRUCTIONS)

    def test_default_codex_file_is_the_only_path_even_with_native_overrides(self):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            with patch.dict(os.environ, {'HOME': directory, 'CODEX_HOME': str(home / 'codex'),
                                         'CLAUDE_CONFIG_DIR': str(home / 'claude')}):
                (home / '.codex').mkdir()
                override = home / '.codex/AGENTS.override.md'
                override.write_bytes(b'Owner override\n')
                self.assertEqual(instruction_path(), home / '.codex/AGENTS.md')
                install_instructions()
                self.assertTrue(has_instructions(instruction_path().read_bytes()))
            self.assertEqual(override.read_bytes(), b'Owner override\n')
            self.assertFalse((home / 'claude').exists())
            self.assertFalse((home / 'codex').exists())
            self.assertFalse((home / '.claude').exists())

    def test_fenced_example_is_not_an_active_hierarchy_section(self):
        self.assertFalse(has_instructions(b'```markdown\n' + INSTRUCTIONS + b'```\n'))
        self.assertTrue(has_instructions(b'# Other instructions\n\n' + INSTRUCTIONS))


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

    async def test_large_document_installs_only_after_final_utf8_page(self):
        self.document.install(1, '# Previous')
        first = 'á' * 23_000
        second = 'ñ' * 23_000
        self.client.request.side_effect = [
            {'revision': 2, 'markdown': first, 'next_offset': 46_000},
            {'revision': 2, 'markdown': second},
        ]
        subscription = HierarchySubscription(self.client, self.document)
        await subscription.refresh()
        self.assertEqual(self.document.current(), 1)
        await subscription.refresh()
        self.client.request.assert_awaited_with('ctl.hierarchy', {'revision': 2, 'offset': 46_000})
        self.assertTrue(self.path.read_text().startswith(first + second))
        self.assertEqual(self.document.current(), 2)
        self.assertFalse(subscription.pending)

    async def test_changed_revision_discards_partial_snapshot(self):
        self.document.install(1, '# Previous')
        self.client.request.side_effect = [
            {'revision': 2, 'markdown': 'Á', 'next_offset': 2},
            {'revision': 3, 'restart': True},
            {'revision': 3, 'markdown': '# New'},
        ]
        subscription = HierarchySubscription(self.client, self.document)
        await subscription.refresh()
        await subscription.refresh()
        self.assertEqual(self.document.current(), 1)
        await subscription.refresh()
        self.client.request.assert_awaited_with('ctl.hierarchy', {'revision': 1})
        self.assertTrue(self.path.read_text().startswith('# New'))
        self.assertEqual(self.document.current(), 3)

    async def test_invalid_offset_does_not_move_revision(self):
        self.document.install(1, '# Previous')
        self.client.request.return_value = {'revision': 2, 'markdown': 'Á', 'next_offset': 1}
        with self.assertRaisesRegex(BridgeError, 'page offset'):
            await HierarchySubscription(self.client, self.document).refresh()
        self.assertEqual(self.document.current(), 1)

    def test_stale_and_other_tenant_responses_cannot_replace_file(self):
        self.document.install(4, '# Current')
        self.document.install(3, '# Earlier')
        self.assertIn('# Current', self.path.read_text())
        with self.assertRaises(BridgeError):
            Hierarchy(self.path, 'other').install(5, '# Other')
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
