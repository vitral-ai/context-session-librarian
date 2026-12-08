from contextlib import redirect_stdout
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import uuid

from codex_sessions import main
from csl_nats import Client


class EnrollmentTests(unittest.TestCase):
    thread = str(uuid.uuid4())
    path = Path('/private/vi.json')
    credential = Path('/private/owner.creds')

    def test_coordinator_onboard_uses_authenticated_subject_and_preserves_approval(self):
        reply = {'state': 'pending_approval', 'step': 'owner_approval', 'approval_line': 'csl agents onboard fixture'}
        request = AsyncMock(return_value=reply)
        client = SimpleNamespace(request=request, connection=SimpleNamespace(close=AsyncMock()))
        argv = ['agents', 'onboard', 'worker', '--cli', 'claude', '--machine', 'laptop', '--thread', self.thread,
                '--coordinator', 'alice', '--pairs', 'alice,bob', '--from', 'alice', '--nats-config', str(self.path)]
        with (patch('csl_nats_tools.config', return_value={}),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=client)),
              redirect_stdout(io.StringIO()) as stdout):
            self.assertEqual(main(argv), 0)
        self.assertEqual(json.loads(stdout.getvalue()), dict(reply, hierarchy='~/agent-notes/AGENTS-HIERARCHY.md'))
        request.assert_awaited_once_with('ctl.onboard', {
            'action': 'onboard', 'name': 'worker', 'cli': 'claude', 'machine': 'laptop',
            'thread': self.thread, 'coordinator': 'alice', 'pairs': ['alice', 'bob'],
        })

    def test_owner_onboard_allows_no_coordinator_or_preserving_existing(self):
        argv = ['agents', 'onboard', 'top-level', '--cli', 'codex', '--machine', 'laptop',
                '--thread', self.thread, '--nats-config', str(self.path), '--owner-creds', str(self.credential)]
        for flags, expected in (([], {}), (['--coordinator', 'none'], {'coordinator': 'none'})):
            with (patch('csl_nats_enrollment.call_owner', new_callable=AsyncMock) as call,
                  redirect_stdout(io.StringIO())):
                call.return_value = {'state': 'onboarded', 'step': 'complete'}
                self.assertEqual(main(argv + flags), 0)
                call.assert_awaited_once_with(self.path, self.credential, {
                    'action': 'onboard', 'name': 'top-level', 'cli': 'codex', 'machine': 'laptop',
                    'thread': self.thread, 'pairs': [], **expected,
                })

    def test_owner_rebind_passes_same_operation_id_without_automatic_retry(self):
        operation_id = str(uuid.uuid4())
        request = AsyncMock(side_effect=[{}, {'state': 'failed', 'step': 'fence_old_keys'}])
        client = SimpleNamespace(request=request, connection=SimpleNamespace(close=AsyncMock()))
        argv = ['agents', 'rebind', 'worker', '--from-machine', 'laptop', '--machine', 'threadripper',
                '--thread', self.thread, '--id', operation_id, '--nats-config', str(self.path),
                '--owner-creds', str(self.credential)]
        with (patch.dict(sys.modules, {'nats.errors': SimpleNamespace(Error=ConnectionError)}),
              patch('csl_nats_enrollment.config', return_value={'agents': {}, 'servers': ['first', 'second']}) as config,
              patch('csl_nats_enrollment.private_file', return_value=self.credential),
              patch.object(Client, 'connect', new=AsyncMock(return_value=client)) as connect,
              redirect_stdout(io.StringIO()) as stdout):
            with self.assertRaisesRegex(SystemExit, 'fence_old_keys'):
                main(argv)
        self.assertEqual(json.loads(stdout.getvalue()), {'state': 'failed', 'step': 'fence_old_keys'})
        config.assert_called_once_with(self.path, load_agents=False)
        connect.assert_awaited_once()
        self.assertEqual(connect.await_args.args[1], 'owner')
        request.assert_awaited_with('ctl.admin', {
            'action': 'rebind', 'name': 'worker', 'from_machine': 'laptop',
            'machine': 'threadripper', 'thread': self.thread, 'id': operation_id,
        }, timeout=90)

    def test_same_machine_owner_rebind_binds_source_and_retries_only_by_exact_id(self):
        operation_id, old = str(uuid.uuid4()), str(uuid.uuid4())
        argv = ['agents', 'rebind', 'worker', '--from-machine', 'laptop', '--machine', 'laptop',
                '--from-thread', old, '--thread', self.thread, '--id', operation_id,
                '--nats-config', str(self.path), '--owner-creds', str(self.credential)]
        with (patch('csl_nats_enrollment.call_owner', new_callable=AsyncMock) as call,
              redirect_stdout(io.StringIO())):
            call.return_value = {'state': 'pending', 'step': 'rebind_commit', 'id': operation_id}
            with self.assertRaisesRegex(SystemExit, 'Retry with the same --id'):
                main(argv)
            self.assertEqual(call.await_count, 1)
            expected = {'action': 'rebind', 'name': 'worker', 'from_machine': 'laptop',
                        'machine': 'laptop', 'from_thread': old, 'thread': self.thread, 'id': operation_id}
            call.assert_awaited_once_with(self.path, self.credential, expected)
            call.return_value = {'state': 'rebound', 'step': 'complete', 'id': operation_id}
            self.assertEqual(main(argv), 0)
            call.return_value['id'] = str(uuid.uuid4())
            with self.assertRaisesRegex(SystemExit, 'unexpected operation ID'):
                main(argv)
