from tempfile import TemporaryDirectory
from pathlib import Path
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from csl_bridge_store import BridgeError
from csl_move_flow import coordinate, move
from csl_nats_machine import read_private, write_private
from codex_sessions import build_parser


OPERATION = '1ecb0e3c-3b14-4cc8-97ef-bf6b6bfa0bbf'
SOURCE = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'
TARGET = '65763018-9fda-4c41-a27e-841a64bde823'
REQUEST = {'name': 'worker', 'thread': SOURCE, 'from_machine': 'laptop', 'machine': 'threadripper'}


class MoveFlowTests(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = root.name
        self.prepare = Mock(return_value={'state': 'ready', 'thread': TARGET})
        self.rebind = Mock(return_value={'id': OPERATION, 'state': 'rebound', 'step': 'complete'})
        self.rollback = Mock(return_value={'state': 'discarded'})
        self.finish = Mock(return_value=None)

    def attempt(self, request=REQUEST):
        return move(self.root, OPERATION, request, prepare=self.prepare, rebind=self.rebind,
                    rollback=self.rollback, finish=self.finish)

    def test_lost_rebind_response_keeps_exact_inputs_and_does_not_stop_source(self):
        bound = self.rebind.return_value
        self.rebind.side_effect = [TimeoutError, bound]
        self.assertEqual(self.attempt()['step'], 'rebind_unconfirmed')
        self.rollback.assert_not_called()
        self.finish.assert_not_called()
        with self.assertRaisesRegex(BridgeError, 'different inputs'):
            self.attempt(dict(REQUEST, name='another-worker'))
        self.assertEqual(self.attempt(), {'id': OPERATION, 'state': 'moved', 'thread': TARGET})
        self.assertEqual(self.rebind.call_args_list[0], self.rebind.call_args_list[1])
        self.assertEqual(self.rebind.call_args.args[0]['thread'], TARGET)
        self.prepare.assert_called_once()
        self.finish.assert_called_once()
        self.assertEqual(self.attempt()['state'], 'moved')
        self.finish.assert_called_once()

    def test_only_exact_pre_fence_receipt_allows_rollback(self):
        definitive = {'id': OPERATION, 'state': 'failed', 'step': 'pre_fence', 'source_resume_safe': True}
        self.rebind.side_effect = [dict(definitive, id=SOURCE), dict(definitive, source_resume_safe=1), definitive]
        self.rollback.side_effect = [{'state': 'pending', 'step': 'source_resume'}, {'state': 'discarded'}]
        for _ in range(2):
            self.assertEqual(self.attempt()['state'], 'pending')
        self.rollback.assert_not_called()
        self.assertEqual(self.attempt()['step'], 'source_resume')
        self.assertEqual(self.attempt(), {'id': OPERATION, 'state': 'failed', 'step': 'pre_fence'})
        self.assertEqual(self.rebind.call_count, 3)
        self.finish.assert_not_called()

    def test_target_owner_start_keeps_move_before_fence(self):
        self.prepare.return_value = {'state': 'owner_start', 'argv': ['claude', '--resume', TARGET]}
        self.assertEqual(self.attempt()['state'], 'owner_start')
        self.rebind.assert_not_called()
        self.rollback.assert_not_called()
        self.finish.assert_not_called()

    def test_owner_target_cleanup_remains_pending_without_a_confirmation(self):
        self.rebind.return_value = {'id': OPERATION, 'state': 'failed', 'step': 'pre_fence',
                                   'source_resume_safe': True}
        self.rollback.return_value = {'state': 'pending', 'step': 'owner_close_target', 'thread': TARGET}
        self.assertEqual(self.attempt(), {'id': OPERATION, 'state': 'pending', 'step': 'owner_close_target',
                                         'thread': TARGET})
        self.finish.assert_not_called()

    def test_full_package_and_source_check_finish_before_rebind(self):
        order = []

        def operation(name, result=None):
            def run(*_):
                order.append(name)
                return result
            return run

        result = coordinate(self.root, OPERATION, REQUEST,
                            export=operation('export', {'state': 'exported', 'bundle': 'fixture'}),
                            transfer=operation('transfer'),
                            stage=operation('stage', {'state': 'ready', 'thread': TARGET}),
                            verify=operation('verify source'),
                            rebind=operation('rebind', self.rebind.return_value),
                            rollback=self.rollback, finish=operation('stop source'))
        self.assertEqual(result['state'], 'moved')
        self.assertEqual(order, ['export', 'transfer', 'stage', 'verify source', 'rebind', 'stop source'])
        self.rollback.assert_not_called()

    def test_scanner_failure_keeps_only_safe_count_after_rollback_and_on_replay(self):
        expected = {'id': OPERATION, 'state': 'failed', 'step': 'export_secret_findings', 'count': 3}
        export = Mock(return_value={'state': 'failed', 'step': 'export_secret_findings',
                                    'count': 3, 'stderr': 'private output'})
        transfer = Mock()
        options = dict(export=export, transfer=transfer, stage=Mock(), verify=Mock(),
                       rebind=self.rebind, rollback=self.rollback, finish=self.finish)
        self.assertEqual(coordinate(self.root, OPERATION, REQUEST, **options), expected)
        self.assertEqual(coordinate(self.root, OPERATION, REQUEST, **options), expected)
        export.assert_called_once()
        self.rollback.assert_called_once()
        transfer.assert_not_called()
        self.rebind.assert_not_called()

    def test_opt_in_is_pinned_and_waits_for_exact_audit_before_prepare(self):
        actor = 'comms-orchestrator for owner'
        recorded = 'retain-secret-findings by ' + actor
        request = dict(REQUEST, retain_secret_findings=True, retention_actor=actor)
        self.prepare.side_effect = [{'state': 'busy', 'step': 'source_idle'},
                                    {'state': 'ready', 'thread': TARGET}]
        audit = Mock(side_effect=[BridgeError('unknown control operation'), recorded])
        options = dict(prepare=self.prepare, rebind=self.rebind, rollback=self.rollback,
                       finish=self.finish, audit=audit)
        self.assertEqual(move(self.root, OPERATION, request, **options),
                         {'id': OPERATION, 'state': 'pending', 'step': 'export_audit'})
        self.prepare.assert_not_called()
        self.assertEqual(move(self.root, OPERATION, request, **options)['step'], 'source_idle')
        journal = read_private(Path(self.root) / (OPERATION + '.json'))
        self.assertEqual((journal['request'], journal['audit']), (request, recorded))
        self.prepare.assert_called_once_with(OPERATION, dict(request, retention_audit=recorded))
        with self.assertRaisesRegex(BridgeError, 'different inputs'):
            move(self.root, OPERATION, REQUEST, **options)
        self.assertEqual(move(self.root, OPERATION, request, **options)['state'], 'moved')
        self.assertEqual(audit.call_count, 2)

    def test_direct_move_requires_matching_authenticated_audit_before_export(self):
        from csl_agents import _execute

        root = Path(self.root)
        operator = root / 'operator.json'
        write_private(operator, json.dumps({'local_root': str(root), 'ssh_alias': 'threadripper',
                                              'remote_helper': '/csl/csl_move_package.py'}))
        actor = 'comms-orchestrator for owner'
        audit = 'retain-secret-findings by ' + actor
        args = build_parser().parse_args([
            'agents', 'move', 'worker', '--to', 'threadripper', '--now-if-idle',
            '--nats-config', str(root/'vi.json'), '--move-config', str(operator),
            '--delegate-creds', str(root/'delegate.creds'), '--id', OPERATION,
            '--retain-secret-findings',
        ])
        binding = {'machine': 'laptop', 'thread': SOURCE, 'provider': 'codex', 'transcript': 'a' * 64}
        receipt = {'id': OPERATION, 'state': 'recorded', 'actor': actor, 'audit': audit}
        local = Mock(side_effect=[binding, {'state': 'busy', 'step': 'source_idle'}])
        control = AsyncMock(side_effect=[dict(receipt, id=SOURCE), receipt])
        with (patch.dict(sys.modules, {'nats.errors': SimpleNamespace(Error=OSError)}),
              patch('csl_move_operator.config'),
              patch('csl_move_operator.private_file'),
              patch('csl_move_operator.endpoint', local),
              patch('csl_move_operator.call_endpoint', return_value={'state': 'ready'}) as remote,
              patch('csl_move_operator.call_delegate', control),
              redirect_stdout(output := StringIO()), redirect_stderr(StringIO())):
            self.assertEqual(_execute(args), 0)
            local.assert_called_once()
            remote.assert_not_called()
            self.assertEqual(json.loads(output.getvalue().splitlines()[0])['step'], 'export_audit')
            self.assertEqual(_execute(args), 0)
        self.assertEqual(control.await_args.args[2], {
            'action': 'move-retain-findings', 'id': OPERATION, 'name': 'worker',
            'from_machine': 'laptop', 'machine': 'threadripper', 'thread': SOURCE, 'transcript': 'a' * 64,
        })
        self.assertEqual(remote.call_args.args[3]['action'], 'target_preflight')
        self.assertEqual(local.call_args.args[2]['plan']['retention_audit'], audit)
