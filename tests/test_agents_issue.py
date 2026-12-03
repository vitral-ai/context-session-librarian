"""Laptop onboarding through delegated `issue` (slice 5 items 6/7). Fake credentials only."""
from contextlib import redirect_stdout
import io
import json
import os
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock
import uuid

from codex_sessions import main
import csl_nats_enrollment as enrollment

FAKE_SEED = 'SUAFAKEFAKEFAKESEEDCANARY7F3E'
FAKE_JWT = 'eyFAKE.jwt.CANARY'
SESSION = str(uuid.uuid4())


class IssueTests(unittest.TestCase):
    def setUp(self):
        handle = tempfile.NamedTemporaryFile('w', suffix='.json', delete=False)
        launcher = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'csl')
        handle.write(json.dumps({'launcher': launcher}))
        handle.close()
        self.metadata = handle.name
        self.addCleanup(os.unlink, handle.name)

    def run_issue(self, checks, install=None, cli=('--cli', 'claude', '--session', SESSION)):
        sent, installs = [], []
        replies = iter([{'jwt': FAKE_JWT, 'seed': FAKE_SEED, 'test_id': 't-1', 'expires_at': 'x', 'issued_at': 'y'},
                        *(state if isinstance(state, dict) else {'id': 't-1', 'state': state} for state in checks)])

        async def session(path, creds, operation):
            client = SimpleNamespace()

            async def request(op, body, **_):
                sent.append((op, body))
                return next(replies)
            client.request = request
            return await operation(client)

        def install_issued(*arguments):
            installs.append(arguments)
            return install or {'state': 'ready', 'step': 'onboarded'}

        out = io.StringIO()
        argv = ['agents', 'onboard', 'lap1', '--machine', 'laptop', *cli,
                '--coordinator', 'lead', '--role', 'worker', '--delivery', 'immediate',
                '--delegate-creds', '/d', '--nats-config', '/c', '--metadata', self.metadata]
        with mock.patch('csl_agents_ops.delegate_session', session), \
                mock.patch('csl_nats_machine.install_issued', install_issued, create=True), \
                mock.patch.object(enrollment, 'ISSUE_POLL_SECONDS', 0), redirect_stdout(out):
            try:
                main(argv)
                status = 0
            except SystemExit as exit_:
                status = exit_.code
        return status, out.getvalue(), sent, installs

    def test_issue_install_ack(self):
        status, out, sent, installs = self.run_issue(['pending', 'acked'])
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(out), {'state': 'onboarded', 'name': 'lap1', 'test_id': 't-1'})
        self.assertEqual(sent[0], ('delegated', {'action': 'issue', 'name': 'lap1', 'cli': 'claude', 'machine': 'laptop',
                                                 'role': 'worker', 'coordinator': 'lead', 'pairs': [],
                                                 'session': SESSION, 'delivery': 'immediate'}))
        self.assertEqual([body['action'] for _, body in sent[1:]], ['issue-check', 'issue-check'])
        self.assertEqual(installs[0][2:], ('lap1', 'claude', SESSION, FAKE_JWT, FAKE_SEED))
        self.assertNotIn('CANARY', out)

    def test_fork_marks_issue_request(self):
        sent = []
        replies = iter([{'jwt': FAKE_JWT, 'seed': FAKE_SEED, 'test_id': 't-1'}, {'id': 't-1', 'state': 'acked'}])

        async def session(path, creds, operation):
            async def request(op, body, **_):
                sent.append(body)
                return next(replies)
            return await operation(SimpleNamespace(request=request))

        args = SimpleNamespace(owner_creds=None, nats_config='/c', delegate_creds='/d', metadata=self.metadata,
                               role=None, delivery=None)
        with mock.patch('csl_agents_ops.delegate_session', session), \
                mock.patch('csl_nats_machine.install_issued', lambda *a: {'state': 'ready', 'step': 'onboarded'},
                           create=True), mock.patch.object(enrollment, 'ISSUE_POLL_SECONDS', 0):
            result = enrollment.issue_onboard(args, {'name': 'new1', 'cli': 'claude', 'machine': 'laptop',
                                                     'thread': SESSION, 'coordinator': 'lead', 'pairs': [],
                                                     'forked_from': 'src1'})
        self.assertEqual(result['state'], 'onboarded')
        self.assertEqual(sent[0]['forked_from'], 'src1')

    def test_abandoned_reports_cleanup(self):
        status, out, _, _ = self.run_issue(['abandoned'])
        self.assertIn('test_ack', str(status))
        result = json.loads(out)
        self.assertIn('owner cleanup needed: csl agents offboard lap1', result['detail'])
        self.assertNotIn('CANARY', out)

    def test_install_failure_reports_step_and_cleanup(self):
        status, out, sent, _ = self.run_issue([], install={'state': 'failed', 'step': 'hook_entries'})
        self.assertIn('hook_entries', str(status))
        self.assertEqual(len(sent), 1)
        self.assertNotIn('CANARY', out)

    def test_rolled_back_install_aborts_the_issue(self):
        status, out, sent, _ = self.run_issue([{'state': 'aborted', 'step': 'complete'}],
                                              install={'state': 'failed', 'step': 'local_binding', 'rolled_back': True})
        self.assertIn('local_binding', str(status))
        self.assertEqual(sent[1], ('delegated', {'action': 'issue-abort', 'name': 'lap1', 'session': SESSION, 'id': 't-1'}))
        self.assertIn('nothing left behind', json.loads(out)['detail'])
        self.assertNotIn('CANARY', out)

    def test_refused_abort_still_names_owner_cleanup(self):
        status, out, sent, _ = self.run_issue([{'state': 'failed', 'step': 'validate'}],
                                              install={'state': 'failed', 'step': 'local_binding', 'rolled_back': True})
        self.assertEqual(len(sent), 2)
        self.assertIn('owner cleanup needed', json.loads(out)['detail'])

    def test_shell_launcher_refused_before_issue(self):
        wrapper = tempfile.NamedTemporaryFile('w', delete=False)
        wrapper.write('#!/bin/sh\nexec python3 csl "$@"\n')
        wrapper.close()
        self.addCleanup(os.unlink, wrapper.name)
        with open(self.metadata, 'w') as handle:
            handle.write(json.dumps({'launcher': wrapper.name}))
        status, _, sent, installs = self.run_issue(['acked'])
        self.assertIn('not a Python script', str(status))
        self.assertEqual((sent, installs), ([], []))

    def test_laptop_offboard_removes_local_pieces(self):
        sent, removed = [], []

        async def session(path, creds, operation):
            async def request(op, body, **_):
                sent.append((op, body))
                return {'state': 'offboarded', 'step': 'complete'}
            return await operation(SimpleNamespace(request=request))

        out = io.StringIO()
        argv = ['agents', 'offboard', 'lap1', '--delegate-creds', '/d', '--nats-config', '/c', '--metadata', self.metadata]
        with mock.patch('csl_agents_ops.delegate_session', session), \
                mock.patch('csl_nats_machine.discard_issued', lambda *a: removed.append(a) or []), redirect_stdout(out):
            main(argv)
        self.assertEqual(sent, [('delegated', {'action': 'offboard', 'name': 'lap1'})])
        self.assertEqual(removed[0][2], 'lap1')
        self.assertEqual(json.loads(out.getvalue())['local'], 'removed')

    def test_offboard_needs_one_route(self):
        argv = ['agents', 'offboard', 'lap1', '--nats-config', '/c', '--metadata', self.metadata]
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(SystemExit, 'one of --owner-creds or --delegate-creds'):
            main(argv)

    def test_missing_metadata_refused_before_issue(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('CSL_NATS_MACHINE_CONFIG', None)
            argv = ['agents', 'onboard', 'lap1', '--machine', 'laptop', '--cli', 'claude', '--session', SESSION,
                    '--coordinator', 'lead', '--delegate-creds', '/d', '--nats-config', '/c']
            with mock.patch('csl_agents_ops.delegate_session') as session, redirect_stdout(io.StringIO()), \
                    mock.patch('csl_nats_machine.install_issued', lambda *a: {}, create=True):
                with self.assertRaisesRegex(SystemExit, 'CSL_NATS_MACHINE_CONFIG'):
                    main(argv)
            session.assert_not_called()

    def test_missing_installer_refused_before_issue(self):
        import types

        import csl_nats_drain  # noqa: F401  (parser imports stay cached; only the installer import sees the stub)

        argv = ['agents', 'onboard', 'lap1', '--machine', 'laptop', '--cli', 'claude', '--session', SESSION,
                '--coordinator', 'lead', '--delegate-creds', '/d', '--nats-config', '/c', '--metadata', self.metadata]
        with mock.patch.dict(sys.modules, {'csl_nats_machine': types.ModuleType('csl_nats_machine')}), \
                mock.patch('csl_agents_ops.delegate_session') as session, redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(SystemExit, 'cannot install issued credentials'):
                main(argv)
        session.assert_not_called()

    def test_codex_refused_before_issue(self):
        status, _, sent, installs = self.run_issue(['acked'], cli=('--cli', 'codex', '--thread', SESSION))
        self.assertIn('claude only', str(status))
        self.assertEqual((sent, installs), ([], []))

    def test_real_installer_signature(self):
        import inspect

        import csl_nats_machine

        self.assertEqual(list(inspect.signature(csl_nats_machine.install_issued).parameters),
                         ['metadata_path', 'config_path', 'name', 'cli', 'session', 'jwt', 'seed'])

if __name__ == '__main__':
    unittest.main()
