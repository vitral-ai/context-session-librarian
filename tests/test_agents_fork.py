"""`csl agents fork` (slice 5 item 1): provisioned path and laptop local path. Fake credentials only."""
from contextlib import redirect_stdout
import io
import json
import os
import sys
import tempfile
import types
import unittest
from unittest import mock
import uuid

from codex_sessions import main
import csl_agents_fork as fork
import csl_nats_enrollment as enrollment

NEW = str(uuid.uuid4())


class Rejected(Exception):
    def __init__(self, code, message=''):
        super().__init__(message)
        self.code = code


class ForkTests(unittest.TestCase):
    def setUp(self):
        handle = tempfile.NamedTemporaryFile('w', suffix='.json', delete=False)
        handle.write('{}')
        handle.close()
        self.metadata = handle.name
        self.addCleanup(os.unlink, handle.name)

    def run_fork(self, replies, *, route='--owner-creds', extra=(), fork_local=None, issue=None):
        sent = []

        def send(body):
            sent.append(body)
            reply = replies(body)
            if isinstance(reply, Exception):
                raise reply
            return reply

        argv = ['agents', 'fork', 'src1', '--as', 'new1', route, '/c.creds', '--nats-config', '/n.json', *extra]
        out = io.StringIO()
        patches = [mock.patch.object(fork, 'runner', lambda args: send), mock.patch('csl_nats.ControlRejected', Rejected),
                   redirect_stdout(out)]
        if fork_local is not None:
            patches.append(mock.patch('csl_nats_machine.fork_local', fork_local, create=True))
        if issue is not None:
            patches.append(mock.patch.object(enrollment, 'issue_onboard', issue))
        for patch in patches:
            patch.__enter__()
        try:
            try:
                main(argv)
                status = 0
            except SystemExit as exit_:
                status = exit_.code
        finally:
            for patch in reversed(patches):
                patch.__exit__(None, None, None)
        return status, out.getvalue().splitlines(), sent

    def test_provisioned_fork_prints_result_and_open(self):
        def replies(body):
            if body['action'] == 'fork':
                return {'state': 'forked', 'id': NEW}
            if body['action'] == 'inspect':
                return {'name': 'new1', 'machine': 'threadripper', 'cli': 'claude', 'inspect': {}}
            return {'agents': []}
        status, lines, sent = self.run_fork(replies, extra=('--pairs', 'aa,bb'))
        self.assertEqual(status, 0)
        self.assertEqual(sent[0], {'action': 'fork', 'source': 'src1', 'name': 'new1', 'pairs': ['aa', 'bb']})
        self.assertEqual(json.loads(lines[0])['state'], 'forked')
        self.assertEqual(lines[1], f'open: claude --resume {NEW}')

    def test_failure_names_step(self):
        status, _, _ = self.run_fork(lambda body: {'state': 'failed', 'step': 'test_ack', 'detail': 'timeout'})
        self.assertIn('Fork failed at test_ack: timeout', str(status))

    def laptop_replies(self, cli='claude'):
        def replies(body):
            if body['action'] == 'fork':
                return {'state': 'failed', 'step': 'unprovisioned_machine'}
            if body['action'] == 'inspect':
                return {'name': body['name'], 'machine': 'laptop', 'cli': cli, 'inspect': {}}
            if body['action'] == 'status':
                return Rejected('forbidden', 'no status on this route')
            raise AssertionError(body)
        return replies

    def test_laptop_local_fork_then_issue(self):
        calls = []

        def fork_local(metadata, config, source, new):
            calls.append((str(metadata), str(config), source, new))
            return {'state': 'ready', 'step': 'forked', 'session': NEW}

        def issue(args, request, ack_wait):
            calls.append(request)
            calls.append(ack_wait)
            return {'state': 'onboarded', 'name': request['name'], 'test_id': 't1'}

        status, lines, _ = self.run_fork(self.laptop_replies(), route='--delegate-creds',
                                         extra=('--coordinator', 'lead', '--metadata', self.metadata),
                                         fork_local=fork_local, issue=issue)
        self.assertEqual(status, 0, lines)
        self.assertEqual(calls[0][2:], ('src1', 'new1'))
        self.assertEqual(calls[1], {'action': 'onboard', 'name': 'new1', 'cli': 'claude', 'machine': 'laptop',
                                    'thread': NEW, 'coordinator': 'lead', 'pairs': [], 'forked_from': 'src1'})
        self.assertEqual(calls[2], 600, 'the owner opens a laptop fork by hand: a longer test wait')
        self.assertEqual(json.loads(lines[0]), {'state': 'forked', 'id': NEW, 'cli': 'claude'})
        self.assertEqual(lines[1], f'open: claude --resume {NEW}')

    def test_laptop_needs_coordinator_without_status(self):
        status, _, _ = self.run_fork(self.laptop_replies(), route='--delegate-creds', extra=('--metadata', self.metadata),
                                     fork_local=lambda *a: self.fail('forked before the coordinator check'),
                                     issue=lambda *a: self.fail('issued'))
        self.assertIn('give --coordinator', str(status))

    def test_laptop_codex_refused_before_fork(self):
        status, _, _ = self.run_fork(self.laptop_replies('codex'), route='--delegate-creds',
                                     extra=('--coordinator', 'lead', '--metadata', self.metadata),
                                     fork_local=lambda *a: self.fail('forked'), issue=lambda *a: self.fail('issued'))
        self.assertIn('Claude sources only', str(status))

    def test_laptop_with_owner_creds_refused(self):
        status, _, _ = self.run_fork(self.laptop_replies())
        self.assertIn('needs --delegate-creds', str(status))

    def test_build_without_fork_local_refused_before_anything(self):
        import csl_nats_drain  # noqa: F401  (keep parser imports cached)

        with mock.patch.dict(sys.modules, {'csl_nats_machine': types.ModuleType('csl_nats_machine')}):
            status, _, sent = self.run_fork(self.laptop_replies(), route='--delegate-creds',
                                            extra=('--coordinator', 'lead', '--metadata', self.metadata))
        self.assertIn('cannot fork locally', str(status))
        self.assertEqual([body['action'] for body in sent], ['fork'])

    def test_local_fork_failure(self):
        status, _, _ = self.run_fork(self.laptop_replies(), route='--delegate-creds',
                                     extra=('--coordinator', 'lead', '--metadata', self.metadata),
                                     fork_local=lambda *a: {'state': 'failed', 'step': 'transcript_fork', 'session': None},
                                     issue=lambda *a: self.fail('issued'))
        self.assertIn('Fork failed at transcript_fork', str(status))

    def test_real_fork_local_signature(self):
        import inspect

        import csl_nats_machine

        self.assertEqual(list(inspect.signature(csl_nats_machine.fork_local).parameters),
                         ['metadata_path', 'config_path', 'source', 'new_name'])

    def test_same_name_refused(self):
        out = io.StringIO()
        with redirect_stdout(out), self.assertRaisesRegex(SystemExit, 'new name'):
            main(['agents', 'fork', 'src1', '--as', 'src1', '--owner-creds', '/c', '--nats-config', '/n'])


if __name__ == '__main__':
    unittest.main()
