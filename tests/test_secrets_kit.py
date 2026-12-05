"""`csl secrets` kit: injection, terminal refusal, sealing and value hygiene. Fake values only."""
import argparse
import base64
import contextlib
from importlib.util import find_spec
import io
import json
import os
from pathlib import Path
import pty
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import types
import uuid
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import csl_secrets_kit as kit  # noqa: E402

CANARY = 'CANARY-fake-value-7f3e9a'
CODE = '492039'
ROOT = Path(__file__).resolve().parents[1]
VECTOR = ROOT / 'tests' / 'fixtures' / 'secrets_protocol_vector.json'


class FakeKey:
    pub = 'ZmFrZQ=='

    def __init__(self, kind='stored', value=CANARY):
        self.kind, self.value = kind, value

    def open(self, reply, secret):
        return self.kind, bytearray(self.value.encode()), None

    def close(self):
        pass


class FakeSession:
    def __init__(self, replies=None, error=None):
        self.replies = list(replies or [{'v': 1, 'secret': 's', 'sealed': 'x'}])
        self.sent = []
        self.error = error

    def request(self, body, timeout=12):
        self.sent.append(body)
        if self.error:
            raise self.error
        return self.replies.pop(0)

    def pending_request(self, body, request_id, timeout, on_interim=None):
        return self.request(body)

    def requests(self, bodies):
        results = []
        for body in bodies:
            if callable(body):
                body = body(results[-1] if results else None)
            results.append(self.request(body))
        return results


def parse(*argv):
    parser = argparse.ArgumentParser()
    kit.add_commands(parser.add_subparsers(dest='command'))
    argv, command = kit.split_command(['secrets', *argv])
    args = parser.parse_args(argv)
    if command is not None:
        args.command = command
    return args


def run(args, session, *, stdout=None):
    """Run a command like execute() does; return (status, stderr text)."""
    err = io.StringIO()
    with mock.patch.object(kit, 'Session', return_value=session), contextlib.redirect_stderr(err):
        if stdout is not None:
            with mock.patch.object(sys, 'stdout', stdout):
                with self_exit() as box:
                    kit.execute(args)
        else:
            with self_exit() as box:
                kit.execute(args)
    return box['status'], err.getvalue()


@contextlib.contextmanager
def self_exit():
    box = {}
    try:
        yield box
    except SystemExit as exit_:
        box['status'] = exit_.code


class InjectionTests(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(kit, 'Ephemeral', FakeKey)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.tmp = Path(tempfile.mkdtemp())

    def check_child(self, flag, script):
        out = self.tmp / 'out'
        args = parse('use', 's', *flag, '--', sys.executable, '-c', script, str(out))
        status, err = run(args, FakeSession())
        self.assertEqual(status, 0, err)
        self.assertNotIn(CANARY, err)
        return out.read_text()

    def test_env_injection(self):
        got = self.check_child(['--env', 'TOKEN'],
                               'import os,sys; open(sys.argv[1],"w").write(os.environ["TOKEN"])')
        self.assertEqual(got, CANARY)

    def test_stdin_injection(self):
        got = self.check_child(['--stdin'], 'import sys; open(sys.argv[1],"w").write(sys.stdin.read())')
        self.assertEqual(got, CANARY)

    def test_file_injection_is_private_and_deleted(self):
        script = ('import os,stat,sys; p=os.environ["CSL_SECRET_FILE"]; '
                  'open(sys.argv[1],"w").write(p+"\\n"+oct(stat.S_IMODE(os.stat(p).st_mode))+"\\n"+open(p).read())')
        path, mode, value = self.check_child(['--file'], script).split('\n')
        self.assertEqual((mode, value), ('0o600', CANARY))
        self.assertFalse(os.path.exists(path))
        self.assertFalse(os.path.exists(os.path.dirname(path)))

    def test_file_placeholder_in_argv(self):
        out = self.tmp / 'out'
        args = parse('use', 's', '--file', '--', sys.executable, '-c',
                     'import sys; open(sys.argv[2],"w").write(open(sys.argv[1]).read())', '{}', str(out))
        status, _ = run(args, FakeSession())
        self.assertEqual((status, out.read_text()), (0, CANARY))

    def test_child_exit_status_propagates(self):
        args = parse('use', 's', '--env', 'X', '--', sys.executable, '-c', 'raise SystemExit(7)')
        self.assertEqual(run(args, FakeSession())[0], 7)

    def test_use_needs_a_sink(self):
        status, err = run(parse('use', 's', '--', 'true'), FakeSession())
        self.assertEqual(status, 1)
        self.assertIn('--env NAME, --stdin or --file', err)

    def test_request_carries_no_value_and_names_the_secret(self):
        session = FakeSession()
        run(parse('use', 's', '--env', 'X', '--', 'true'), session)
        self.assertEqual(session.sent, [{'op': 'get', 'secret': 's', 'pub': FakeKey.pub}])


class TerminalRefusalTests(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(kit, 'Ephemeral', FakeKey)
        patcher.start()
        self.addCleanup(patcher.stop)

    def assert_refused_without_fetch(self, stdout):
        session = FakeSession()
        status, err = run(parse('use', 's'), session, stdout=stdout)
        self.assertEqual(status, 2)
        self.assertIn('never written to stdout', err)
        self.assertEqual(session.sent, [])

    def test_tty_stdout_is_refused_before_fetch(self):
        leader, follower = pty.openpty()
        self.addCleanup(os.close, leader)
        with os.fdopen(follower, 'w') as tty:
            self.assert_refused_without_fetch(tty)
        os.set_blocking(leader, False)
        try:
            leaked = os.read(leader, 4096)
        except (BlockingIOError, OSError):
            leaked = b''
        self.assertNotIn(CANARY.encode(), leaked)

    def test_pipe_stdout_is_refused_too(self):
        """A harness captures stdout through a pipe, so a pipe is no exception."""
        read, write = os.pipe()
        with os.fdopen(write, 'w') as pipe:
            self.assert_refused_without_fetch(pipe)
        with os.fdopen(read, 'rb') as reader:
            self.assertEqual(reader.read(), b'')

    def test_no_stdout_option(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            parse('use', 's', '--stdout')

    def test_end_to_end_cli_refuses_tty(self):
        """The real entry point on a pseudo-terminal: refused, nothing fetched or printed."""
        code = ('import sys; sys.path.insert(0, sys.argv[1]); import csl_secrets_kit as k; '
                'k.Ephemeral = lambda: (_ for _ in ()).throw(AssertionError("fetched")); '
                'import codex_sessions; codex_sessions.main(["secrets","use","s","--nats-config","/x"])')
        leader, follower = pty.openpty()
        child = subprocess.Popen([sys.executable, '-c', code, str(ROOT)], stdout=follower,
                                 stderr=subprocess.PIPE, cwd=ROOT)
        os.close(follower)
        _, err = child.communicate(timeout=30)
        os.close(leader)
        self.assertEqual(child.returncode, 2, err)
        self.assertIn(b'never written to stdout', err)

    def test_sigterm_removes_the_file(self):
        tmp = Path(tempfile.mkdtemp())
        marker = tmp / 'path'
        code = ('import sys; sys.path.insert(0, sys.argv[1]); import csl_secrets_kit as k; '
                'from tests.test_secrets_kit import FakeKey, FakeSession; k.Ephemeral = FakeKey; '
                'k.Session = lambda args: FakeSession(); import codex_sessions; '
                'codex_sessions.main(["secrets","use","s","--file","--",sys.executable,"-c",'
                '"import os,sys,time; open(sys.argv[1],\'w\').write(os.environ[\'CSL_SECRET_FILE\']); time.sleep(60)",'
                'sys.argv[2]])')
        parent = subprocess.Popen([sys.executable, '-c', code, str(ROOT), str(marker)], cwd=ROOT,
                                  stderr=subprocess.PIPE)
        for _ in range(200):
            if marker.exists() and marker.read_text():
                break
            time.sleep(0.05)
        path = marker.read_text()
        self.assertTrue(os.path.exists(path))
        parent.send_signal(signal.SIGTERM)
        _, err = parent.communicate(timeout=30)
        self.assertFalse(os.path.exists(path), err)
        self.assertFalse(os.path.exists(os.path.dirname(path)))
        self.assertNotIn(CANARY.encode(), err)

    def test_split_command_any_option_order(self):
        for argv in (['use', 's', '--env', 'T', '--', 'prog', '-c', 'x'],
                     ['use', '--env', 'T', 's', '--', 'prog', '-c', 'x'],
                     ['use', '--env', 'T', '--nats-config', '/c', 's', '--', 'prog', '-c', 'x']):
            args = parse(*argv)
            self.assertEqual((args.secret, args.env, args.command), ('s', 'T', ['prog', '-c', 'x']))
        self.assertEqual(kit.split_command(['agents', 'send', '--', 'x']), (['agents', 'send', '--', 'x'], None))
        self.assertEqual(kit.split_command(['agents', 'send', '--text', 'secrets', '--', 'x'])[1], None)
        self.assertEqual(kit.split_command(['--db', '/d.db', 'secrets', 'use', 's', '--', 'x']),
                         (['--db', '/d.db', 'secrets', 'use', 's'], ['x']))

    def test_code_may_print(self):
        out = io.StringIO()
        out.buffer = io.BytesIO()
        with mock.patch.object(kit, 'Ephemeral', lambda: FakeKey('totp', CODE)):
            status, _ = run(parse('code', 's'), FakeSession(), stdout=out)
        self.assertEqual((status, out.buffer.getvalue()), (0, (CODE + '\n').encode()))

    def test_code_refuses_stored_value(self):
        out = io.StringIO()
        out.buffer = io.BytesIO()
        status, err = run(parse('code', 's'), FakeSession(), stdout=out)
        self.assertEqual((status, out.buffer.getvalue()), (1, b''))
        self.assertIn('stored value', err)
        self.assertNotIn(CANARY, err)

    def test_code_injects_default_env(self):
        tmp = Path(tempfile.mkdtemp()) / 'out'
        with mock.patch.object(kit, 'Ephemeral', lambda: FakeKey('totp', CODE)):
            status, _ = run(parse('code', 's', '--', sys.executable, '-c',
                                  'import os,sys; open(sys.argv[1],"w").write(os.environ["CSL_SECRET_CODE"])',
                                  str(tmp)), FakeSession())
        self.assertEqual((status, tmp.read_text()), (0, CODE))

    def test_pending_code(self):
        status, err = run(parse('code', 's'),
                          FakeSession([{'v': 1, 'secret': 's', 'request_id': 'r-1', 'pending': True}]))
        self.assertEqual(status, 3)
        self.assertIn('r-1', err)


class RefusalAndHygieneTests(unittest.TestCase):
    def test_refusal_prints_reason_code_and_line(self):
        session = FakeSession(error=kit.KitError(kit.refusal_text('not_assigned'), 'not_assigned'))
        with mock.patch.object(kit, 'Ephemeral', FakeKey):
            status, err = run(parse('use', 's', '--env', 'X', '--', 'true'), session)
        self.assertEqual(status, 1)
        self.assertIn('refused (not_assigned): no current role assignment', err)

    def test_service_message_shown_for_known_code(self):
        self.assertEqual(kit.refusal_text('wrong_mode', 'runtime identities cannot use admin ops'),
                         'refused (wrong_mode): ' + kit.REASONS['wrong_mode']
                         + ' (service: runtime identities cannot use admin ops)')
        self.assertEqual(kit.refusal_text('wrong_mode', 'wrong_mode'), 'refused (wrong_mode): ' + kit.REASONS['wrong_mode'])
        self.assertEqual(kit.refusal_text('wrong_mode'), 'refused (wrong_mode): ' + kit.REASONS['wrong_mode'])

    def test_service_message_is_one_bounded_printable_line(self):
        text = kit.refusal_text('wrong_mode', 'a\x1b[31m\nb' + 'x' * 500)
        self.assertNotIn('\x1b', text)
        self.assertNotIn('\n', text)
        self.assertLess(len(text), 300)

    def test_unknown_reason_is_passed_through(self):
        self.assertEqual(kit.refusal_text('new_code', 'detail'), 'refused (new_code): detail')

    def test_child_crash_after_value_leaks_nothing(self):
        """An unexpected exception while a value is held prints only its type."""
        with mock.patch.object(kit, 'Ephemeral', FakeKey), \
                mock.patch.object(kit, 'run_child', side_effect=RuntimeError(CANARY)):
            status, err = run(parse('use', 's', '--env', 'X', '--', 'true'), FakeSession())
        self.assertEqual(status, 1)
        self.assertNotIn(CANARY, err)
        self.assertIn('RuntimeError', err)

    def test_missing_program_error_has_no_value(self):
        with mock.patch.object(kit, 'Ephemeral', FakeKey):
            status, err = run(parse('use', 's', '--env', 'X', '--', '/nonexistent/prog'), FakeSession())
        self.assertEqual(status, 1)
        self.assertNotIn(CANARY, err)

    def test_unpack_errors_carry_no_value(self):
        bad = json.dumps({'secret': 'other', 'pub': 'p', 'kind': 'stored', 'value': CANARY}).encode()
        with self.assertRaises(kit.KitError) as caught:
            kit.unpack(bytearray(bad), 's', 'p')
        self.assertNotIn(CANARY, str(caught.exception))
        self.assertIsNone(caught.exception.__context__)

    def test_unpack_rejects_wrong_pub(self):
        body = json.dumps({'secret': 's', 'pub': 'other', 'kind': 'stored', 'value': CANARY}).encode()
        with self.assertRaises(kit.KitError):
            kit.unpack(bytearray(body), 's', 'p')

    def test_wipe(self):
        buffer = bytearray(CANARY.encode())
        kit.wipe(buffer)
        self.assertEqual(buffer, bytearray(len(CANARY)))

    def test_no_logging_calls(self):
        source = (ROOT / 'csl_secrets_kit.py').read_text()
        self.assertNotIn('import logging', source)
        self.assertNotIn('LOG.', source)

    def test_put_reads_stdin_never_argv_and_seals(self):
        sealed = {}

        def fake_seal(pub, payload):
            sealed.update(payload)
            return 'SEALED'

        session = FakeSession([{'pub_in': 'cHVi'}, {'ok': True}])
        args = parse('put', 'dev-google-x-password', '--type', 'stored', '--provider', 'google', '--account', 'a@x',
                     '--step', 'password', '--usage', 'sign-in password', '--collections', 'c1, c2')
        stdin = io.StringIO(CANARY + '\n')
        stdin.isatty = lambda: False
        out = io.StringIO()
        with mock.patch.object(kit, 'seal_to', fake_seal), mock.patch.object(sys, 'stdin', stdin):
            status, err = run(args, session, stdout=out)
        self.assertEqual(status, 0, err)
        self.assertEqual(sealed, {'secret': 'dev-google-x-password', 'pub_in': 'cHVi', 'value': CANARY})
        self.assertEqual(session.sent[0], {'op': 'admin.put.key', 'secret': 'dev-google-x-password'})
        self.assertEqual((session.sent[1]['op'], session.sent[1]['pub_in'], session.sent[1]['sealed_in']),
                         ('admin.put', 'cHVi', 'SEALED'))
        wire = json.dumps(session.sent)
        self.assertNotIn(CANARY, wire)
        self.assertEqual(session.sent[1]['tags']['collections'], 'c1,c2')
        self.assertNotIn(CANARY, out.getvalue() + err)

    def test_put_requires_tags(self):
        status, err = run(parse('put', 'n', '--type', 'stored'), FakeSession())
        self.assertEqual(status, 1)
        self.assertIn('--provider', err)

    def test_admin_ops(self):
        session = FakeSession([{}, {}, {}])
        out = io.StringIO()
        run(parse('role', '--owner-creds', '/o', 'put', 'uxv-runner-dev', '--grant', 'dev-google:use', '--grant', 'dev-google:code'),
            session, stdout=out)
        run(parse('assign', 'cx-uxv-runner', 'uxv-runner-dev'), session, stdout=out)
        run(parse('assignments'), session, stdout=out)
        self.assertEqual([body['op'] for body in session.sent],
                         ['admin.role.put', 'admin.assign.add', 'admin.assign.list'])
        self.assertEqual(session.sent[0]['grants'][1], {'collection': 'dev-google', 'mode': 'code'})

    def test_role_changes_are_owner_only_list_is_not(self):
        session = FakeSession([{}])
        status, err = run(parse('role', 'put', 'r1', '--grant', 'c1:use'), session)
        self.assertEqual((status, session.sent), (1, []))
        self.assertIn('owner only', err)
        status, _ = run(parse('role', 'list'), session, stdout=io.StringIO())
        self.assertEqual((status, session.sent), (0, [{'op': 'admin.role.list'}]))

    def test_assigner_role_put(self):
        session = FakeSession([{}])
        run(parse('role', '--owner-creds', '/o', 'put', 'secrets-role-assigner', '--assigns-roles'), session,
            stdout=io.StringIO())
        self.assertEqual(session.sent, [{'op': 'admin.role.put', 'role': 'secrets-role-assigner', 'grants': [],
                                         'coordinator_assignable': False, 'assigns_roles': True}])
        status, err = run(parse('role', '--owner-creds', '/o', 'put', 'empty'), FakeSession())
        self.assertEqual(status, 1)
        self.assertIn('--grant or --assigns-roles', err)

    def test_no_delegate_flag_anywhere(self):
        for argv in (('put', 'n1', '--delegate-creds', '/d'), ('reindex', '--delegate-creds', '/d'),
                     ('role', '--delegate-creds', '/d', 'list'), ('assign', 'a1', 'r1', '--delegate-creds', '/d'),
                     ('unassign', 'a1', 'r1', '--delegate-creds', '/d'), ('assignments', '--delegate-creds', '/d')):
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                parse(*argv)
        self.assertFalse(hasattr(kit, 'delegate_requests'))

    def test_admin_reads_use_the_callers_own_credential(self):
        calls = []

        def fake_call(path, agent, operation):
            calls.append((str(path), agent))
            return [{'ok': True}]

        with mock.patch.object(kit, 'resolve_route', lambda a: ('/c', 'comms-orchestrator')), \
                mock.patch.object(kit, 'runtime_entries', lambda path: {}), \
                mock.patch('csl_nats_tools.call', fake_call), contextlib.redirect_stdout(io.StringIO()):
            for argv in (('assign', 'cx-uxv-runner', 'uxv-runner-dev'), ('role', 'list'), ('reindex',),
                         ('assignments',)):
                with self_exit() as box:
                    kit.execute(parse(*argv, '--from', 'comms-orchestrator', '--nats-config', '/c')
                                if argv[0] != 'role' else parse('role', '--from', 'comms-orchestrator',
                                                                '--nats-config', '/c', 'list'))
                self.assertEqual(box['status'], 0, argv)
        self.assertEqual(calls, [('/c', 'comms-orchestrator')] * 4)

    def test_tag_refuses_type_change_and_sends_only_changes(self):
        status, err = run(parse('tag', 'n1', '--type', 'totp'), FakeSession())
        self.assertIn('type cannot change', err)
        session = FakeSession([{}])
        run(parse('tag', 'n1', '--usage', ''), session, stdout=io.StringIO())
        self.assertEqual(session.sent, [{'op': 'admin.tag', 'secret': 'n1', 'tags': {'usage': ''}}])

    def test_rotate_locked_refused_before_reading_value(self):
        session = FakeSession([{'secrets': [{'name': 'n1', 'rotate': 'locked'}]}])
        stdin = io.StringIO(CANARY)
        stdin.isatty = lambda: False
        with mock.patch.object(sys, 'stdin', stdin):
            status, err = run(parse('rotate', 'n1'), session)
        self.assertEqual(status, 1)
        self.assertIn('rotate-locked', err)
        self.assertEqual(stdin.read(), CANARY)  # value never read
        self.assertEqual(session.sent, [{'op': 'list'}])

    def test_bad_secret_name(self):
        status, err = run(parse('use', '../x', '--env', 'X', '--', 'true'), FakeSession())
        self.assertEqual(status, 1)
        self.assertIn('Invalid secret name', err)


@unittest.skipUnless(find_spec('nacl'), 'PyNaCl is required for sealing')
class SealingTests(unittest.TestCase):
    def seal_reply(self, key, plaintext):
        from nacl.public import PublicKey, SealedBox

        recipient = PublicKey(base64.b64decode(key.pub))
        return {'v': 1, 'secret': 's',
                'sealed': base64.b64encode(SealedBox(recipient).encrypt(json.dumps(plaintext).encode())).decode()}

    def test_round_trip(self):
        key = kit.Ephemeral()
        reply = self.seal_reply(key, {'secret': 's', 'pub': key.pub, 'kind': 'totp', 'value': CODE,
                                      'expires_at': '2026-12-03T00:00:30Z'})
        kind, value, expires = key.open(reply, 's')
        self.assertEqual((kind, bytes(value), expires), ('totp', CODE.encode(), '2026-12-03T00:00:30Z'))

    def test_reply_for_another_key_is_refused(self):
        key, other = kit.Ephemeral(), kit.Ephemeral()
        reply = self.seal_reply(other, {'secret': 's', 'pub': other.pub, 'kind': 'stored', 'value': CANARY})
        with self.assertRaises(kit.KitError) as caught:
            key.open(reply, 's')
        self.assertNotIn(CANARY, str(caught.exception))

    def test_reply_bound_to_another_request_is_refused(self):
        key = kit.Ephemeral()
        reply = self.seal_reply(key, {'secret': 's', 'pub': 'someone-else', 'kind': 'stored', 'value': CANARY})
        with self.assertRaises(kit.KitError):
            key.open(reply, 's')

    def test_fresh_key_per_request(self):
        self.assertNotEqual(kit.Ephemeral().pub, kit.Ephemeral().pub)

    def test_ingestion_seal_opens_with_service_key(self):
        from nacl.public import PrivateKey, SealedBox

        service = PrivateKey.generate()
        pub = base64.b64encode(bytes(service.public_key)).decode()
        sealed = kit.seal_to(pub, {'secret': 's', 'pub_in': pub, 'value': CANARY})
        self.assertNotIn(CANARY, sealed)
        opened = json.loads(SealedBox(service).decrypt(base64.b64decode(sealed)))
        self.assertEqual(opened['value'], CANARY)

    def test_cross_language_vector(self):
        """Replies sealed by the Go service and by PyNaCl both open through the kit's own path."""
        from nacl.public import PrivateKey

        vector = json.loads(VECTOR.read_text())
        expected = vector['expected_plaintext']
        for producer in ('go_sealed_reply', 'python_sealed_reply'):
            key = kit.Ephemeral()
            key._key = PrivateKey(base64.b64decode(vector['recipient_private']))
            key.pub = vector['recipient_public']
            kind, value, expires = key.open(vector[producer], expected['secret'])
            self.assertEqual((kind, value.decode(), expires),
                             (expected['kind'], expected['value'], expected['expires_at']), producer)



class RuntimeIdentityTests(unittest.TestCase):
    """A runtime identity's config entry has credentials only (no session, no mailbox)."""

    def setUp(self):
        import tempfile

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.creds = self.dir / 'rt.creds'
        self.creds.write_text('fake')
        os.chmod(self.creds, 0o600)

    def config(self, agents):
        path = self.dir / 'nats.json'
        path.write_text(json.dumps({'tenant': 'vi', 'servers': ['tls://x:4222'], 'cafile': '/ca',
                                    'connector_home': '/h', 'agents': agents}))
        os.chmod(path, 0o600)
        return path

    def test_runtime_entry_detected_and_routed_without_from(self):
        path = self.config({'rt-one': {'credentials': str(self.creds), 'cli': 'none'}})
        self.assertEqual(kit.runtime_entries(path), {'rt-one': str(self.creds)})
        args = types.SimpleNamespace(nats_config=path, source=None)
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('CSL_AGENT', None)
            self.assertEqual(kit.resolve_route(args), (path, 'rt-one'))

    def test_runtime_beside_session_agents_needs_from(self):
        path = self.config({'rt-one': {'credentials': str(self.creds), 'cli': 'none'},
                            'agent-a': {'credentials': str(self.creds), 'session': str(uuid.uuid4())}})
        args = types.SimpleNamespace(nats_config=path, source=None)
        with mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch('csl_agents.nats_source', lambda source, path: source or 'from-nats-source'):
            os.environ.pop('CSL_AGENT', None)
            self.assertEqual(kit.resolve_route(args), (path, 'from-nats-source'))
        args.source = 'rt-one'
        self.assertEqual(kit.resolve_route(args), (path, 'rt-one'))

    def test_registered_runtime_entry_with_cli_none(self):
        path = self.config({'rt-one': {'credentials': str(self.creds), 'cli': 'none'},
                            'cx-one': {'credentials': str(self.creds), 'cli': 'codex'},
                            'bare': {'credentials': str(self.creds)}})
        self.assertEqual(kit.runtime_entries(path), {'rt-one': str(self.creds)})

    def test_session_entries_are_not_runtime(self):
        path = self.config({'agent-a': {'credentials': str(self.creds), 'session': str(uuid.uuid4())}})
        self.assertEqual(kit.runtime_entries(path), {})

    def test_runtime_request_uses_ctl_secrets_without_hello(self):
        path = self.config({'rt-one': {'credentials': str(self.creds), 'cli': 'none'}})
        sent = []

        class Client:
            @classmethod
            async def connect(cls, settings, agent, **_):
                sent.append(('connect', agent, settings['agents'][agent]['credentials']))
                client = cls()
                client.connection = None
                return client

            async def request(self, operation, body, **kw):
                sent.append((operation, body))
                return {'v': 1, 'secrets': []}

        async def close(connection):
            return None
        errors = types.ModuleType('nats.errors')
        errors.Error = type('Error', (Exception,), {})
        stub = {} if 'nats.errors' in sys.modules else {'nats': types.ModuleType('nats'), 'nats.errors': errors}
        args = types.SimpleNamespace(nats_config=path, source='rt-one', owner_creds=None)
        with mock.patch.dict(sys.modules, stub), mock.patch('csl_nats.Client', Client), \
                mock.patch('csl_nats.close_best_effort', close), \
                mock.patch('csl_nats_tools.call', side_effect=AssertionError('agent path used')):
            result = kit.Session(args).request({'op': 'list'})
        self.assertEqual(result, {'v': 1, 'secrets': []})
        self.assertEqual(sent[0][:2], ('connect', 'rt-one'))
        self.assertEqual(sent[1], ('ctl.secrets', {'v': 1, 'op': 'list'}))
        self.assertNotIn('ctl.hello', [entry[0] for entry in sent])


class LoginTests(unittest.TestCase):
    """`login claude|github`: the token goes to the child's environment only (U4, U5)."""

    @staticmethod
    def row(name, provider, step='api-token', type_='stored', modes=('use',)):
        return {'name': name, 'provider': provider, 'step': step, 'type': type_, 'modes': list(modes)}

    def session(self, rows):
        return FakeSession([{'v': 1, 'secrets': rows}, {'v': 1, 'secret': 'x', 'sealed': 'x'}])

    def run_login(self, argv, rows, kind='stored'):
        session = self.session(rows)
        calls = []

        def child(command, value, **kwargs):
            calls.append((command, bytes(value).decode(), kwargs['env_var']))
            return 0
        with mock.patch.object(kit, 'Ephemeral', lambda: FakeKey(kind)), mock.patch.object(kit, 'run_child', child):
            status, err = run(parse('login', *argv), session)
        return status, err, calls, session.sent

    def test_claude_default_command_and_env(self):
        rows = [self.row('claude-plan-token', 'claude'), self.row('dev-google-a-password', 'google', step='password')]
        status, err, calls, sent = self.run_login(['claude'], rows)
        self.assertEqual(status, 0, err)
        self.assertEqual(calls, [(['claude'], CANARY, 'CLAUDE_CODE_OAUTH_TOKEN')])
        self.assertEqual([body['op'] for body in sent], ['list', 'get'])
        self.assertEqual(sent[1]['secret'], 'claude-plan-token')
        self.assertNotIn(CANARY, err)

    def test_github_by_purpose_needs_command(self):
        rows = [self.row('github-review', 'github'), self.row('github-releases', 'github')]
        status, err, calls, _ = self.run_login(['github', '--purpose', 'review', '--', 'gh', 'pr', 'view', '1'], rows)
        self.assertEqual(status, 0, err)
        self.assertEqual(calls, [(['gh', 'pr', 'view', '1'], CANARY, 'GH_TOKEN')])
        status, err, calls, sent = self.run_login(['github', '--purpose', 'review'], rows)
        self.assertEqual((status, calls, sent), (2, [], []))
        self.assertIn('never printed', err)

    def test_ambiguous_or_missing_token_refused_before_get(self):
        rows = [self.row('github-review', 'github'), self.row('github-releases', 'github')]
        status, err, calls, sent = self.run_login(['github', '--', 'gh', 'auth', 'status'], rows)
        self.assertEqual(status, 1)
        self.assertIn('Several github tokens', err)
        self.assertEqual([body['op'] for body in sent], ['list'])
        status, err, _, sent = self.run_login(['claude'], [self.row('claude-x', 'claude', modes=('code',))])
        self.assertIn('No claude token is granted', err)
        self.assertEqual([body['op'] for body in sent], ['list'])

    def test_explicit_secret_skips_list_and_type_is_checked(self):
        status, err, calls, sent = self.run_login(['claude', '--secret', 'claude-plan-b'], [], kind='totp')
        self.assertEqual(status, 1)
        self.assertIn('not a stored token', err)
        self.assertEqual(calls, [])
        self.assertEqual(sent[0]['op'], 'get')


class LoginCodexTests(unittest.TestCase):
    """`login codex`: capture the device code, one approval request, codex finishes on its own."""

    def script(self, body):
        handle = tempfile.NamedTemporaryFile('w', suffix='.py', delete=False)
        handle.write(body)
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        return [sys.executable, handle.name]

    def run_codex(self, child_body, reply, *extra):
        session = FakeSession([reply])
        out = io.StringIO()
        command = self.script(child_body)
        with mock.patch.object(kit, 'CODE_WAIT', 5), mock.patch.object(kit, 'FINISH_WAIT', 5), \
                mock.patch.object(kit, 'PERSON_GRACE', 4), mock.patch.object(kit, 'HANDOFF_WAIT', 6), \
                mock.patch.object(sys, 'stdout', out):
            status, err = run(parse('login', 'codex', *extra, '--', *command), session)
        return status, err, out.getvalue(), session.sent

    WAITS = ("import sys, time\n"
             "print('1. Open https://auth.openai.com/codex/device'); "
             "print('2. Enter this one-time code \\x1b[94mAB12-CD345\\x1b[0m', flush=True)\n"
             "time.sleep(1); sys.exit(0)\n")

    def test_approved_code_and_codex_finishes(self):
        status, err, out, sent = self.run_codex(self.WAITS, {'v': 1, 'request_id': 'r', 'state': 'approved'})
        self.assertEqual(status, 0, err)
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]['op'], 'login.codex')
        self.assertEqual(sent[0]['code'], 'AB12-CD345')
        self.assertRegex(sent[0]['request_id'], r'^[0-9a-f-]{36}$')
        self.assertIn('one-time code', out)

    def test_person_needed_exits_3_and_stops_codex(self):
        status, err, _, _ = self.run_codex("import time\nprint('code AB12-CD345', flush=True)\ntime.sleep(60)\n",
                                          {'v': 1, 'request_id': 'r', 'state': 'person_needed', 'message': 'phone check'})
        self.assertEqual(status, 3)
        self.assertIn('person channel: phone check', err)

    def test_person_who_approved_in_the_plain_browser_signs_codex_in(self):
        status, err, _, _ = self.run_codex(self.WAITS, {'v': 1, 'request_id': 'r', 'state': 'person_needed',
                                                        'message': 'a person took over in a plain browser'})
        self.assertEqual(status, 0, err)
        self.assertIn('a person approved the code; codex signed in', err)

    def test_hand_off_keeps_codex_waiting_past_the_grace(self):
        late = ("import sys, time\nprint('code AB12-CD345', flush=True)\ntime.sleep(5); sys.exit(0)\n")
        status, err, _, _ = self.run_codex(late, {'v': 1, 'request_id': 'r', 'state': 'person_needed',
                                                  'message': 'a person took over in a plain browser (captcha)'})
        self.assertEqual(status, 0, err)
        self.assertIn('codex keeps waiting', err)
        self.assertIn('codex signed in', err)

    def test_hand_off_window_ends_without_sign_in(self):
        status, err, _, _ = self.run_codex("import time\nprint('code AB12-CD345', flush=True)\ntime.sleep(60)\n",
                                          {'v': 1, 'request_id': 'r', 'state': 'person_needed',
                                           'message': 'a person took over in a plain browser (captcha)'})
        self.assertEqual(status, 3)
        self.assertIn('Person hand-off: codex was not signed in (timed out)', err)

    def test_other_person_needed_keeps_the_short_grace(self):
        late = ("import sys, time\nprint('code AB12-CD345', flush=True)\ntime.sleep(5); sys.exit(0)\n")
        status, err, _, _ = self.run_codex(late, {'v': 1, 'request_id': 'r', 'state': 'person_needed',
                                                  'message': 'phone check'})
        self.assertEqual(status, 3)
        self.assertIn('person channel: phone check', err)

    def test_failed_and_refusal(self):
        status, err, _, _ = self.run_codex(self.WAITS, {'v': 1, 'request_id': 'r', 'state': 'failed', 'message': 'timeout'})
        self.assertEqual(status, 1)
        self.assertIn('Approval failed: timeout', err)

    def test_no_code_or_early_exit(self):
        status, err, _, sent = self.run_codex("print('no code here')\n", {})
        self.assertEqual((status, sent), (1, []))
        self.assertIn('exited before showing a device code', err)

    def test_secret_options_refused(self):
        status, err, _, sent = self.run_codex(self.WAITS, {}, '--secret', 'x')
        self.assertEqual((status, sent), (1, []))
        self.assertIn('takes no --secret', err)


class PendingRequestTests(unittest.TestCase):
    """Session.pending_request: subscribe first, then a pending reply is followed by one final message."""

    def run_pending(self, first, final=None):
        events = []

        class Subscription:
            async def next_msg(self, timeout):
                events.append(('wait', timeout))
                if final is None:
                    raise TimeoutError
                return types.SimpleNamespace(data=json.dumps(final).encode())

            async def unsubscribe(self):
                events.append(('unsubscribe',))

        class Connection:
            async def subscribe(self, subject):
                events.append(('subscribe', subject))
                return Subscription()

        client = types.SimpleNamespace(connection=Connection(), inbox='_INBOX.csl.vi.aa')

        async def request(operation, body, **_):
            events.append(('request', body['op']))
            return first
        client.request = request
        session = kit.Session(types.SimpleNamespace())

        def route(operation, bodies):
            import asyncio
            try:
                return asyncio.run(operation(client))
            except Exception as error:
                from csl_nats import ControlRejected
                if isinstance(error, ControlRejected):
                    raise kit.KitError(kit.refusal_text(error.code, str(error)), error.code) from None
                raise kit.KitError(str(error), 'transport') from None
        with mock.patch.object(session, 'run', route):
            result = session.pending_request({'op': 'login.codex'}, 'rid', 300)
        return result, events

    def test_pending_then_final(self):
        result, events = self.run_pending({'v': 1, 'request_id': 'rid', 'pending': True},
                                          {'v': 1, 'request_id': 'rid', 'state': 'approved'})
        self.assertEqual(result['state'], 'approved')
        self.assertEqual(events[0], ('subscribe', '_INBOX.csl.vi.aa.secrets.rid'))
        self.assertEqual(events[1], ('request', 'login.codex'))
        self.assertEqual(events[2][0], 'wait')
        self.assertAlmostEqual(events[2][1], 300, delta=1)
        self.assertEqual(events[-1], ('unsubscribe',))

    def test_direct_final_reply_needs_no_wait(self):
        result, events = self.run_pending({'v': 1, 'request_id': 'rid', 'state': 'failed'})
        self.assertEqual(result['state'], 'failed')
        self.assertNotIn('wait', [event[0] for event in events])

    def test_final_refusal_and_timeout(self):
        with self.assertRaisesRegex(kit.KitError, 'not_assigned'):
            self.run_pending({'pending': True}, {'error': 'not_assigned', 'message': 'no grant'})
        with self.assertRaisesRegex(kit.KitError, 'No final reply in time'):
            self.run_pending({'pending': True})

    def test_interim_person_wait_is_reported_and_the_wait_goes_on(self):
        messages = iter([{'v': 1, 'request_id': 'rid', 'state': 'person_wait', 'page': 'captcha', 'wait_seconds': 600},
                         {'v': 1, 'request_id': 'rid', 'state': 'approved', 'message': 'approved'}])
        seen = []

        class Subscription:
            async def next_msg(self, timeout):
                return types.SimpleNamespace(data=json.dumps(next(messages)).encode())

            async def unsubscribe(self):
                pass

        class Connection:
            async def subscribe(self, subject):
                return Subscription()

        client = types.SimpleNamespace(connection=Connection(), inbox='_INBOX.csl.vi.aa')

        async def request(operation, body, **_):
            return {'pending': True, 'request_id': 'rid'}
        client.request = request
        session = kit.Session(types.SimpleNamespace())

        def route(operation, bodies):
            import asyncio
            return asyncio.run(operation(client))
        with mock.patch.object(session, 'run', route):
            result = session.pending_request({'op': 'login.codex'}, 'rid', 900, on_interim=seen.append)
        self.assertEqual(result['state'], 'approved')
        self.assertEqual([notice['state'] for notice in seen], ['person_wait'])


class PersonNoticeTests(unittest.TestCase):
    NOTICE = {'v': 1, 'request_id': 'rid', 'state': 'person_wait', 'page': 'captcha', 'account': 'plan@example.test',
              'wait_seconds': 600, 'hint': 'ssh -L 5900:127.0.0.1:5900 approver-vm'}

    def test_text_names_account_page_wait_and_hint(self):
        line = kit.person_notice_text(self.NOTICE, 'rid')
        for part in ('Cloudflare check (captcha)', 'account plan@example.test', 'request rid', 'within 10 min',
                     'view: ssh -L 5900:127.0.0.1:5900 approver-vm'):
            self.assertIn(part, line)
        self.assertNotIn('\n', kit.person_notice_text({**self.NOTICE, 'hint': 'a\nb'}, 'rid'))

    def test_code_text_has_url_code_deadline_and_steps(self):
        line = kit.person_notice_text(self.NOTICE, 'rid', 'AB12-CD345', '17:40Z')
        self.assertIn('open https://auth.openai.com/codex/device in your own browser (or the approver view), '
                      'enter code AB12-CD345 and approve with the plan account by 17:40Z', line)
        self.assertNotIn('AB12-CD345', kit.person_notice_text(self.NOTICE, 'rid'))
        self.assertNotIn('enter code', kit.person_notice_text(self.NOTICE, 'rid', 'not a code; rm -rf'))

    def test_coordinators_come_only_from_the_notice_and_are_checked(self):
        self.assertEqual(kit.notice_coordinators({'coordinators': ['comms-orchestrator', 'bad name', 'X-upper', 7,
                                                                   'comms-orchestrator', 'a', 'b-1', 'c-2', 'd-3',
                                                                   'e-4']}),
                         ['comms-orchestrator', 'b-1', 'c-2', 'd-3'])
        self.assertEqual(kit.notice_coordinators({'coordinators': 'comms-orchestrator'}), [])
        self.assertEqual(kit.notice_coordinators({}), [])

    def login_notice(self, notify=None, coordinators=('comms-orchestrator',)):
        sent, err = [], io.StringIO()
        notice = {**self.NOTICE}
        if coordinators is not None:
            notice['coordinators'] = list(coordinators)

        class Session:
            args = types.SimpleNamespace()

            def pending_request(self, body, request_id, timeout, on_interim=None):
                on_interim(notice)
                return {'state': 'approved'}
        script = tempfile.NamedTemporaryFile('w', suffix='.py', delete=False)
        script.write("print('code AB12-CD345', flush=True)\n")
        script.close()
        self.addCleanup(os.unlink, script.name)
        args = types.SimpleNamespace(secret=None, purpose=None, command=[sys.executable, script.name], notify=notify)
        with mock.patch.object(kit, 'send_person_notice', lambda session, to, line: sent.append((to, line))), \
                mock.patch.object(sys, 'stdout', io.StringIO()), contextlib.redirect_stderr(err):
            kit.login_codex(args, Session())
        return sent, err.getvalue()

    def test_code_goes_to_own_conversation_and_registry_coordinators(self):
        sent, err = self.login_notice(coordinators=['comms-orchestrator', 'team-lead'])
        self.assertEqual([to for to, _ in sent], ['comms-orchestrator', 'team-lead'])
        for _, line in sent:
            self.assertIn('enter code AB12-CD345', line)
            self.assertRegex(line, r'by \d\d:\d\dZ')
        waiting = [line for line in err.splitlines() if 'waiting.' in line]
        self.assertIn('enter code AB12-CD345', waiting[0])  # the agent's own conversation

    def test_non_coordinator_recipient_gets_no_code(self):
        sent, _ = self.login_notice(notify='cx-someone-else')
        self.assertEqual([to for to, _ in sent], ['comms-orchestrator', 'cx-someone-else'])
        other = dict(sent)['cx-someone-else']
        self.assertNotIn('AB12-CD345', other)
        self.assertNotIn('codex/device', other)

    def test_notify_naming_a_coordinator_is_not_sent_twice(self):
        sent, _ = self.login_notice(notify='comms-orchestrator')
        self.assertEqual([to for to, _ in sent], ['comms-orchestrator'])

    def test_no_registry_coordinator_means_nobody_else_gets_the_code(self):
        for coordinators in ([], None):
            sent, err = self.login_notice(coordinators=coordinators)
            self.assertEqual(sent, [])
            self.assertIn('names no coordinator', err)

    def test_urgent_csl_notice_to_the_coordinator(self):
        calls = []
        session = types.SimpleNamespace(args=types.SimpleNamespace())
        with mock.patch.object(kit, 'resolve_route', lambda args: ('/c', 'cx-one')), \
                mock.patch.object(kit, 'runtime_entries', lambda path: {}), \
                mock.patch('subprocess.Popen', lambda argv, **kw: calls.append(argv)):
            kit.send_person_notice(session, 'comms-orchestrator', 'LINE')
        argv = calls[0]
        self.assertEqual(argv[2:], ['send', '--from', 'cx-one', '--to', 'comms-orchestrator', '--nats-config', '/c',
                                    '--urgent', '--reason', 'approval', '--text', 'LINE'])

    def test_runtime_identity_only_prints(self):
        calls = []
        session = types.SimpleNamespace(args=types.SimpleNamespace())
        with mock.patch.object(kit, 'resolve_route', lambda args: ('/c', 'rt-one')), \
                mock.patch.object(kit, 'runtime_entries', lambda path: {'rt-one': '/creds'}), \
                mock.patch('subprocess.Popen', lambda argv, **kw: calls.append(argv)):
            kit.send_person_notice(session, 'comms-orchestrator', 'LINE')
        self.assertEqual(calls, [])

    def test_send_failure_says_so(self):
        session = types.SimpleNamespace(args=types.SimpleNamespace())
        err = io.StringIO()
        with mock.patch.object(kit, 'resolve_route', side_effect=OSError('x')), contextlib.redirect_stderr(err):
            kit.send_person_notice(session, 'comms-orchestrator', 'LINE')
        self.assertIn('could not notify comms-orchestrator', err.getvalue())

if __name__ == '__main__':
    unittest.main()
