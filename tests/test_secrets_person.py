"""`csl secrets person`: laptop-made key, owner register, install, renew. Fake JWTs, throwaway keys."""
import base64
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import types
import unittest
from unittest import mock

from codex_sessions import main

try:
    import nkeys  # noqa: F401
except ImportError:
    nkeys = None


def fake_jwt(public, name='person-x', **extra):
    def part(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip('=')
    return '.'.join((part({'alg': 'ed25519-nkey'}), part({'sub': public, 'name': name, 'exp': 2000000000, **extra}),
                     'c2ln'))


def seed_of(creds):
    lines = Path(creds).read_text().splitlines()
    return lines[lines.index('-----BEGIN USER NKEY SEED-----') + 1]


def jwt_of(creds):
    lines = Path(creds).read_text().splitlines()
    return lines[lines.index('-----BEGIN NATS USER JWT-----') + 1]


def run(argv, stdin=''):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err), mock.patch('sys.stdin', io.StringIO(stdin)):
        try:
            main(argv)
            status = 0
        except SystemExit as exit_:
            status = exit_.code
    return status, out.getvalue(), err.getvalue()


@unittest.skipIf(nkeys is None, 'nkeys not installed')
class PersonTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        os.chmod(self.dir, 0o700)
        self.creds = self.dir / 'person-x.creds'

    def key(self):
        status, out, err = run(['secrets', 'person', 'key', 'person-x', '--creds', str(self.creds)])
        self.assertEqual(status, 0, err)
        return out.strip()

    def test_key_then_install(self):
        public = self.key()
        self.assertRegex(public, r'^U[A-Z2-7]{55}$')
        pending = Path(str(self.creds) + '.pending-seed')
        self.assertEqual(stat.S_IMODE(pending.stat().st_mode), 0o600)
        self.assertNotIn(pending.read_text().strip(), public)
        status, out, err = run(['secrets', 'person', 'install', 'person-x', '--creds', str(self.creds)],
                               stdin=fake_jwt(public) + '\n')
        self.assertEqual(status, 0, err)
        self.assertEqual(json.loads(out)['state'], 'installed')
        self.assertEqual(stat.S_IMODE(self.creds.stat().st_mode), 0o600)
        self.assertEqual(nkeys.from_seed(seed_of(self.creds).encode()).public_key.decode(), public)
        self.assertNotIn('SU', out + err)
        self.assertFalse(pending.exists())

    def test_install_refuses_jwt_for_another_key_or_name(self):
        self.key()
        other = nkeys.from_seed(nkeys.encode_seed(os.urandom(32), nkeys.PREFIX_BYTE_USER)).public_key.decode()
        for token in (fake_jwt(other), 'not-a-jwt'):
            status, _, err = run(['secrets', 'person', 'install', 'person-x', '--creds', str(self.creds)], stdin=token)
            self.assertEqual(status, 1)
            self.assertNotIn(token, err)
        self.assertFalse(self.creds.exists())
        self.assertTrue(Path(str(self.creds) + '.pending-seed').exists())

    def test_key_refuses_existing_creds_or_pending(self):
        self.key()
        status, _, err = run(['secrets', 'person', 'key', 'person-x', '--creds', str(self.creds)])
        self.assertIn('already waiting', err)
        self.creds.write_text('x')
        status, _, err = run(['secrets', 'person', 'key', 'person-x', '--creds', str(self.creds)])
        self.assertIn('use renew', err)

    def test_register_sends_machine_kind_and_prints_jwt_only(self):
        public = self.key()
        sent = []

        async def call_owner(path, creds, request):
            sent.append(request)
            return {'jwt': fake_jwt(public), 'expires_at': 'x'}
        argv = ['secrets', 'person', 'register', 'person-x', '--public-key', public,
                '--owner-creds', '/o', '--nats-config', '/c']
        with mock.patch('csl_nats_enrollment.call_owner', call_owner):
            status, out, err = run(argv)
        self.assertEqual(status, 0, err)
        self.assertEqual(sent[0], {'action': 'register', 'name': 'person-x', 'role': 'worker', 'cli': 'none',
                                   'machine': 'laptop', 'kind': 'machine', 'public_key': public})
        self.assertEqual(out.strip(), fake_jwt(public))

        async def with_seed(path, creds, request):
            return {'jwt': fake_jwt(public), 'seed': 'SUFAKECANARY'}
        with mock.patch('csl_nats_enrollment.call_owner', with_seed):
            status, out, err = run(argv)
        self.assertEqual(status, 1)
        self.assertNotIn('SUFAKECANARY', out + err)

    def test_register_rejects_bad_public_key(self):
        status, _, err = run(['secrets', 'person', 'register', 'person-x', '--public-key', 'SUxyz',
                              '--owner-creds', '/o', '--nats-config', '/c'])
        self.assertIn('user public key', err)

    def installed(self):
        public = self.key()
        run(['secrets', 'person', 'install', 'person-x', '--creds', str(self.creds)], stdin=fake_jwt(public))
        return seed_of(self.creds)

    def renew(self, reply):
        sent = []

        class Client:
            @classmethod
            async def connect(cls, settings, agent, **_):
                self.assertEqual(agent, 'person-x')
                client = cls()
                client.connection = None
                return client

            async def request(self, operation, body):
                sent.append((operation, body))
                return reply(body['public_key'])

        async def close(connection):
            return None
        settings = {'tenant': 'vi', 'servers': ['tls://x:4222'], 'agents': {}}
        # renew imports only nats.errors.Error; a stand-in lets these refusal tests run without nats-py.
        errors = types.ModuleType('nats.errors')
        errors.Error = type('Error', (Exception,), {})
        stub = {} if 'nats.errors' in sys.modules else {'nats': types.ModuleType('nats'), 'nats.errors': errors}
        with mock.patch.dict(sys.modules, stub), mock.patch('csl_nats.Client', Client), mock.patch('csl_nats.close_best_effort', close), \
                mock.patch('csl_nats.config', lambda *a, **k: settings):
            result = run(['secrets', 'person', 'renew', 'person-x', '--creds', str(self.creds), '--nats-config', '/c'])
        return result, sent

    def test_renew_replaces_key(self):
        old = self.installed()
        (status, out, err), sent = self.renew(lambda public: {'jwt': fake_jwt(public), 'expires_at': '2027-01-01'})
        self.assertEqual(status, 0, err)
        self.assertEqual(sent[0][0], 'ctl.renew')
        self.assertNotEqual(seed_of(self.creds), old)
        self.assertEqual(nkeys.from_seed(seed_of(self.creds).encode()).public_key.decode(), sent[0][1]['public_key'])
        self.assertEqual(stat.S_IMODE(self.creds.stat().st_mode), 0o600)
        self.assertEqual(json.loads(out)['state'], 'renewed')

    def test_renew_refuses_seed_or_wrong_key_and_keeps_creds(self):
        old = self.installed()
        before = self.creds.read_text()
        other = fake_jwt('U' + 'A' * 55)
        for reply in (lambda public: {'jwt': fake_jwt(public), 'seed': 'SUFAKECANARY'},
                      lambda public: {'jwt': other}):
            (status, out, err), _ = self.renew(reply)
            self.assertEqual(status, 1)
            self.assertNotIn('SUFAKECANARY', out + err)
            self.assertEqual(self.creds.read_text(), before)
        self.assertEqual(seed_of(self.creds), old)


if __name__ == '__main__':
    unittest.main()
