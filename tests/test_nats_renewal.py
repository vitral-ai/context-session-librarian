"""Private credential renewal through the authenticated control client."""
import base64
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
from threading import Event
import time
import unittest
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_bridge_store import BridgeError, Store
from csl_nats import Client, receive_loop
from csl_nats_renewal import JWT_START, SEED_START, credential_callbacks, current_claims, renew_if_due

try:
    import nkeys
except ImportError:
    nkeys = None
try:
    import nats
except ImportError:
    nats = None


def token(**payload):
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=')
    return f'e30.{encoded}.c2ln'


class RenewalTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name) / 'worker.creds'
        self.now = 1_800_000_000
        self.old_token = token(exp=self.now + 60, name='worker', iss='signer', nats={'issuer_account': 'account'})
        self.original = f'{JWT_START}\n{self.old_token}\n'
        self.path.write_text(self.original)
        self.path.chmod(0o600)
        clock = patch('csl_nats_renewal.time.time', return_value=self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.client = SimpleNamespace(agent='worker', request=AsyncMock())

    def replacement(self, *, name='worker'):
        seed = nkeys.encode_seed(b'\0' * 32, nkeys.PREFIX_BYTE_USER)
        key = nkeys.from_seed(seed)
        try:
            expiry = self.now + 86400
            jwt = token(exp=expiry, name=name, iss='new-signer', sub=key.public_key.decode(),
                        nats={'issuer_account': 'account'})
        finally:
            key.wipe()
        return {'jwt': jwt, 'seed': seed.decode(), 'expires_at': datetime.fromtimestamp(expiry, timezone.utc).isoformat()}

    async def test_healthy_credentials_do_not_contact_control(self):
        self.path.write_text(f'{JWT_START}\n{token(exp=self.now + 86400)}\n')
        self.assertFalse(await renew_if_due(self.client, self.path))
        self.client.request.assert_not_awaited()

    @unittest.skipIf(nkeys is None or nats is None, 'NATS SDK is not installed')
    async def test_machine_renews_idle_bindings_without_native_or_inbox_access(self):
        from csl_nats_renewal import RENEW_AHEAD, renew_configured

        agents = {'worker': {'credentials': self.path, 'cli': 'claude'}}
        for name, expiry in [('idle-codex', self.now + RENEW_AHEAD),
                             ('future', self.now + RENEW_AHEAD + 1), ('expired', self.now)]:
            path = self.path.with_name(name + '.creds')
            path.write_text(f"{JWT_START}\n{token(name=name, exp=expiry, iss='account')}\n")
            path.chmod(0o600)
            agents[name] = {'credentials': path, 'cli': 'codex'}
        agents['runtime'] = {'cli': 'none'}
        agents['missing'] = {'cli': 'claude', 'credentials': self.path.with_name('missing.creds')}
        clients = {
            name: SimpleNamespace(agent=name, connection=SimpleNamespace(close=AsyncMock()),
                                  request=AsyncMock(return_value=self.replacement(name=name)))
            for name in ('worker', 'idle-codex')
        }
        settings = {'agents': agents}
        with patch.object(Client, 'connect_active', new=AsyncMock(side_effect=lambda _, name: clients[name])) as connect:
            await renew_configured(settings, lambda: False)
            await renew_configured(settings, lambda: False)
        self.assertCountEqual([call.args[1] for call in connect.await_args_list], clients)
        for name, client in clients.items():
            self.assertEqual(current_claims(agents[name]['credentials'])['exp'], self.now + 86400)
            client.request.assert_awaited_once()
            self.assertEqual(client.request.await_args.args[0], 'ctl.renew')
            client.connection.close.assert_awaited_once()

    @unittest.skipIf(nkeys is None or nats is None, 'nkeys and nats-py are not installed')
    async def test_owner_connection_snapshot_accepts_non_expiring_jwt(self):
        from collections import UserString
        from nats.aio.client import Client as SDKClient

        credential = self.replacement()
        key = nkeys.from_seed(credential['seed'].encode('ascii'))
        try:
            jwt = token(name='owner', sub=key.public_key.decode('ascii'), iss='issuer')
            self.path.write_text(f"{JWT_START}\n{jwt}\n{SEED_START}\n{credential['seed']}\n")
            text, sign = credential_callbacks(self.path)
            sdk = SDKClient()
            sdk._user_credentials = UserString(text)
            sdk._setup_nkeys_jwt_connect()
            self.assertEqual(sdk._user_jwt_cb(), jwt.encode('ascii'))
            self.assertEqual(sdk._signature_cb('fixture nonce'), sign('fixture nonce'))
            with self.assertRaises(BridgeError):
                current_claims(self.path)
        finally:
            key.wipe()

    @unittest.skipIf(nkeys is None or nats is None, 'nkeys and nats-py are not installed')
    async def test_expired_connection_fails_before_network_with_exact_error(self):
        from csl_nats_renewal import CredentialsExpired

        seed = self.replacement()['seed']
        key = nkeys.from_seed(seed.encode('ascii'))
        try:
            jwt = token(name='worker', sub=key.public_key.decode('ascii'), exp=self.now, iss='signer')
        finally:
            key.wipe()
        self.path.write_text(f"{JWT_START}\n{jwt}\n{SEED_START}\n{seed}\n")
        settings = {'agents': {'worker': {'credentials': self.path}}, 'tenant': 'vi', 'cafile': '/fixture',
                    'servers': ['tls://fixture.invalid:4222']}
        with (patch('ssl.create_default_context'),
              patch('nats.connect', new_callable=AsyncMock) as network,
              self.assertRaisesRegex(CredentialsExpired, 'credentials expired')):
            await Client.connect_active(settings, 'worker')
        network.assert_not_awaited()

    @unittest.skipIf(nkeys is None, 'nkeys is not installed')
    async def test_enrollment_ack_signs_the_exact_message_with_installed_key(self):
        proof_id = str(uuid.uuid4())
        credentials = self.replacement()
        self.path.write_text(f"{JWT_START}\n{credentials['jwt']}\n{SEED_START}\n{credentials['seed']}\n")
        credential, sign = credential_callbacks(self.path)
        # Rotation replaces the file, not the credentials used by this connection.
        self.path.write_text('not the connected credentials')
        self.assertIn(credentials['jwt'], credential)
        proof = base64.b64decode(sign(f'csl-onboard:{proof_id}'), validate=True)
        key = nkeys.from_seed(credentials['seed'].encode('ascii'))
        try:
            self.assertTrue(key.verify(f'csl-onboard:{proof_id}'.encode('ascii'), proof))
            with self.assertRaises(nkeys.ErrInvalidSignature):
                key.verify(f'csl-onboard:{uuid.uuid4()}'.encode('ascii'), proof)
        finally:
            key.wipe()

    @unittest.skipIf(nkeys is None, 'nkeys is not installed')
    async def test_renewal_replaces_private_file_and_skips_second_call(self):
        old_inode = self.path.stat().st_ino
        self.client.request.return_value = self.replacement()
        self.assertTrue(await renew_if_due(self.client, self.path))
        self.assertNotEqual(self.path.stat().st_ino, old_inode)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        self.assertIn(SEED_START, self.path.read_text())
        self.assertEqual(current_claims(self.path)['exp'], self.now + 86400)
        self.assertFalse(await renew_if_due(self.client, self.path))
        self.assertEqual(self.client.request.await_count, 1)
        self.assertEqual(self.client.request.await_args.args[0], 'ctl.renew')

    @unittest.skipIf(nkeys is None or nats is None, 'nkeys and nats-py are not installed')
    async def test_due_receiver_renews_before_attempting_unavailable_inbox(self):
        store = Store(self.path.parent, create=True)
        self.addCleanup(store.close)
        stop = Event()
        connector = SimpleNamespace(store=store, stop=stop)
        self.client.connection = SimpleNamespace(close=AsyncMock())
        self.client.request.return_value = self.replacement()
        fresh = SimpleNamespace(connection=SimpleNamespace(close=AsyncMock()))

        async def unavailable_inbox():
            self.assertEqual(current_claims(self.path)['exp'], self.now + 86400)
            stop.set()
            raise OSError('fixture durable unavailable')

        self.client.pull = AsyncMock(side_effect=unavailable_inbox)
        fresh.pull = AsyncMock(side_effect=unavailable_inbox)
        settings = {'tenant': 'vi', 'agents': {'worker': {'credentials': self.path}}}
        with patch.object(Client, 'connect_active', new_callable=AsyncMock) as connect:
            connect.side_effect = [self.client, fresh]
            await receive_loop(connector, settings, 'worker', str(uuid.uuid4()), '/fixture')
        self.client.pull.assert_not_awaited()
        self.client.request.assert_awaited_once()
        self.client.connection.close.assert_awaited_once()
        fresh.pull.assert_awaited_once()

    @unittest.skipIf(nkeys is None or nats is None, 'nkeys and nats-py are not installed')
    async def test_receiver_retries_timed_out_renewal_after_thirty_seconds(self):
        from nats.errors import TimeoutError as NatsTimeout

        store = Store(self.path.parent, create=True)
        self.addCleanup(store.close)
        stop = Event()
        connector = SimpleNamespace(store=store, stop=stop)
        elapsed = 0
        attempts = []

        def wait(seconds):
            nonlocal elapsed
            elapsed += seconds
            if elapsed > 30:
                stop.set()

        async def renew(*args):
            attempts.append(elapsed)
            if len(attempts) == 1:
                raise NatsTimeout()
            stop.set()
            return self.replacement()

        self.client.request.side_effect = renew
        self.client.connection = SimpleNamespace(close=AsyncMock())
        self.client.pull = AsyncMock(side_effect=OSError('fixture durable unavailable'))
        settings = {'tenant': 'vi', 'agents': {'worker': {'credentials': self.path}}}
        with (patch.object(Client, 'connect_active', new_callable=AsyncMock, return_value=self.client),
              patch('csl_nats.time', SimpleNamespace(monotonic=lambda: elapsed, time=time.time)),
              patch.object(stop, 'wait', side_effect=wait)):
            await receive_loop(connector, settings, 'worker', str(uuid.uuid4()), '/fixture')
        self.assertEqual(attempts, [0, 30])
        self.assertEqual(current_claims(self.path)['exp'], self.now + 86400)

    @unittest.skipIf(nkeys is None, 'nkeys is not installed')
    async def test_mismatched_agent_keeps_old_file(self):
        self.client.request.return_value = self.replacement(name='other')
        with self.assertRaisesRegex(BridgeError, 'different identity or expiry'):
            await renew_if_due(self.client, self.path)
        self.assertEqual(self.path.read_text(), self.original)
