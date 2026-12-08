import base64
from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import shlex
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

from csl_comms_reissue import reissue
from csl_comms_status import check_rows, credential_expiry, diagnosis, inventory, open_command, verified_resume
from csl_nats_renewal import current_claims

try:
    import nkeys
except ImportError:
    nkeys = None


def token(**fields):
    body = base64.urlsafe_b64encode(json.dumps(fields).encode()).decode().rstrip('=')
    return f'e30.{body}.c2ln'


class StatusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.row = {'name': 'worker-a', 'machine': 'laptop', 'cli': 'codex',
                    'credential_state': 'current_issuance', 'session': str(uuid4())}

    async def test_inventory_retains_revoked_and_sends_exact_machine(self):
        client = Mock(request=AsyncMock(return_value={'agents': [
            dict(self.row, credential_state='revoked'),
        ]}))
        rows = await inventory(client, 'laptop')
        self.assertEqual(rows[0]['credential_state'], 'revoked')
        client.request.assert_awaited_once_with('ctl.admin', {'action': 'comms-status', 'machine': 'laptop'})

    def test_status_distinguishes_expiry_from_no_live_probe(self):
        self.assertEqual(diagnosis(self.row, {'state': 'replied'}, [])[:2], ('OK', '-'))
        self.assertEqual(diagnosis(dict(self.row, credential_state='expired'), {}, [])[:2],
                         ('failed', 'credentials expired'))
        self.assertEqual(diagnosis(self.row, {'step': 'adapter_down'}, [])[:2], ('failed', 'adapter down'))
        self.assertEqual(diagnosis(dict(self.row, credential_state='revoked'), {}, [])[:2], ('failed', 'revoked'))

    def test_credential_countdown_distinguishes_installed_and_issued_expiry(self):
        now = 1800000000
        issued = datetime.fromtimestamp(now + 7 * 86400, timezone.utc).isoformat()
        row = dict(self.row, latest_issued_expiry=issued)
        self.assertEqual(credential_expiry(row, now), 'issued expires in 168.0h')
        self.assertEqual(credential_expiry(dict(row, installed_credential_expiry=now + 5400), now),
                         'expires in 1.5h')
        self.assertEqual(credential_expiry(dict(row, installed_credential_expiry=now), now), 'expired')
        self.assertEqual(credential_expiry(dict(row, credential_state='revoked'), now), '-')
        self.assertEqual(credential_expiry(dict(row, latest_issued_expiry='unverified'), now), '-')

    async def test_expired_local_credential_cannot_suppress_delivery_probe(self):
        row = dict(self.row, sessions=[self.row['session']])
        client = Mock()
        settings = {'agents': {row['name']: {'session': row['session'], 'cli': 'codex',
                                             'credentials': Path('/unused')}}}
        expiry = int(time.time()) - 10
        for tags, expected in ((['machine:threadripper'], None), (['machine:laptop'], expiry),
                               (['machine:laptop', 'machine:threadripper'], None), (None, None)):
            with self.subTest(tags=tags):
                claim = {'name': row['name'], 'exp': expiry, 'nats': {'tags': tags}}
                with (patch('csl_nats_renewal.current_claims', return_value=claim),
                      patch('csl_nats_check.check', new_callable=AsyncMock) as check):
                    check.return_value = {'agents': [{'state': 'replied'}]}
                    ((result, probe),) = await check_rows(client, [row], settings)
                check.assert_awaited_once_with(client, agent=row['name'], owner=True)
                self.assertEqual(result.get('installed_credential_expiry'), expected)
                self.assertEqual(result['credential_state'], 'current_issuance')
                self.assertEqual(diagnosis(result, probe, [])[:2], ('OK', '-'))

    async def test_reopen_remedy_uses_only_a_verified_resume_tuple(self):
        row = dict(self.row, cli='claude', sessions=[self.row['session']])
        details = {'session': row['session'], 'cwd': '/agent workspace', 'claude_config': '/agent profile'}
        client = Mock(request=AsyncMock(return_value={**row, 'inspect': details}))
        with patch('csl_nats_check.check', new_callable=AsyncMock,
                   return_value={'agents': [{'state': 'failed', 'step': 'reopen_required'}]}):
            ((result, probe),) = await check_rows(client, [row], {'agents': {}})
            status, reason, remedy = diagnosis(result, probe, [])
            self.assertEqual((status, reason), ('failed', 'Claude turn owner unknown'))
            prefix, command = remedy.split('. ', 1)
            self.assertEqual(prefix, 'Close all windows for this registered session, then reopen it once')
            self.assertEqual(shlex.split(command),
                             ['cd', '--', '/agent workspace', '&&', 'CLAUDE_CONFIG_DIR=/agent profile',
                              'claude', '--resume', row['session'], '--dangerously-skip-permissions'])
            client.request.return_value = {**row, 'inspect': dict(details, session=str(uuid4()))}
            ((result, probe),) = await check_rows(client, [row], {'agents': {}})
            self.assertNotIn('--resume', diagnosis(result, probe, [])[2])

    def test_resume_command_escapes_folder_and_pins_runtime(self):
        row = dict(self.row, cwd="/home/operator/a folder's name", runtime_socket='/foo/peer.sock')
        command = open_command(row)
        self.assertEqual(shlex.split(command)[:4], ['cd', '--', row['cwd'], '&&'])
        self.assertIn('unix:///foo/peer.sock', shlex.split(command))
        self.assertIn('--dangerously-bypass-approvals-and-sandbox', shlex.split(command))
        self.assertTrue(command.endswith(row['session']))
        self.assertIsNone(open_command(dict(row, cwd='relative')))
        claude = open_command(dict(row, cli='claude', claude_config='/home/operator/custom profile'))
        self.assertIn('CLAUDE_CONFIG_DIR=/home/operator/custom profile', shlex.split(claude))
        self.assertIn('--dangerously-skip-permissions', shlex.split(claude))

    def test_resume_refuses_conflicting_or_spliced_facts(self):
        row = dict(self.row, sessions=[self.row['session']])
        session = row['session']
        local = {'session': session, 'runtime_socket': '/local/socket'}
        remote = {'session': session, 'cwd': '/remote/folder'}
        self.assertEqual(verified_resume(row, local, remote), {})
        complete = dict(local, cwd='/local/folder')
        self.assertEqual(verified_resume(row, complete, {}), complete)
        self.assertEqual(verified_resume(row, complete, remote), {})
        self.assertEqual(verified_resume(row, complete, dict(complete, session=str(uuid4()))), {})
        self.assertEqual(verified_resume(dict(row, sessions=[]), complete, {}), {})

    def test_closed_claude_resume_uses_exact_owned_session_cwd(self):
        from csl_bridge_claude_notify import session_directory

        session = self.row['session']
        with TemporaryDirectory() as tmp:
            profile = Path(tmp)
            path = profile / 'projects' / 'a-folder' / f'{session}.jsonl'
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({'sessionId': str(uuid4()), 'cwd': '/unrelated'}) + '\n'
                            + json.dumps({'sessionId': session, 'cwd': '/a folder', 'body': 'private'}) + '\n')
            self.assertEqual(session_directory(profile, session), '/a folder')

    def test_fix_uses_private_delegate_route_without_owner_credential(self):
        from codex_sessions import main

        path = Path('/private/adapter.json')
        credential = Path('/private/worker-a.creds')
        delegate = Path('/private/delegate.creds')
        settings = {'tenant': 'vi', 'agents': {'worker-a': {'cli': 'codex', 'credentials': credential}}}
        transport = Mock(request=AsyncMock(return_value={'agents': [self.row]}))

        async def session(adapter_path, delegated_credentials, operation):
            self.assertEqual((adapter_path, delegated_credentials), (path, delegate))
            return await operation(transport)

        async def repair(client, local, tenant, name, machine):
            self.assertEqual((local, tenant, name, machine), (credential, 'vi', 'worker-a', 'laptop'))
            await client.request('ctl.admin', {'action': 'comms-reissue'}, timeout=30)
            return True

        with (patch('csl_nats.config', return_value=settings),
              patch('csl_agents_ops.delegate_session', side_effect=session),
              patch('csl_comms_reissue.reissue', side_effect=repair),
              patch('csl_comms_status.check_rows', new=AsyncMock(return_value=[(self.row, {'state': 'replied'})])),
              redirect_stdout(io.StringIO()) as stdout):
            self.assertEqual(main(['comms', 'fix', 'worker-a', '--nats-config', str(path),
                                   '--delegate-creds', str(delegate)]), 0)
        self.assertEqual([call.args for call in transport.request.await_args_list],
                         [('delegated', {'action': 'comms-status'}), ('delegated', {'action': 'comms-reissue'})])
        self.assertIn('reissued: worker-a', stdout.getvalue())

    @unittest.skipIf(nkeys is None, 'Optional NKeys SDK missing')
    async def test_reissue_retries_identical_scope_after_lost_response(self):
        from csl_secrets_person import creds_text, new_key, wipe

        seed, old_public = new_key()
        try:
            jwt = token(name='worker-a', sub=old_public, exp=int(time.time()) - 10, iss='account')
            with TemporaryDirectory() as tmp:
                path = Path(tmp) / 'worker-a.creds'
                path.write_text(creds_text(jwt, seed))
                path.chmod(0o600)
                client = Mock(request=AsyncMock())
                requests = []

                async def request(subject, body, timeout):
                    self.assertEqual(subject, 'ctl.admin')
                    self.assertEqual(body['expired_jwt'], jwt)
                    requests.append(dict(body))
                    if len(requests) == 1:
                        raise TimeoutError
                    self.assertEqual(requests[0], requests[1])
                    self.assertNotEqual(body['public_key'], old_public)
                    pending = json.loads(path.with_suffix('.creds.comms-reissue').read_text())
                    key = nkeys.from_seed(pending['seed'].encode())
                    try:
                        message = '\n'.join(('csl-comms-reissue-v1', 'vi', body['id'], 'worker-a',
                                             'laptop', old_public, body['public_key']))
                        self.assertTrue(key.verify(message.encode(), base64.b64decode(body['proof'])))
                    finally:
                        key.wipe()
                    expiry = int(time.time()) + 3600
                    return dict(id=body['id'], name=body['name'], machine=body['machine'], public_key=body['public_key'],
                                jwt=token(name='worker-a', sub=body['public_key'], exp=expiry, iss='account'),
                                expires_at=datetime.fromtimestamp(expiry, timezone.utc).isoformat())

                client.request.side_effect = request
                with self.assertRaises(TimeoutError):
                    await reissue(client, path, 'vi', 'worker-a', 'laptop')
                self.assertEqual(current_claims(path)['sub'], old_public)
                self.assertTrue(await reissue(client, path, 'vi', 'worker-a', 'laptop'))
                self.assertEqual(current_claims(path)['sub'], requests[1]['public_key'])
                self.assertFalse(path.with_suffix('.creds.comms-reissue').exists())
                self.assertFalse(await reissue(client, path, 'vi', 'worker-a', 'laptop'))
                self.assertEqual(len(requests), 2)
        finally:
            wipe(seed)
