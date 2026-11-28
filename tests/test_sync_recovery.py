"""Synthetic fixed-purpose recovery, consent preservation and exact retries."""
import base64
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_recovery import read_request, recover
from csl_sync_state import State, SyncError, private_json, read_private_json


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = State(Path(self.temp.name) / 'profile')
        self.addCleanup(self.state.close)
        self.device = self.state.get('device_id')
        self.settings = dict(kind='local', enabled=True, endpoint='https://registry.example/v1',
            token_endpoint='https://identity.example/native-auth/v1/token', manual_browser=True, callback_port=8765)
        self.state.set('settings', self.settings)
        self.state.set('registered', True)
        self.state.set('selection_policy', {'selection': 'folders', 'folders': ['/synthetic']})
        self.state.set('last_error', 'registry_unavailable')
        self.state.save_session('codex', 'synthetic', {'status': 'synced', 'snapshot_id': 'retained'})
        self.credentials = dict(access_token='SECRET', refresh_token='SECRET', refresh_state='ready',
                                expires_at=time.time()+600, session_id='old-session')
        private_json(self.state.root / 'credentials.json', self.credentials)
        self.request = dict(schema_version=1, enrollment_id=str(uuid.uuid4()), environment_id=str(uuid.uuid4()),
            generation=3, host_id='host-'+'a'*16, challenge_id=str(uuid.uuid4()),
            expires_at='2099-01-01T00:00:00Z', expected_account_id='a'*24,
            expected_device_id=self.device, receipt_base64=base64.urlsafe_b64encode(b'{"synthetic":true}').decode().rstrip('='),
            proof='-----BEGIN SSH SIGNATURE-----\nsynthetic\n-----END SSH SIGNATURE-----\n')
        self.result = {key: self.request[key] for key in ('enrollment_id', 'environment_id', 'generation', 'host_id')}
        self.result.update(state='recovered', expires_at='2099-02-01T00:00:00Z')

    def attest(self, url, method, **kwargs):
        if url.endswith('/session-registry/authorize'):
            return dict(kind='collector', device_id=self.device, account_id='a'*24)
        self.assertEqual(url, 'https://identity.example/vitral-connect/v1/enrollments/'+self.request['enrollment_id']+'/recover')
        self.assertEqual(method, 'POST')
        self.assertFalse(kwargs['retry'])
        self.assertEqual(json.loads(kwargs['data']), {key: self.request[key] for key in ('challenge_id', 'receipt_base64', 'proof')})
        self.assertLess(len(kwargs['data']), 20*1024)
        return self.result

    def test_bounded_closed_input(self):
        self.assertEqual(read_request(io.BytesIO(json.dumps(self.request).encode())), self.request)
        for change in ({'unexpected': 'url'}, {'generation': True}, {'enrollment_id': '../token'},
                       {'receipt_base64': 'a'}, {'proof': 'SECRET'}, {'expires_at': '2099-01-01'}):
            with self.subTest(change=change), self.assertRaises(SyncError):
                read_request(io.BytesIO(json.dumps(dict(self.request, **change)).encode()))
        for raw in (b'x'*32769, b'{"schema_version":1,"schema_version":1}'):
            with self.assertRaises(SyncError): read_request(io.BytesIO(raw))

    def test_submit_and_cached_exact_retry_preserve_state(self):
        before = (self.state.get('settings'), self.state.get('selection_policy'), self.state.session('codex', 'synthetic'))
        with patch('csl_sync_http.HTTP.request', side_effect=self.attest) as http:
            self.assertEqual(recover(self.state, self.request), self.result)
            self.assertEqual(recover(self.state, self.request), self.result)
        self.assertEqual(http.call_count, 3)  # authorize+POST, then authorize only
        self.assertEqual(before, (self.state.get('settings'), self.state.get('selection_policy'), self.state.session('codex', 'synthetic')))
        self.assertEqual(self.state.get('last_error'), 'registry_unavailable')
        journals = list(self.state.root.glob('connect-recovery-*.json'))
        self.assertEqual(len(journals), 1)
        self.assertNotIn('SECRET', journals[0].read_text())
        with patch('csl_sync_http.HTTP.request') as http, self.assertRaisesRegex(SyncError, 'recovery_request_conflict'):
            recover(self.state, dict(self.request, proof=self.request['proof']+'\n'))
        http.assert_not_called()

    def test_consent_is_separate_and_retains_checkpoints(self):
        # Offline old auth must not prevent a fresh, explicitly requested consent.
        private_json(self.state.root/'credentials.json', {'refresh_state': 'revoked'})
        def sign_in(tokens, **options):
            self.assertEqual(options['device_id'], self.device)
            self.assertEqual(options['callback_port'], 8765)
            self.assertLessEqual(options['timeout'], 180)
            options['browser']('https://identity.example/authorize?private=one-time')
            path = self.state.root/'connect-recovery-authorization.json'
            self.assertEqual(read_private_json(path)['authorization_url'], 'https://identity.example/authorize?private=one-time')
            candidate = dict(self.credentials, session_id='fresh-session')
            options['validate'](candidate)
            tokens._save(candidate)
        with patch('csl_sync_recovery.Tokens.sign_in', autospec=True, side_effect=sign_in) as signin, patch('csl_sync_http.HTTP.request', side_effect=self.attest) as http:
            first = recover(self.state, self.request, consent=True)
            second = recover(self.state, self.request, consent=True)
            self.assertEqual(first, dict(state='consent_ready', enrollment_id=self.request['enrollment_id'], challenge_id=self.request['challenge_id']))
            self.assertEqual(first, second)
            self.assertEqual(signin.call_count, 1)
            self.assertTrue(all(call.args[0].endswith('/authorize') for call in http.call_args_list))
        self.assertFalse((self.state.root/'connect-recovery-authorization.json').exists())
        self.assertEqual(self.state.session('codex', 'synthetic')['snapshot_id'], 'retained')

    def test_wrong_account_consent_preserves_old_credentials(self):
        def sign_in(tokens, **options):
            candidate = dict(self.credentials, access_token='WRONG_ACCOUNT', session_id='new')
            options['validate'](candidate)
            tokens._save(candidate)
        with patch('csl_sync_recovery.Tokens.sign_in', autospec=True, side_effect=sign_in), patch('csl_sync_http.HTTP.request', return_value=dict(kind='collector', device_id=self.device, account_id='b'*24)), self.assertRaisesRegex(SyncError, 'recovery_owner_mismatch'):
            recover(self.state, self.request, consent=True)
        self.assertEqual(read_private_json(self.state.root/'credentials.json'), self.credentials)

    def test_uncertain_refresh_never_submits(self):
        private_json(self.state.root/'credentials.json', dict(self.credentials, refresh_state='inflight', refresh_started_at=time.time()))
        with patch('csl_sync_http.HTTP.request') as http, self.assertRaisesRegex(SyncError, 'refresh_outcome_unknown'):
            recover(self.state, self.request)
        http.assert_not_called()

    def test_revoked_device_cannot_replace_credentials_during_fresh_consent(self):
        def sign_in(tokens, **options):
            options['validate'](dict(self.credentials, session_id='fresh-session'))
            tokens._save(dict(self.credentials, session_id='fresh-session'))
        with patch('csl_sync_recovery.Tokens.sign_in', autospec=True, side_effect=sign_in), patch('csl_sync_http.HTTP.request', side_effect=SyncError('forbidden', status=403)), self.assertRaisesRegex(SyncError, 'forbidden'):
            recover(self.state, self.request, consent=True)
        self.assertEqual(read_private_json(self.state.root/'credentials.json'), self.credentials)

    def test_challenge_expiring_during_consent_preserves_old_credentials(self):
        def sign_in(tokens, **options):
            with patch('csl_sync_recovery.time.time', return_value=4102444801):
                options['validate'](dict(self.credentials, session_id='new'))
            tokens._save(dict(self.credentials, session_id='new'))
        with patch('csl_sync_recovery.Tokens.sign_in', autospec=True, side_effect=sign_in), patch('csl_sync_http.HTTP.request', side_effect=self.attest), self.assertRaisesRegex(SyncError, 'recovery_challenge_expired'):
            recover(self.state, self.request, consent=True)
        self.assertEqual(read_private_json(self.state.root/'credentials.json'), self.credentials)

    @unittest.skipIf(os.name == 'nt', 'POSIX host forwards TERM/INT')
    def test_consent_process_interrupt_cleans_private_url_and_preserves_credentials(self):
        script = textwrap.dedent('''
            import json, signal, sys
            from unittest.mock import patch
            from csl_sync_recovery import recover
            from csl_sync_state import State
            state = State(sys.argv[1])
            request = json.loads(sys.argv[2])
            def wait_for_owner(tokens, **options):
                options['browser']('https://identity.example/private-consent')
                print('ready', flush=True)
                signal.pause()
            try:
                with patch('csl_sync_recovery.Tokens.sign_in', autospec=True, side_effect=wait_for_owner):
                    recover(state, request, consent=True)
            except KeyboardInterrupt:
                sys.exit(130)
            finally:
                state.close()
        ''')
        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=signum):
                child = subprocess.Popen([sys.executable, '-c', script, str(self.state.root), json.dumps(self.request)],
                    cwd=Path(__file__).resolve().parents[1], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    # communicate has a deadline even if consent fails before readiness.
                    import selectors
                    with selectors.DefaultSelector() as ready:
                        ready.register(child.stdout, selectors.EVENT_READ)
                        self.assertTrue(ready.select(timeout=5), 'consent did not become ready')
                        self.assertEqual(child.stdout.readline(), 'ready\n')
                    authorization = self.state.root/'connect-recovery-authorization.json'
                    self.assertTrue(authorization.exists())
                    child.send_signal(signum)
                    out, err = child.communicate(timeout=5)
                    self.assertEqual(child.returncode, 130, err)
                    self.assertEqual(out, '')
                    self.assertFalse(authorization.exists())
                    self.assertEqual(read_private_json(self.state.root/'credentials.json'), self.credentials)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.communicate()

    def test_lost_response_retry_is_exact_and_never_automatic(self):
        attempts = []
        def request(url, method, **kwargs):
            if url.endswith('/recover'):
                attempts.append(kwargs['data'])
                if len(attempts) == 1:
                    raise SyncError('registry_unavailable', retryable=True)
            return self.attest(url, method, **kwargs)
        with patch('csl_sync_http.HTTP.request', side_effect=request):
            with self.assertRaisesRegex(SyncError, 'registry_unavailable'):
                recover(self.state, self.request)
            self.assertEqual(len(attempts), 1)
            self.assertEqual(recover(self.state, self.request), self.result)
        self.assertEqual(attempts[0], attempts[1])

    def test_official_parser_failure_contract_never_leaks_payload(self):
        import codex_sessions as csl
        from csl_sync import command
        args = csl.build_parser().parse_args(['sync', '--home', str(self.state.root),
            'recover-connect-enrollment', '--json-stdin'])
        class Input:
            buffer = io.BytesIO(json.dumps(self.request).encode())
        for error, expected in ((SyncError('registry_unavailable', retryable=True), 75),
                                (SyncError('recovery_sign_in_required', status=403), 1)):
            Input.buffer.seek(0)
            out, err = io.StringIO(), io.StringIO()
            with patch('sys.stdin', Input()), patch('csl_sync_http.HTTP.request', side_effect=error), redirect_stdout(out), redirect_stderr(err), self.assertRaises(SystemExit) as stopped:
                command(args, csl)
            self.assertEqual(stopped.exception.code, expected)
            self.assertEqual(out.getvalue(), '')
            self.assertNotIn('SECRET', err.getvalue())
            self.assertNotIn(self.request['proof'], err.getvalue())
            self.assertEqual(self.state.get('last_error'), 'registry_unavailable')

    def test_expiry_identity_and_response_refusals(self):
        for change in ({'expires_at': '2000-01-01T00:00:00Z'}, {'expected_device_id': str(uuid.uuid4())}):
            with patch('csl_sync_http.HTTP.request') as http, self.assertRaises(SyncError):
                recover(self.state, dict(self.request, **change))
            http.assert_not_called()
        for change in ({'extra': 'SECRET'}, {'generation': 4}, {'host_id': 'host-'+'b'*16}):
            with patch('csl_sync_http.HTTP.request', side_effect=[dict(kind='collector', device_id=self.device, account_id='a'*24), dict(self.result, **change)]), self.assertRaisesRegex(SyncError, 'invalid_recovery_response'):
                recover(self.state, self.request)


if __name__ == '__main__': unittest.main()
