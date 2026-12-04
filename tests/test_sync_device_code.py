"""Personal device approval over real HTTP, with a deterministic polling clock."""
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.parse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_auth import Tokens, discover
from csl_sync_state import State, SyncError, private_json, read_private_json


class DeviceCodeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csl-device-approval-')
        self.state = State(Path(self.tmp.name) / 'state')
        self.forms, self.poll_times, self.displayed = [], [], []
        self.elapsed = 0
        self.replies = [(200, {'token_type': 'Bearer', 'access_token': 'private-access',
                              'refresh_token': 'private-refresh', 'expires_in': 600})]
        self.approval = dict(device_code='private-device-code', user_code='ABCD-EFGH',
                             expires_in=600, interval=5)
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def send(self, status, value):
                data = json.dumps(value).encode()
                self.send_response(status)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            def do_GET(self):
                self.send(200, dict(authorization_endpoint=owner.origin + '/authorize',
                    token_endpoint=owner.origin + '/token',
                    device_authorization_endpoint=owner.origin + '/device',
                    code_challenge_methods_supported=['S256']))
            def do_POST(self):
                fields = urllib.parse.parse_qs(self.rfile.read(int(self.headers['Content-Length'])).decode())
                owner.forms.append((self.path, fields))
                if self.path == '/device':
                    return self.send(200, dict(verification_uri=owner.origin + '/verify', **owner.approval))
                owner.poll_times.append(owner.elapsed)
                self.send(*owner.replies.pop(0))

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.origin = 'http://127.0.0.1:' + str(self.server.server_port)
        self.thread = threading.Thread(target=lambda: self.server.serve_forever(poll_interval=.01), daemon=True)
        self.thread.start()
        self.config = dict(client_id='personal-client', scope='session_sync offline_access',
                           **discover(self.origin + '/discovery'))
        self.tokens = Tokens(self.state.root, self.config)

    def tearDown(self):
        self.server.shutdown(); self.server.server_close(); self.thread.join(2)
        self.state.close(); self.tmp.cleanup()

    def sleep(self, seconds):
        self.assertGreater(seconds, 0)
        self.elapsed += seconds

    def sign_in(self, **options):
        return self.tokens.sign_in_device_code(display=lambda *args: self.displayed.append(args),
            device_id=self.state.get('device_id'), device_label='Fixture collector',
            monotonic=lambda: self.elapsed, sleep=self.sleep, **options)

    def test_pending_slow_down_and_owner_validation_before_private_save(self):
        self.replies[:0] = [(400, {'error': 'authorization_pending'}), (400, {'error': 'slow_down'})]
        def validate(value):
            self.assertEqual(value['access_token'], 'private-access')
            self.assertFalse(self.tokens.path.exists())
        progress = []
        result = self.sign_in(validate=validate, progress=progress.append,
                              expected_account_id='a' * 24)
        self.assertTrue(result['signed_in'])
        self.assertNotIn('private', json.dumps(result))
        self.assertEqual(self.poll_times, [5, 10, 20])
        self.assertTrue(progress)
        self.assertEqual(self.displayed, [(self.origin + '/verify', 'ABCD-EFGH')])
        self.assertEqual(self.forms[0][1], {'client_id': ['personal-client'],
            'scope': ['session_sync offline_access'], 'installation_id': [self.state.get('device_id')],
            'device_label': ['Fixture collector'], 'expected_account_id': ['a' * 24]})
        for _, form in self.forms[1:]:
            self.assertEqual(form, {'grant_type': ['urn:ietf:params:oauth:grant-type:device_code'],
                'client_id': ['personal-client'], 'device_code': ['private-device-code']})
        if os.name != 'nt': self.assertEqual(self.tokens.path.stat().st_mode & 0o777, 0o600)

    def test_denial_and_server_expiry_stop_without_replacing_previous_credentials(self):
        for code, expected in [('access_denied', 'sign_in_denied'), ('expired_token', 'sign_in_timeout')]:
            with self.subTest(code=code):
                previous = {'refresh_state': 'ready', 'access_token': 'previous-private'}
                private_json(self.tokens.path, previous)
                self.replies = [(400, {'error': code})]
                with self.assertRaisesRegex(SyncError, expected): self.sign_in()
                self.assertEqual(read_private_json(self.tokens.path), previous)

    def test_local_expiry_waits_default_interval_and_never_polls_after_deadline(self):
        del self.approval['interval']
        self.approval['expires_in'] = 11
        self.replies = [(400, {'error': 'authorization_pending'})] * 2
        with self.assertRaisesRegex(SyncError, 'sign_in_timeout'): self.sign_in()
        self.assertEqual(self.poll_times, [5, 10])
        self.assertEqual(self.elapsed, 11)
        self.assertFalse(self.tokens.path.exists())

    def test_transport_timeout_backs_off_without_http_retries(self):
        real = self.tokens._exchange
        calls = []
        def exchange(fields, **options):
            calls.append(self.elapsed)
            if len(calls) == 1: raise SyncError('registry_unavailable', retryable=True)
            return real(fields, **options)
        with patch.object(self.tokens, '_exchange', side_effect=exchange): self.sign_in()
        self.assertEqual(calls, [5, 15])

    def test_invalid_response_or_wrong_owner_never_saves(self):
        with self.assertRaisesRegex(SyncError, 'sign_in_owner_mismatch'):
            self.sign_in(validate=lambda _: (_ for _ in ()).throw(SyncError('sign_in_owner_mismatch')))
        self.assertFalse(self.tokens.path.exists())
        for key, value in [('interval', True), ('expires_in', float('inf')), ('user_code', '\x1b[2J')]:
            original = dict(self.approval)
            self.approval[key] = value
            with self.subTest(key=key), self.assertRaisesRegex(SyncError, 'invalid_device_authorization_response'):
                self.sign_in()
            self.approval = original
        self.assertFalse(self.tokens.path.exists())

    def test_cli_device_output_and_exact_timeout_retry_never_expose_device_code(self):
        from codex_sessions import build_parser
        from csl_sync import command
        args = build_parser().parse_args(['sync', '--home', str(self.state.root), 'sign-in',
            '--endpoint', self.origin + '/registry', '--discovery-url', self.origin + '/discovery',
            '--client-id', 'personal-client', '--device-code'])
        self.state.close()
        out, err = io.StringIO(), io.StringIO()
        def flow(**options):
            options['display'](self.origin + '/verify', 'ABCD-EFGH')
            options['progress'](10)
            raise SyncError('sign_in_timeout')
        with patch('csl_sync.Tokens.sign_in_device_code', side_effect=flow), patch('csl_sync.launch_collector_browser') as browser:
            with redirect_stdout(out), redirect_stderr(err), self.assertRaises(SystemExit) as exit:
                command(args, None)
        self.assertEqual(exit.exception.code, 2)
        browser.assert_not_called()
        self.assertEqual(out.getvalue(), '')
        self.assertIn('COLLECTOR user code: ABCD-EFGH', err.getvalue())
        self.assertIn('--device-code', err.getvalue())
        self.assertNotIn('private-device-code', err.getvalue())
        self.state = State(args.sync_home)

    def test_late_poll_or_validation_never_saves_and_poll_uses_remaining_timeout(self):
        for late_at in ('poll', 'validation'):
            with self.subTest(late_at=late_at):
                self.elapsed = 0
                self.replies = [(200, {'token_type': 'Bearer', 'access_token': 'private-access',
                                      'refresh_token': 'private-refresh', 'expires_in': 600})]
                real = self.tokens._exchange
                validated = []
                def exchange(fields, **options):
                    self.assertEqual(options['timeout'], 5)
                    value = real(fields, **options)
                    if late_at == 'poll': self.elapsed = 25
                    return value
                def validate(value):
                    validated.append(True)
                    self.elapsed = 25
                with patch.object(self.tokens, '_exchange', side_effect=exchange), \
                        patch.object(self.tokens.http.opener, 'open', wraps=self.tokens.http.opener.open) as opened:
                    with self.assertRaisesRegex(SyncError, 'sign_in_timeout'):
                        self.sign_in(timeout=10, validate=validate)
                self.assertEqual([call.kwargs['timeout'] for call in opened.call_args_list], [10, 5])
                self.assertEqual(validated, [] if late_at == 'poll' else [True])
                self.assertFalse(self.tokens.path.exists())

    def test_device_oauth_errors_are_opted_in_per_request_only(self):
        import urllib.error
        from csl_sync_http import HTTP, DEVICE_CODE_ERRORS
        http = HTTP(attempts=1)
        for code in DEVICE_CODE_ERRORS:
            for device in (False, True, False):
                failure = urllib.error.HTTPError(self.origin + '/token', 400, 'fixture', {},
                    io.BytesIO(json.dumps({'error': code}).encode()))
                with self.subTest(code=code, device=device), \
                        patch.object(http.opener, 'open', side_effect=failure), \
                        self.assertRaises(SyncError) as raised:
                    http.request(self.origin + '/token', 'POST', data=b'fixture', device_code=device)
                self.assertEqual(raised.exception.code, code if device else 'http_400')

    def test_deadline_at_dispatch_is_a_typed_timeout_without_a_poll(self):
        reads_after_wait = []
        def clock():
            if self.elapsed >= 5:
                reads_after_wait.append(True)
                # The wait condition passes just before expiry; dispatch samples
                # the expired deadline once and must not open a token request.
                return 5 if len(reads_after_wait) == 1 else 10
            return self.elapsed
        with self.assertRaisesRegex(SyncError, 'sign_in_timeout'):
            self.tokens.sign_in_device_code(display=lambda *args: None, timeout=10,
                device_id=self.state.get('device_id'), monotonic=clock, sleep=self.sleep)
        self.assertEqual(self.poll_times, [])
        self.assertFalse(self.tokens.path.exists())

    def test_only_automatic_pre_code_client_refusal_falls_back_to_pkce(self):
        from codex_sessions import build_parser
        from csl_sync import command
        # Exercise the real authorization request; no code has been issued.
        original = self.tokens.http.request
        def refused(url, *args, **options):
            if url.endswith('/device'):
                raise SyncError('unauthorized_client', status=400)
            return original(url, *args, **options)
        for explicit in (False, True):
            args = build_parser().parse_args(['sync', '--home', str(self.state.root), 'sign-in',
                '--endpoint', self.origin + '/registry', '--discovery-url', self.origin + '/discovery',
                '--client-id', 'personal-client'] + (['--device-code'] if explicit else []))
            self.state.close()
            with patch('csl_sync.headless_sign_in', return_value=True), \
                    patch('csl_sync_auth.HTTP.request', side_effect=refused), \
                    patch('csl_sync.Tokens.sign_in', return_value={'signed_in': True}) as pkce, \
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                if explicit:
                    with self.assertRaises(SystemExit) as exited: command(args, None)
                    self.assertEqual(exited.exception.code, 2)
                    pkce.assert_not_called()
                else:
                    command(args, None)
                    pkce.assert_called_once()
            self.state = State(args.sync_home)
            self.assertFalse(self.tokens.path.exists())

    def reuse_args(self):
        from codex_sessions import build_parser
        return build_parser().parse_args(['sync', '--home', str(self.state.root), 'sign-in',
            '--endpoint', self.origin + '/registry', '--discovery-url', self.origin + '/discovery',
            '--client-id', 'personal-client', '--reuse-existing', '--expected-account-id', 'a' * 24])

    def prepare_reuse(self):
        args = self.reuse_args()
        settings = dict(self.config, endpoint=args.endpoint, discovery_url=args.discovery_url,
                        audience=None, kind='local', environment=None, label=args.label, enabled=True)
        self.state.set('settings', settings)
        self.state.set('selection_policy', {'selection': 'new', 'configured_at': 'fixture'})
        self.state.set('registered', True)
        self.tokens._save({'access_token': 'private-access', 'refresh_token': 'private-refresh',
                           'refresh_state': 'ready', 'expires_at': 9999999999})
        return args

    def test_reuse_does_not_request_consent_or_lock_out_running_watcher(self):
        from csl_sync import command
        from csl_sync_state import exclusive
        args = self.prepare_reuse()
        device = self.state.get('device_id')
        before = self.state.get('settings'), self.state.get('selection_policy')
        identity = {'kind': 'collector', 'account_id': 'a' * 24, 'device_id': device}
        out = io.StringIO()
        with exclusive(self.state.root), patch('csl_sync.HTTP.request', return_value=identity), \
                patch('csl_sync.discover') as discovery, patch('csl_sync.Tokens.sign_in') as consent, \
                redirect_stdout(out):
            command(args, None)
        discovery.assert_not_called(); consent.assert_not_called()
        self.assertTrue(json.loads(out.getvalue())['reused'])
        self.assertEqual(json.loads(out.getvalue())['account_id'], 'a' * 24)
        self.assertEqual(before, (self.state.get('settings'), self.state.get('selection_policy')))
        self.assertTrue(self.state.get('registered'))
        self.assertNotIn('private-', out.getvalue())

    def test_reuse_wrong_owner_profile_or_missing_consent_does_not_silently_reauthorize(self):
        from csl_sync import reuse_sign_in
        args = self.prepare_reuse()
        device = self.state.get('device_id')
        for identity in ({'kind': 'collector', 'account_id': 'b' * 24, 'device_id': device},
                         {'kind': 'collector', 'account_id': 'a' * 24, 'device_id': 'different'},
                         {'kind': 'workload_collector', 'account_id': 'a' * 24, 'device_id': device}):
            with patch('csl_sync.HTTP.request', return_value=identity):
                with self.assertRaisesRegex(SyncError, 'sign_in_owner_mismatch'): reuse_sign_in(self.state, args)
        with patch('csl_sync.HTTP.request', side_effect=SyncError('forbidden')):
            with self.assertRaisesRegex(SyncError, 'forbidden'): reuse_sign_in(self.state, args)
        args.endpoint += '/different'
        with patch('csl_sync.HTTP.request') as http:
            with self.assertRaisesRegex(SyncError, 'sign_in_profile_mismatch'): reuse_sign_in(self.state, args)
        http.assert_not_called()
        self.assertTrue(self.state.get('registered'))

    def test_headless_detection_is_conservative_and_explicit_browser_modes_win(self):
        from csl_sync import headless_sign_in
        with patch('csl_sync.sys.platform', 'linux'), patch.dict(os.environ, {}, clear=True):
            self.assertTrue(headless_sign_in())
            for key in ('DISPLAY', 'WAYLAND_DISPLAY', 'BROWSER'):
                with patch.dict(os.environ, {key: 'fixture'}): self.assertFalse(headless_sign_in())
        with patch('csl_sync.sys.platform', 'darwin'), patch.dict(os.environ, {}, clear=True):
            self.assertFalse(headless_sign_in())

    def test_reuse_keeps_forced_refresh_and_revocation_lifecycle(self):
        from csl_sync import reuse_sign_in
        args = self.prepare_reuse()
        identity = {'kind': 'collector', 'account_id': 'a' * 24, 'device_id': self.state.get('device_id')}
        refreshed = {'token_type': 'Bearer', 'access_token': 'new-private',
                     'refresh_token': 'new-refresh', 'expires_in': 600}
        with patch('csl_sync_http.HTTP.request', side_effect=[SyncError('unauthenticated', status=401), refreshed, identity]) as http:
            with redirect_stdout(io.StringIO()): self.assertTrue(reuse_sign_in(self.state, args))
        self.assertEqual(http.call_count, 3)
        self.assertEqual(read_private_json(self.tokens.path)['access_token'], 'new-private')
        with patch('csl_sync_http.HTTP.request', side_effect=SyncError('session_revoked', status=403)):
            with self.assertRaisesRegex(SyncError, 'session_revoked'): reuse_sign_in(self.state, args)
        self.assertEqual(read_private_json(self.tokens.path), {'refresh_state': 'revoked'})
