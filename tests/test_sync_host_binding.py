"""Host metadata CAS over the same native installation lock on all platforms."""
from contextlib import redirect_stdout, redirect_stderr
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_host_binding import bind, execute, validate, registration_environment
from csl_sync_state import State, SyncError, exclusive, private_json
from csl_sync_watch import watch_owner, watch_identity
from csl_sync_engine import Collector
import csl_sync_mutation as broker

ACCOUNT = 'a' * 24
BINDING = {'host_id': 'host-' + 'b' * 16, 'environment_id': '22222222-2222-4222-8222-222222222222'}


class BindingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.state = State(self.root / 'profile'); self.addCleanup(self.state.close)
        self.device = self.state.get('device_id')
        self.settings = dict(enabled=True, kind='local', environment='user supplied', label='fixture',
                             endpoint='https://registry.invalid/v1', token_endpoint='https://identity.invalid/token')
        self.state.set('settings', self.settings)
        self.state.set('registered', True)
        self.state.set('selection_policy', {'mode': 'all'})
        self.state.set('last_error', 'old diagnostic')
        self.state.save_session('codex', 'fixture', {'status': 'synced', 'snapshot_id': 'checkpoint'})
        self.state.select('codex', 'fixture', True)
        private_json(self.state.root / 'credentials.json', dict(access_token='PRIVATE', refresh_state='ready', expires_at=time.time()+600))
        self.q = dict(schema_version=1, account_id=ACCOUNT, device_id=self.device,
                      expected_binding=None, binding=BINDING)
        self.identity = dict(account_id=ACCOUNT, device_id=self.device)

    def snapshot(self):
        return (self.state.get('settings'), self.state.get('device_id'), self.state.get('selection_policy'),
                self.state.get('last_error'), self.state.session('codex', 'fixture'), self.state.selection('codex', 'fixture'),
                (self.state.root / 'credentials.json').read_bytes())

    def apply(self, q=None, identity=None, publish_error=None):
        q = q or self.q
        environment = q['binding']['environment_id'] if q['binding'] else self.settings['environment']
        with patch('csl_sync.attest_installation', return_value=identity or self.identity), \
                patch.object(Collector, 'register', side_effect=publish_error,
                             return_value=dict(id=self.device, kind='local', environment=environment)) as register:
            answer = bind(self.state, q)
        return answer, register

    def test_cas_replay_detach_preserves_all_collector_state(self):
        before = self.snapshot()
        first, register = self.apply()
        self.assertEqual(first, dict(schema_version=1, device_id=self.device, binding=BINDING, persisted=True, published=True))
        register.assert_called_once()
        self.assertEqual(self.apply()[0], first)
        other = dict(BINDING, host_id='host-'+'c'*16)
        with self.assertRaisesRegex(SyncError, 'host_binding_conflict'):
            self.apply(dict(self.q, binding=other))
        self.assertEqual(self.state.get('host_binding')['binding'], BINDING)
        detached, _ = self.apply(dict(self.q, expected_binding=BINDING, binding=None))
        self.assertIsNone(detached['binding'])
        self.assertEqual(before, self.snapshot())

    def test_owner_or_device_mismatch_never_changes_binding(self):
        for identity in (dict(self.identity, account_id='c'*24), dict(self.identity, device_id='other')):
            with self.subTest(identity=identity), self.assertRaisesRegex(SyncError, 'host_binding_owner_mismatch'):
                self.apply(identity=identity)
            self.assertIsNone(self.state.get('host_binding'))

    def test_publication_failure_is_persisted_not_published_and_replay_retries(self):
        answer, _ = self.apply(publish_error=SyncError('registry_unavailable', retryable=True))
        self.assertTrue(answer['persisted']); self.assertFalse(answer['published'])
        self.assertEqual(self.state.get('host_binding')['binding'], BINDING)
        self.assertTrue(self.apply()[0]['published'])

    def test_nonlocal_profile_refuses_before_attestation_and_persistence(self):
        for kind in ('environment', 'workload', None):
            self.state.set('settings', dict(self.settings, kind=kind))
            with patch('csl_sync.attest_installation') as attest, self.assertRaisesRegex(SyncError, 'host_binding_unsupported_kind'):
                bind(self.state, self.q)
            attest.assert_not_called()
            self.assertIsNone(self.state.get('host_binding'))

    def test_publication_requires_exact_registry_device_kind_and_environment(self):
        for receipt in ({}, {'id': self.device, 'kind': 'local'},
                        dict(id='other', kind='local', environment=BINDING['environment_id']),
                        dict(id=self.device, kind='workload', environment=BINDING['environment_id']),
                        dict(id=self.device, kind='local', environment='other')):
            with self.subTest(receipt=receipt), patch('csl_sync.attest_installation', return_value=self.identity), \
                    patch.object(Collector, 'register', return_value=receipt):
                answer = bind(self.state, self.q)
                self.assertTrue(answer['persisted']); self.assertFalse(answer['published'])

    def test_registration_projects_only_exact_personal_identity_including_reconsent(self):
        self.apply()
        registry = Mock()
        registry.tokens.access_token.return_value = 'PRIVATE'
        registry.http.request.return_value = dict(kind='collector', **self.identity)
        for registered in (True, False):
            self.state.set('registered', registered)
            Collector(self.state, registry, None).register()
            args, kwargs = registry.call.call_args
            self.assertEqual(args, ('PUT', '/devices/' + self.device))
            self.assertEqual(kwargs['body']['environment'], BINDING['environment_id'])
            self.assertEqual(kwargs['body']['kind'], 'local')
        registry.http.request.return_value = dict(kind='collector', account_id='d'*24, device_id=self.device)
        self.assertEqual(registration_environment(self.state, registry), 'user supplied')
        self.state.set('settings', dict(self.settings, kind='workload'))
        registry.http.request.reset_mock()
        self.assertEqual(registration_environment(self.state, registry), 'user supplied')
        registry.http.request.assert_not_called()

    def test_bound_registration_refreshes_identity_lookup_then_publishes(self):
        from csl_sync_http import Registry
        self.apply()
        tokens, http = Mock(), Mock()
        tokens.access_token.side_effect = lambda force_refresh=False: 'NEW' if force_refresh else 'ACCESS'
        http.request.side_effect = [SyncError('unauthenticated', status=401),
            dict(kind='collector', **self.identity),
            dict(id=self.device, kind='local', environment=BINDING['environment_id'])]
        Collector(self.state, Registry(self.settings['endpoint'], tokens, http=http), None).register()
        self.assertEqual(tokens.access_token.call_args_list.count(unittest.mock.call(force_refresh=True)), 1)
        tokens.revoke_locally.assert_not_called()
        self.assertEqual([c.args[0] for c in http.request.call_args_list], [
            'https://identity.invalid/session-registry/authorize',
            'https://identity.invalid/session-registry/authorize',
            self.settings['endpoint'] + '/devices/' + self.device])
        published = json.loads(http.request.call_args.kwargs['data'])
        self.assertEqual(published['environment'], BINDING['environment_id'])
        self.assertFalse(http.request.call_args_list[0].kwargs['retry'])

    def test_bound_registration_revokes_local_credentials_before_propagating(self):
        from csl_sync_auth import Tokens
        from csl_sync_http import Registry
        self.apply()
        before = self.state.get('host_binding')
        tokens, http = Tokens(self.state.root, self.settings), Mock()
        http.request.side_effect = SyncError('session_revoked', status=401)
        with self.assertRaisesRegex(SyncError, 'session_revoked'):
            Collector(self.state, Registry(self.settings['endpoint'], tokens, http=http), None).register()
        self.assertEqual(http.request.call_count, 1)
        self.assertEqual(json.loads((self.state.root / 'credentials.json').read_text()), {'refresh_state': 'revoked'})
        self.assertEqual(self.state.get('host_binding'), before)

    def test_closed_input_and_response_reject_type_and_identity_drift(self):
        from csl_sync_host_binding import validate_response
        for changes in ({'schema_version': True}, {'extra': 1}, {'account_id': 'A'*24},
                        {'device_id': 'bad'}, {'binding': {'host_id': 'bad', 'environment_id': 'bad'}},
                        {'expected_binding': []}):
            with self.subTest(changes=changes), self.assertRaises(SyncError): validate(dict(self.q, **changes))
        valid = self.apply()[0]
        validate_response(self.q, valid)
        for changes in ({'published': 1}, {'schema_version': True}, {'binding': None}, {'device_id': 'other'}, {'extra': True}):
            with self.subTest(changes=changes), self.assertRaises(SyncError): validate_response(self.q, dict(valid, **changes))

    def test_contended_lock_has_no_attestation_or_mutation(self):
        before = self.snapshot()
        with exclusive(self.state.root), patch('csl_sync.attest_installation') as attest, self.assertRaisesRegex(SyncError, 'collector_busy'):
            bind(self.state, self.q)
        attest.assert_not_called()
        self.assertEqual(before, self.snapshot())
        self.assertIsNone(self.state.get('host_binding'))

    def test_real_cli_and_inherited_worker_register_same_device_under_live_lock(self):
        state, device = self.state, self.device
        calls = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_): pass
            def do_POST(self):
                self.rfile.read(int(self.headers.get('Content-Length', '0')))
                calls.append(('POST', self.path))
                self.reply(dict(kind='collector', account_id=ACCOUNT, device_id=device))
            def do_PUT(self):
                data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                calls.append(('PUT', self.path, data))
                # Neither the supervisor nor its worker ever drops the lock.
                with self.assert_locked(): pass
                self.reply({'id': device, 'kind': data['kind'], 'environment': data['environment']})
            def assert_locked(self):
                from contextlib import contextmanager
                @contextmanager
                def locked():
                    try:
                        with exclusive(state.root): raise AssertionError('collector lock lost')
                    except SyncError as error:
                        if error.code != 'collector_busy': raise
                    yield
                return locked()
            def reply(self, value):
                data = json.dumps(value).encode()
                self.send_response(200); self.send_header('Content-Length', str(len(data)))
                self.end_headers(); self.wfile.write(data)
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        self.addCleanup(server.server_close); self.addCleanup(server.shutdown)
        base = 'http://127.0.0.1:' + str(server.server_port)
        state.set('settings', dict(self.settings, endpoint=base+'/v1', token_endpoint=base+'/token'))
        cli = [sys.executable, '-E', str(Path(__file__).resolve().parents[1]/'csl'), 'sync',
               '--home', str(state.root), 'bind-host-environment', '--json-stdin']
        env = dict(os.environ, HOME=str(self.root/'home'), CODEX_HOME=str(self.root/'codex'),
                   CLAUDE_CONFIG_DIR=str(self.root/'claude'))
        with exclusive(state.root) as fd, watch_owner(state):
            before = watch_identity(state)
            child = subprocess.Popen(cli, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                child.stdin.write(json.dumps(self.q).encode()); child.stdin.close(); child.stdin = None
                deadline = time.monotonic()+15
                while not broker.serve(state, fd):
                    if child.poll() is not None or time.monotonic() > deadline: self.fail('binding CLI did not dispatch')
                    time.sleep(.01)
                stdout, stderr = child.communicate(timeout=15)
                self.assertEqual(child.returncode, 0, stderr)
                self.assertEqual(json.loads(stdout), dict(schema_version=1, device_id=device, binding=BINDING, persisted=True, published=True))
                self.assertEqual(watch_identity(state), before)
            finally:
                if child.poll() is None: child.kill(); child.communicate()
        puts = [call for call in calls if call[0] == 'PUT']
        self.assertEqual(len(puts), 1)
        self.assertEqual(puts[0][1], '/v1/devices/'+device)
        self.assertEqual(puts[0][2]['environment'], BINDING['environment_id'])
        self.assertNotIn('PRIVATE', stdout.decode()+stderr.decode())


if __name__ == '__main__': unittest.main()
