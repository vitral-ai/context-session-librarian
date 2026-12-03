"""Fresh manifest retention checks, including native watcher dispatch."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import threading
import unittest
from unittest.mock import Mock, patch

from csl_sync_state import State, SyncError, exclusive
from csl_sync_watch import process_birth, watch_owner, watch_identity
from csl_workspace import validate_fetch
from csl_workspace_fetch import retained
from csl_workspace_response import failure, validate
from csl_workspace_spool import request_digest
from csl_workspace_worker import execute
import csl_sync_mutation as broker

NATIVE = '019a0000-0000-7000-8000-000000000001'
REQUEST = '11111111-2222-4333-8444-555555555555'
RAW = json.dumps(dict(format='vitral-workspace/1', objects=['a'*64], logical_bytes=4)).encode()
MANIFEST = hashlib.sha256(RAW).hexdigest()


def request():
    value = dict(v=1, provider='codex', native_id=NATIVE, request_id=REQUEST,
                 manifest_id=MANIFEST, source_generation=3)
    return dict({k:v for k,v in value.items() if k != 'v'}, schema_version=1,
                expected_watch_pid=os.getpid(), expected_watch_birth=process_birth(os.getpid()),
                request_sha256=request_digest(value), action='retained')


class RetainedTests(unittest.TestCase):
    def test_closed_codec_and_action_specific_receipt(self):
        q = request()
        self.assertEqual(validate_fetch(q), q)
        reply = retained(q, lambda: (RAW, 3))
        self.assertEqual(validate(q, reply), dict(request_id=REQUEST,
            request_sha256=q['request_sha256'], manifest_id=MANIFEST, result='retained'))
        for wrong in (dict(reply, result='fetched'), dict(reply, retained=True),
                      dict(reply, manifest_id='b'*64)):
            with self.subTest(wrong=wrong), self.assertRaises(SyncError): validate(q, wrong)
        with self.assertRaises(SyncError):
            validate(dict(q, action='fetch'), reply)
        for changes in ({'action':'unknown'}, {'source_generation':4}, {'source_generation':True},
                        {'manifest_id':'b'*64}, {'destination':'/caller/path'}):
            with self.subTest(changes=changes), self.assertRaises(SyncError):
                validate_fetch(dict(q, **changes))

    def test_fresh_missing_drift_and_transient_responses(self):
        q = request()
        loader = Mock(return_value=(RAW, 3))
        self.assertEqual(retained(q, loader)['result'], 'retained')
        loader.side_effect = SyncError('not_found', status=404)
        with self.assertRaises(SyncError) as error: retained(q, loader)
        self.assertEqual(validate(q, failure(q, error.exception))['error'], 'manifest_mismatch')
        self.assertFalse(error.exception.retryable)
        self.assertEqual(loader.call_count, 2)
        for response in ((RAW, 4), (RAW, True), (RAW+b' ', 3)):
            with self.subTest(response=response), self.assertRaises(SyncError) as error:
                retained(q, lambda: response)
            self.assertEqual(error.exception.code, 'manifest_mismatch')
        loader.side_effect = SyncError('unavailable', status=503, retryable=True)
        with self.assertRaises(SyncError) as error: retained(q, loader)
        self.assertTrue(validate(q, failure(q, error.exception))['retryable'])

    def test_worker_uses_native_lock_but_never_destination_or_fetch_journal(self):
        from csl_sync_writer import native_lock
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            home = Path(temp).resolve()
            stack.enter_context(patch.dict(os.environ, {'CODEX_HOME':str(home/'codex'),
                                                        'CLAUDE_CONFIG_DIR':str(home/'claude')}))
            state = State(home/'profile'); stack.callback(state.close)
            state.set('settings', dict(enabled=True, kind='local', endpoint='https://fixture.invalid'))
            state.set('device_id', '11111111-1111-4111-8111-111111111111')
            tokens = Mock(); tokens.access_token.return_value = 'fixture-only'
            stack.enter_context(patch('csl_sync_auth.Tokens', return_value=tokens))
            stack.enter_context(patch('csl_sync_writer.Writer.attest', return_value='a'*24))
            stack.enter_context(patch('csl_standalone_writer.installed_host',
                                     return_value=(home/'absent-host', home/'absent-host'/'vitral-host')))
            destination = stack.enter_context(patch('csl_workspace_fetch.Destination',
                                                    side_effect=AssertionError('destination accessed')))
            journal = state.root/'workspace-fetch'/'codex'/NATIVE/(REQUEST+'.json')
            journal.parent.mkdir(parents=True); journal.write_bytes(b'existing fetched journal unchanged')
            before = journal.read_bytes()
            def load(registry, binding):
                with self.assertRaises(SyncError):
                    with native_lock('codex', NATIVE): pass
                return RAW, 3
            loader = stack.enter_context(patch('csl_workspace_worker.manifest_loader', side_effect=load))
            self.assertEqual(execute(state, request())['result'], 'retained')
            self.assertEqual(execute(state, request())['result'], 'retained')
            self.assertEqual(loader.call_count, 2)
            with native_lock('codex', NATIVE):
                with self.assertRaises(SyncError) as error: execute(state, request())
            self.assertEqual(error.exception.code, 'collector_busy')
            self.assertEqual(loader.call_count, 2)
            self.assertEqual(journal.read_bytes(), before)
            destination.assert_not_called()
            self.assertFalse((home/'absent-host').exists())

    def test_native_cli_retained_keeps_exact_verified_watcher(self):
        with tempfile.TemporaryDirectory() as temp:
            state = State(Path(temp)/'profile')
            try:
                state.set('settings', dict(enabled=True, kind='local', endpoint='https://fixture.invalid'))
                q = request()
                command = [sys.executable, '-E', str(Path(__file__).resolve().parents[1]/'csl'),
                           'sync', '--home', str(state.root), 'workspace-fetch', '--json-stdin']
                with exclusive(state.root) as fd, watch_owner(state):
                    owner = watch_identity(state)
                    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                             stderr=subprocess.PIPE)
                    try:
                        child.stdin.write(json.dumps(q).encode()); child.stdin.close(); child.stdin = None
                        deadline = time.monotonic()+15
                        while not broker.serve(state, fd):
                            if child.poll() is not None or time.monotonic() > deadline:
                                self.fail('retained CLI did not dispatch')
                            time.sleep(.01)
                        stdout, stderr = child.communicate(timeout=15)
                        self.assertEqual(child.returncode, 1, stderr)
                        answer = json.loads(stdout)
                        self.assertEqual(validate(q, answer)['error'], 'not_paired')
                        self.assertEqual(watch_identity(state), owner)
                        with self.assertRaises(SyncError):
                            with exclusive(state.root): pass
                    finally:
                        if child.poll() is None: child.kill(); child.communicate()
                    wrong = dict(q, expected_watch_birth=['wrong-birth'])
                    result = subprocess.run(command, input=json.dumps(wrong).encode(),
                                            capture_output=True, timeout=15)
                    self.assertEqual(json.loads(result.stdout)['error'], 'collector_not_running')
            finally:
                state.close()

    def test_authenticated_http_checks_current_manifest_without_objects(self):
        from csl_workspace_worker import manifest_loader
        from csl_sync_http import Registry
        from csl_workspace_worker import WorkspaceHTTP
        calls = []
        response = {'status':200, 'generation':'3', 'raw':RAW}
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def do_GET(self):
                calls.append((self.path, self.headers.get('Authorization')))
                self.send_response(response['status'])
                self.send_header('X-Vitral-Workspace-Generation', response['generation'])
                body = response['raw'] if response['status'] == 200 else b'{"error":{"code":"not_found"}}'
                self.send_header('Content-Length', str(len(body)))
                self.end_headers(); self.wfile.write(body)
        server = ThreadingHTTPServer(('127.0.0.1',0), Handler)
        self.addCleanup(server.server_close); self.addCleanup(server.shutdown)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        tokens = Mock(); tokens.access_token.return_value = 'fixture-collector-token'
        registry = Registry('http://127.0.0.1:'+str(server.server_port)+'/session-registry/v1',
                            tokens, http=WorkspaceHTTP(attempts=1))
        q = request()
        load = lambda: manifest_loader(registry, q)
        self.assertEqual(retained(q, load)['result'], 'retained')
        response['generation'] = '4'
        with self.assertRaises(SyncError) as error: retained(q, load)
        self.assertEqual(error.exception.code, 'manifest_mismatch')
        response['status'] = 404
        with self.assertRaises(SyncError) as error: retained(q, load)
        self.assertEqual(error.exception.code, 'manifest_mismatch')
        self.assertEqual(calls, [('/session-registry/v1/sessions/codex/'+NATIVE+
                                  '/workspace/manifests/'+MANIFEST, 'Bearer fixture-collector-token')]*3)
