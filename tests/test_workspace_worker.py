"""Native watcher rendezvous and installed-identity workspace wire."""
from contextlib import ExitStack, nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch, Mock

from csl_sync_state import State, SyncError, exclusive
from csl_sync_watch import watch_owner, watch_identity, process_birth
from csl_workspace_worker import execute, manifest_loader
from csl_workspace_spool import request_digest
import csl_sync_mutation as broker

NATIVE = '019a0000-0000-7000-8000-000000000001'
REQUEST = '11111111-2222-4333-8444-555555555555'
DEVICE = '11111111-1111-4111-8111-111111111111'


def request():
    return dict(schema_version=1, expected_watch_pid=os.getpid(),
                expected_watch_birth=process_birth(os.getpid()), provider='codex',
                native_id=NATIVE, request_id=REQUEST, request_sha256='a'*64, action='publish')


class WorkspaceWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name).resolve()
        self.state = State(self.home/'profile'); self.addCleanup(self.state.close)

    def test_native_cli_workspace_rendezvous_keeps_verified_watcher_lock(self):
        self.state.set('settings', {'enabled':True, 'kind':'local', 'endpoint':'https://fixture.invalid'})
        command = [sys.executable, '-E', str(Path(__file__).resolve().parents[1]/'csl'),
                   'sync', '--home', str(self.state.root), 'workspace-push', '--json-stdin']
        with exclusive(self.state.root) as fd, watch_owner(self.state):
            before = watch_identity(self.state)
            child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                child.stdin.write(json.dumps(request()).encode()); child.stdin.close(); child.stdin = None
                deadline = time.monotonic()+15
                # Do not contend with the client's initial queue publication.
                # Once visible, publication can still hold queue.lock briefly;
                # match the watch loop's next bounded pass in that case.
                queued = self.state.root/'writer-mutation'/'request.json'
                while not (queued.exists() and broker.serve(self.state, fd)):
                    if child.poll() is not None:
                        stdout, stderr = child.communicate(timeout=5)
                        self.fail('workspace CLI did not dispatch: '
                                  f'exit={child.returncode}, stdout={stdout!r}, stderr={stderr!r}')
                    if time.monotonic() > deadline:
                        self.fail('workspace CLI did not dispatch before deadline')
                    time.sleep(.01)
                stdout, stderr = child.communicate(timeout=15)
                self.assertEqual(child.returncode, 1, stderr)
                answer = json.loads(stdout)
                self.assertEqual(answer, dict(request_id=REQUEST, digest='a'*64,
                                              error='not_paired', retryable=False))
                self.assertEqual(watch_identity(self.state), before)
                with self.assertRaises(SyncError):
                    with exclusive(self.state.root): pass
            finally:
                if child.poll() is None: child.kill(); child.communicate()

    def test_unpaired_cli_does_not_create_profile(self):
        root = self.home/'absent'
        result = subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1]/'csl'),
                    'sync', '--home', str(root), 'workspace-push', '--json-stdin'],
                    input=json.dumps(request()).encode(), capture_output=True, timeout=15)
        self.assertEqual(json.loads(result.stdout)['error'], 'not_paired')
        self.assertFalse(root.exists())

    def test_manifest_generation_is_from_same_authenticated_response(self):
        class Registry:
            def download(inner, path, sink, limit, *, response_headers):
                self.assertIn('/codex/'+NATIVE+'/workspace/manifests/', path)
                sink.write(b'fixture')
                response_headers['X-Vitral-Workspace-Generation'] = inner.header
        registry = Registry()
        binding = dict(provider='codex', native_id=NATIVE, manifest_id='b'*64)
        for header in (None, '01', '-1', 'true', str(2**63)):
            registry.header = header
            with self.subTest(header=header), self.assertRaises(SyncError):
                manifest_loader(registry, binding)
        registry.header = '0'
        self.assertEqual(manifest_loader(registry, binding), (b'fixture', 0))

    def test_positive_local_writer_and_host_expected_binding_must_match(self):
        from csl_workspace_worker import local_binding
        state = Mock()
        state.get.return_value = DEVICE
        state.session.return_value = {'writer':{'registry_id':'ss_fixture'}}
        registry = Mock(endpoint='https://fixture.invalid/session-registry/v1')
        registry.call.return_value = dict(state='none', registry_session_id='ss_fixture')
        publish = dict(provider='codex', native_id=NATIVE, request_id=REQUEST,
                       digest='a'*64, manifest_id='b'*64, parent='none',
                       device_id=DEVICE, generation=3, pin='move')
        with patch('csl_sync_writer.write_headers', return_value={'X-Vitral-Session-Writer':'3'}):
            binding = local_binding(state,registry,publish,'a'*24)
            self.assertEqual((binding['generation'],binding['session_id'],binding['pin']), (3,'ss_fixture',True))
            for change in ({'generation':2}, {'device_id':NATIVE}):
                with self.subTest(change=change), self.assertRaises(SyncError):
                    local_binding(state,registry,dict(publish,**change),'a'*24)

    def test_http_download_copies_only_single_requested_public_header(self):
        from email.message import Message
        import io
        from csl_sync_http import HTTP
        for values, expected in ((['3'],'3'), (['3','4'],None), ([],None)):
            response = Mock()
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=False)
            response.headers = Message()
            for value in values: response.headers.add_header('X-Vitral-Workspace-Generation',value)
            response.headers.add_header('Set-Cookie','synthetic-private-cookie')
            response.read.side_effect = [b'fixture',b'']
            http = HTTP(); http.opener = Mock(); http.opener.open.return_value = response
            metadata = {'X-Vitral-Workspace-Generation':None}
            sink = io.BytesIO()
            http.download('https://fixture.invalid',{},sink,1024,response_headers=metadata)
            self.assertEqual(metadata,{'X-Vitral-Workspace-Generation':expected})
            self.assertEqual(sink.getvalue(),b'fixture')

    def test_native_state_resolution_requires_server_id_and_known_identity_match(self):
        from csl_workspace_worker import resolved_session_id
        registry = Mock()
        publish = dict(provider='codex', native_id=NATIVE)
        for response in ({'state':'none'}, {'state':'saved', 'registry_session_id':None},
                         {'state':'none','registry_session_id':'../other'},
                         {'state':'unexpected','registry_session_id':'ss_fixture'}):
            registry.call.return_value = response
            with self.subTest(response=response), self.assertRaises(SyncError):
                resolved_session_id(registry,publish)
        for phase in ('none', 'saved'):
            registry.call.return_value = dict(state=phase, registry_session_id='ss_fixture')
            self.assertEqual(resolved_session_id(registry,publish,'ss_fixture'),'ss_fixture')
            with self.assertRaises(SyncError) as error:
                resolved_session_id(registry,publish,'ss_other')
            self.assertEqual(error.exception.code,'workspace_request_conflict')
        self.assertTrue(all(call.args[0] == 'GET' for call in registry.call.call_args_list))

    def test_installed_worker_own_bearer_and_lost_commit_reply_exact_readback(self):
        host = self.home/'host'
        spool = host/'workspace-spool'/NATIVE/REQUEST
        (spool/'objects').mkdir(parents=True)
        for path in (host, spool.parent.parent, spool.parent, spool, spool/'objects'):
            path.chmod(0o700)
        raw = b'synthetic pack'
        oid = hashlib.sha256(raw).hexdigest()
        manifest = json.dumps(dict(format='vitral-workspace/1', objects=[oid], logical_bytes=len(raw))).encode()
        mid = hashlib.sha256(manifest).hexdigest()
        publish = dict(v=1, request_id=REQUEST, provider='codex', native_id=NATIVE,
                       host_id='host-0123456789abcdef', keeper_id='live-'+NATIVE,
                       manifest_id=mid, parent='none', objects=[oid], spooled=[oid],
                       created_at='2026-12-03T02:00:00Z')
        publish['digest'] = request_digest(publish)
        for name, data in (('manifest.json',manifest), ('objects/'+oid,raw),
                           ('publish.json',json.dumps(publish).encode())):
            path = spool/name; path.write_bytes(data); path.chmod(0o600)
        calls, stored = [], set()
        from csl_workspace_commitment import operation_digest
        receipt = dict(request_id=REQUEST, session_id='ss_fixture',
                       device_id=DEVICE, generation=0, parent='none', manifest_id=mid,
                       pin=False, result='committed', committed_at='2026-12-03T02:00:01Z')
        receipt['request_sha256'] = operation_digest('commit', dict(receipt, account_id='a'*24))
        committed = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def respond(self, status, body):
                body = json.dumps(dict(body, server_time="2026-12-03T03:30:00Z")).encode()
                self.send_response(status); self.send_header('Content-Length', str(len(body)))
                self.end_headers(); self.wfile.write(body)
            def capture(self):
                calls.append((self.command, self.path, dict(self.headers)))
                return self.rfile.read(int(self.headers.get('Content-Length',0)))
            def do_GET(self):
                self.capture()
                if self.path.endswith('/state'):
                    self.respond(200, dict(state='none', registry_session_id='ss_fixture'))
                elif committed: self.respond(200, receipt)
                else: self.respond(404, {'error':{'code':'workspace_request_unknown'}})
            def do_PUT(self):
                data = self.capture(); stored.add(hashlib.sha256(data).hexdigest())
                self.respond(200, {'id':oid, 'stored':True})
            def do_POST(self):
                data = self.capture()
                if self.path.endswith('/objects/missing'):
                    self.respond(200, {'missing':[v for v in json.loads(data)['ids'] if v not in stored]})
                else:
                    committed.append(data)
                    # The durable commit succeeds but its reply is lost.
                    self.close_connection = True
        server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        self.addCleanup(server.server_close); self.addCleanup(server.shutdown)
        endpoint = 'http://127.0.0.1:'+str(server.server_port)+'/session-registry/v1'
        self.state.set('settings', {'enabled':True,'kind':'local','endpoint':endpoint})
        self.state.set('device_id', DEVICE)
        tokens = Mock(); tokens.access_token.return_value = 'synthetic-private-bearer'
        q = request(); q['request_sha256'] = publish['digest']
        with ExitStack() as stack:
            stack.enter_context(patch('csl_sync_auth.Tokens', return_value=tokens))
            stack.enter_context(patch('csl_sync_writer.Writer.attest', return_value='a'*24))
            stack.enter_context(patch('csl_standalone_writer.installed_host', return_value=(host,host/'vitral-host')))
            stack.enter_context(patch('csl_sync_writer.native_lock', side_effect=lambda *args, **kwargs:nullcontext()))
            stack.enter_context(patch('csl_sync_writer.write_headers', return_value={}))
            with self.assertRaises(SyncError): execute(self.state,q)
            answer = execute(self.state,dict(q,action='readback'))
        self.assertEqual(answer['result'], 'committed')
        self.assertEqual(answer['manifest_id'], mid)
        self.assertEqual(answer['digest'], publish['digest'])
        self.assertNotEqual(answer['digest'], receipt['request_sha256'])
        self.assertEqual(committed, [manifest])
        self.assertNotIn('synthetic-private-bearer', json.dumps(answer))
        self.assertNotIn('server_time', answer)
        for method,path,headers in calls:
            self.assertTrue(path.startswith('/session-registry/v1/sessions/codex/'+NATIVE+'/workspace/'))
            self.assertEqual(headers['Authorization'],'Bearer synthetic-private-bearer')
            self.assertNotIn('X-Vitral-Session-Writer',headers)
        post = [headers for method,path,headers in calls if path.endswith('/manifests')][0]
        self.assertEqual(post['Idempotency-Key'], REQUEST)
        self.assertEqual(post['X-Vitral-Workspace-Request-Sha256'],receipt['request_sha256'])

    def test_http_removed_device_returns_terminal_not_paired(self):
        import io
        import urllib.error
        from csl_workspace_worker import WorkspaceHTTP
        from csl_workspace_response import failure, validate
        http = WorkspaceHTTP(attempts=1)
        http.opener = Mock()
        http.opener.open.side_effect = urllib.error.HTTPError(
            'https://fixture.invalid', 403, 'forbidden', {},
            io.BytesIO(b'{"error":{"code":"device_removed"}}'))
        with self.assertRaises(SyncError) as raised:
            http.request('https://fixture.invalid')
        self.assertEqual(raised.exception.code, 'device_removed')
        for restoring in (False, True):
            req = request()
            if restoring:
                req.update(manifest_id='b'*64, source_generation=0, action='fetch')
            receipt = validate(req, failure(req, raised.exception))
            self.assertEqual(receipt['error'], 'not_paired')
            self.assertFalse(receipt['retryable'])
            self.assertEqual(receipt['request_id'], req['request_id'])

    def test_http_unsettled_pin_limit_is_terminal_request_bound_refusal(self):
        import io
        import urllib.error
        from csl_workspace_worker import WorkspaceHTTP
        from csl_workspace_response import failure, validate
        http = WorkspaceHTTP(attempts=3)
        http.opener = Mock()
        http.opener.open.side_effect = urllib.error.HTTPError(
            'https://fixture.invalid', 409, 'conflict', {},
            io.BytesIO(b'{"error":{"code":"workspace_pin_limit"},"server_time":"fixture"}'))
        with self.assertRaises(SyncError) as raised:
            http.request('https://fixture.invalid', method='POST', retry=True)
        req = request()
        receipt = validate(req, failure(req, raised.exception))
        self.assertEqual(receipt, dict(request_id=req['request_id'],
            digest=req['request_sha256'], error='workspace_pin_limit', retryable=False))
        self.assertEqual(http.opener.open.call_count, 1)

    def test_http_stale_parent_survives_worker_receipt_codec(self):
        import io
        import urllib.error
        from csl_workspace_worker import WorkspaceHTTP
        from csl_workspace_response import failure, validate
        for reason in ('b'*64, 'none', '', 'secret fixture text', {'head':'b'*64}):
            http = WorkspaceHTTP(attempts=1)
            http.opener = Mock()
            body = json.dumps({'error':{'code':'workspace_head_moved', 'reason':reason},
                               'authorization':'never expose'}).encode()
            http.opener.open.side_effect = urllib.error.HTTPError(
                'https://fixture.invalid', 409, 'conflict', {}, io.BytesIO(body))
            with self.assertRaises(SyncError) as raised:
                http.request('https://fixture.invalid')
            receipt = failure(request(), raised.exception)
            wire = json.loads(json.dumps(receipt))
            self.assertEqual(validate(request(), wire), receipt)
            if reason in ('b'*64, 'none'):
                self.assertEqual(wire['head'], reason)
            else:
                self.assertEqual(wire['error'], 'unresolved')
                self.assertNotIn('head', wire)
            self.assertNotIn('authorization', wire)

    def test_worker_preserves_closed_fetch_errors_and_public_head(self):
        import io
        from csl_sync_watch import LOCK_ENV
        from csl_workspace_response import validate
        for restoring in (False, True):
            req = request()
            if restoring:
                req.update(action='fetch', manifest_id='b'*64, source_generation=0)
                commitment = {key:req[key] for key in
                              ('request_id','provider','native_id','manifest_id','source_generation')}
                req['request_sha256'] = request_digest(dict(commitment, v=1))
            envelope = dict(request=req, owner={'pid':req['expected_watch_pid'],
                                              'birth':req['expected_watch_birth']})
            error = SyncError('manifest_mismatch' if restoring else 'workspace_head_moved')
            error.workspace_head = 'c'*64
            stdin = Mock(buffer=io.BytesIO())
            output = io.StringIO()
            with patch.dict(os.environ, {LOCK_ENV:'fixture'}), \
                 patch.object(broker, 'read_wire', return_value=envelope), \
                 patch.object(broker, 'valid_envelope', return_value=True), \
                 patch('csl_sync_watch.pass_lock', return_value=nullcontext()), \
                 patch('csl_workspace_worker.execute', side_effect=error), \
                 patch('sys.stdin', stdin), patch('sys.stdout', output):
                broker.worker(self.home/'worker-profile')
            answer = json.loads(output.getvalue())
            self.assertEqual(validate(req, answer), answer)
            if restoring:
                self.assertEqual(answer['manifest_id'], 'b'*64)
                self.assertEqual(answer['request_sha256'], req['request_sha256'])
            else:
                self.assertEqual(answer['head'], 'c'*64)

    def test_fetch_cli_terminal_and_retryable_errors_keep_full_identity(self):
        req = request()
        req.update(action='fetch', manifest_id='b'*64, source_generation=0)
        commitment = {key:req[key] for key in
                      ('request_id','provider','native_id','manifest_id','source_generation')}
        req['request_sha256'] = request_digest(dict(commitment, v=1))
        for root, expected_error, expected_exit in ((self.home/'absent', 'not_paired', 1),
                                                   (self.state.root, 'collector_not_running', 75)):
            with self.subTest(error=expected_error):
                result = subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1]/'csl'),
                    'sync','--home',str(root),'workspace-fetch','--json-stdin'],
                    input=json.dumps(req).encode(), capture_output=True, timeout=15)
                answer = json.loads(result.stdout)
                self.assertEqual(result.returncode, expected_exit, result.stderr)
                self.assertEqual(answer['error'], expected_error)
                for key in ('request_id','request_sha256','manifest_id'):
                    self.assertEqual(answer[key], req[key])
                self.assertNotIn('digest', answer)
