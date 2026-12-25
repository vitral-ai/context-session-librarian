"""Native watcher admission, inherited lock, and durable standalone request fences."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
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
import uuid
import zipfile
from unittest.mock import patch

from csl_sync_state import State, SyncError, exclusive, private_json, read_private_json
from csl_sync_http import Registry
from csl_sync_watch import watch_owner, watch_identity, process_birth
import csl_sync_mutation as broker
import csl_standalone_writer as writer


def request(**changes):
    q = dict(schema_version=1, action='adopt_legacy', expected_watch_pid=os.getpid(),
        expected_watch_birth=process_birth(os.getpid()), account_id='a'*24,
        expected_device_id='11111111-1111-4111-8111-111111111111', host_id='host-'+'a'*16,
        environment_id='22222222-2222-4222-8222-222222222222', setup_sha256='b'*64, provider='codex',
        native_id='33333333-3333-4333-8333-333333333333', registry_session_id='ss_fixture',
        snapshot_id='44444444-4444-4444-8444-444444444444', manifest_sha256='c'*64,
        request_id='55555555-5555-4555-8555-555555555555', request_sha256='d'*64, source_generation=0,
        source_device_id='11111111-1111-4111-8111-111111111111', target_device_id='11111111-1111-4111-8111-111111111111',
        stopped_proof=dict(keeper_session_id='live-66666666-6666-4666-8666-666666666666',
            process=dict(pid=123, start_identity='fixture:123'), end=dict(exited_at='2026-12-02T12:00:00Z', exit_status=0)))
    q.update(changes)
    return q


class MutationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.state = State(Path(self.temp.name)/'profile'); self.addCleanup(self.state.close)

    def envelope(self, q):
        return dict(invocation=str(uuid.uuid4()), owner=watch_identity(self.state),
                    client=dict(pid=os.getpid(), birth=process_birth(os.getpid())),
                    deadline=time.monotonic()+broker.QUEUE_SECONDS, request=q)

    def test_closed_codec_and_exact_success_response(self):
        q = writer.validate(request())
        writer.validate_response(q, writer.response(q))
        for changes in ({'extra': 'no'}, {'source_generation': True}, {'expected_watch_birth': None},
                        {'native_id':'../escape'}, {'source_generation':1}, {'target_device_id':str(uuid.uuid4())}):
            with self.subTest(changes=changes), self.assertRaises(SyncError): writer.validate(request(**changes))
        bad = writer.response(q); bad['generation'] = True
        # Python considers True == 1: receipt validation must also compare types.
        with self.assertRaises(SyncError): writer.validate_response(q, bad)

    def test_standalone_windows_exit_status_preserves_uint32(self):
        for identity, allowed, refused in (
                ('windows:12345', (0, 255, 256, 3221225477, 4294967295), (-1, 4294967296, True)),
                ('linux:12345', (0, 255), (-1, 256, 4294967295, True)),
                ('darwin:12345', (0, 255), (-1, 256, 4294967295, True)),
                ('fixture:12345', (0, 255), (-1, 256, 4294967295, True))):
            for code in allowed + refused:
                with self.subTest(identity=identity, code=code):
                    q = request()
                    q['stopped_proof']['process']['start_identity'] = identity
                    q['stopped_proof']['end']['exit_status'] = code
                    if code in allowed and type(code) is int:
                        self.assertEqual(writer.validate(q)['stopped_proof']['end']['exit_status'], code)
                    else:
                        with self.assertRaises(SyncError): writer.validate(q)

    def test_standalone_unconfirmed_stop_has_no_exit_status(self):
        for end, ok in (({'unconfirmed': True}, True), ({'unconfirmed': True, 'exit_status': 137}, False),
                        ({'unconfirmed': False}, False), ({'unconfirmed': 1}, False), ({'other': True}, False)):
            with self.subTest(end=end):
                q = request()
                q['stopped_proof']['end'].update(end)
                if ok:
                    self.assertIs(writer.validate(q)['stopped_proof']['end']['unconfirmed'], True)
                else:
                    with self.assertRaises(SyncError): writer.validate(q)

    def test_snapshot_ids_are_exact_bounded_utf8_and_query_encoded(self):
        from urllib.parse import parse_qs, urlsplit
        for value in ('source-checkpoint', 'opaque /?&# +é', 'é'*256):
            q = writer.validate(request(snapshot_id=value))
            self.assertEqual(writer.validate_response(q, writer.response(q))['snapshot_id'], value)
        for value in ('', 'é'*257, '\ud800', 1):
            with self.subTest(value=repr(value)), self.assertRaises(SyncError):
                writer.validate(request(snapshot_id=value))
        q = request(snapshot_id='opaque /?&# +é')
        registry = unittest.mock.Mock()
        registry.call.return_value = {}  # stop after capturing the wire
        with self.assertRaises(SyncError): writer.source_manifest(self.state, registry, q)
        path = registry.call.call_args.args[1]
        self.assertEqual(parse_qs(urlsplit(path).query), {'snapshot_id':[q['snapshot_id']]})

    def test_scoped_package_download_keeps_writer_header_and_own_auth(self):
        from csl_sync_http import Registry
        tokens = unittest.mock.Mock(); tokens.access_token.return_value = 'fixture-own-token'
        http = unittest.mock.Mock()
        registry = Registry('https://fixture.invalid', tokens, http=http)
        output = io.BytesIO()
        registry.download('/sessions/ss_fixture/package?snapshot_id=source-checkpoint', output, 1024,
                          headers={'X-Vitral-Session-Writer':'2'})
        headers = http.download.call_args.args[1]
        self.assertEqual(headers['X-Vitral-Session-Writer'],'2')
        self.assertEqual(headers['Authorization'],'Bearer fixture-own-token')

    def test_cross_device_generation_zero_requires_prior_source_adoption(self):
        target = str(uuid.uuid4())
        for action in ('release', 'stage'):
            changes = dict(action=action, target_device_id=target)
            if action == 'stage': changes.update(expected_device_id=target, cwd=self.temp.name)
            q = request(**changes)
            if action == 'stage': q.pop('stopped_proof')
            with self.assertRaises(SyncError): writer.validate(q)
            self.assertEqual(writer.validate(q|dict(source_generation=1))['source_generation'],1)

    def test_duplicate_json_and_oversized_wire_refused(self):
        for raw in (b'{"action":1,"action":2}', b' '*17000, b'[]'):
            with self.assertRaises(SyncError): broker.read_wire(io.BytesIO(raw))

    def test_admission_requires_live_exact_watch_client_and_unexpired_queue(self):
        with exclusive(self.state.root), watch_owner(self.state):
            value = self.envelope(request()); self.assertTrue(broker.valid_envelope(self.state, value))
            for change in ({'deadline':time.monotonic()-1}, {'owner':{'pid':os.getpid(),'birth':['wrong']}},
                           {'client':{'pid':os.getpid(),'birth':['wrong']}}):
                with self.subTest(change=change): self.assertFalse(broker.valid_envelope(self.state, value|change))
        self.assertFalse(broker.valid_envelope(self.state, value))

    def test_real_native_worker_reuses_lock_and_preserves_watch_owner(self):
        # Enabled but unregistered local profile reaches the fixed worker's
        # attestation gate without network. No alternate executable is supplied.
        self.state.set('settings', {'enabled':True,'kind':'local','endpoint':'https://fixture.invalid'})
        with exclusive(self.state.root) as fd, watch_owner(self.state):
            before = watch_identity(self.state)
            value = self.envelope(request())
            answer = broker.run_worker(self.state, fd, value)
            self.assertEqual(answer, {'error':'writer_device_required','retryable':False})
            self.assertEqual(watch_identity(self.state), before)
            with self.assertRaises(SyncError):
                with exclusive(self.state.root): pass
        with exclusive(self.state.root): pass

    def test_worker_timeout_reaped_before_next_pass(self):
        real = subprocess.Popen
        children = []
        def start(command, **kw):
            child = real([sys.executable, '-c', 'import time;time.sleep(30)'], **kw)
            children.append(child)
            return child
        with exclusive(self.state.root) as fd, watch_owner(self.state), \
                patch.object(broker.subprocess, 'Popen', side_effect=start), patch.object(broker, 'WORKER_SECONDS', .05):
            answer = broker.run_worker(self.state, fd, self.envelope(request()))
            self.assertEqual(answer['error'], 'writer_outcome_unknown')
            self.assertIsNotNone(children[0].poll())
            self.assertIsNotNone(watch_identity(self.state))

    def test_client_waits_for_a_short_queue_claim_instead_of_failing_busy(self):
        directory = self.state.root / 'writer-mutation'
        held, release = threading.Event(), threading.Event()
        def claim():
            with exclusive(directory, 'queue.lock'):
                held.set(); release.wait(5)
        holder = threading.Thread(target=claim); holder.start()
        try:
            held.wait(5)
            threading.Timer(.3, release.set).start()
            started = time.monotonic()
            with broker.queue_lock(directory):
                waited = time.monotonic() - started
            self.assertGreaterEqual(waited, .2)
        finally:
            release.set(); holder.join()
        # A busy error raised inside the locked body is not a lock wait.
        with self.assertRaises(SyncError), broker.queue_lock(directory):
            raise SyncError('collector_busy')
        with exclusive(directory, 'queue.lock'), patch.object(broker, 'QUEUE_LOCK_WAIT', .05), \
                self.assertRaises(SyncError) as busy:
            with broker.queue_lock(directory): pass
        self.assertEqual(busy.exception.code, 'collector_busy')

    def test_a_writer_action_waits_for_the_slot_and_a_push_does_not(self):
        # .54 (Cold1217): a writer stage waited out another session's upload slice.
        directory = self.state.root / 'writer-mutation'
        held, release = threading.Event(), threading.Event()
        def upload_slice():
            with exclusive(directory, 'client.lock'):
                held.set(); release.wait(5)
        holder = threading.Thread(target=upload_slice); holder.start()
        try:
            held.wait(5)
            push = {'provider': 'codex', 'native_id': 'n', 'request_id': 'r', 'request_sha256': 'x'}
            with patch.object(broker, 'workspace_request', return_value=True), \
                    self.assertRaises(SyncError) as busy:
                with broker.client_slot(directory, push): pass
            self.assertEqual(busy.exception.code, 'collector_busy')
            threading.Timer(.3, release.set).start()
            started = time.monotonic()
            with patch.object(broker, 'workspace_request', return_value=False), \
                    broker.client_slot(directory, {'action': 'stage'}):
                waited = time.monotonic() - started
            self.assertGreaterEqual(waited, .2)
        finally:
            release.set(); holder.join()
        with exclusive(directory, 'client.lock'), patch.object(broker, 'CLIENT_LOCK_WAIT', .05), \
                patch.object(broker, 'workspace_request', return_value=False), self.assertRaises(SyncError) as busy:
            with broker.client_slot(directory, {'action': 'stage'}): pass
        self.assertEqual(busy.exception.code, 'collector_busy')

    def test_a_waiting_writer_action_goes_before_the_next_publish(self):
        """.63 (Cold1217): back-to-back publishes kept a Resume's adopt waiting.
        A writer action waiting for the slot marks itself; a publish that finds
        a live marker answers busy without taking the slot."""
        directory = self.state.root / 'writer-mutation'
        directory.mkdir(mode=0o700, exist_ok=True)
        push = {'provider': 'codex', 'native_id': 'n', 'request_id': 'r', 'request_sha256': 'x'}
        held, release, waiting = threading.Event(), threading.Event(), threading.Event()
        def upload_slice():  # the publish now running
            with exclusive(directory, 'client.lock'):
                held.set(); release.wait(5)
        def adopt():
            with patch.object(broker, 'workspace_request', return_value=False), \
                    broker.client_slot(directory, {'action': 'adopt_legacy'}):
                waiting.set()
        holder = threading.Thread(target=upload_slice); holder.start()
        held.wait(5)
        waiter = threading.Thread(target=adopt); waiter.start()
        try:
            deadline = time.monotonic() + 5
            while not broker.writer_waiting(directory) and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertTrue(broker.writer_waiting(directory))
            release.set(); holder.join()
        finally:
            release.set(); holder.join(); waiter.join(5)
        self.assertTrue(waiting.is_set())
        self.assertFalse(broker.writer_waiting(directory))  # its marker is gone once it ran
        self.assertEqual(list((directory / broker.WAITERS).iterdir()), [])
        with patch.object(broker, 'workspace_request', return_value=True):
            with broker.client_slot(directory, push): pass  # nobody waits: the publish runs

    def test_a_push_waiting_for_its_turn_steps_aside_for_a_waiting_writer(self):
        """.63 (Cold1217 R1, observed live): a Resume's adopt got
        writer_request_busy 4 times while a queued push held the client slot,
        waiting for a pass that could not give way yet."""
        from csl_sync_state import private_json
        directory = self.state.root / 'writer-mutation'
        directory.mkdir(mode=0o700, exist_ok=True)
        push = dict(request(), action='workspace_push')
        outcome = {}
        with patch.object(broker, 'owner_matches', return_value=True), \
                patch.object(broker, 'workspace_request', return_value=True):
            def publish():
                try:
                    broker.submit(self.state, push)
                except SyncError as error:
                    outcome['code'] = error.code
            pusher = threading.Thread(target=publish); pusher.start()
            deadline = time.monotonic() + 5
            while not (directory / 'request.json').exists() and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertTrue((directory / 'request.json').exists(), 'the push was not queued')
            (directory / broker.WAITERS).mkdir(mode=0o700, exist_ok=True)
            private_json(directory / broker.WAITERS / 'resume.json', {'pid': os.getpid(), 'birth': process_birth(os.getpid())})
            pusher.join(5)
        self.assertFalse(pusher.is_alive(), 'the push kept the slot')
        self.assertEqual(outcome.get('code'), 'writer_request_busy')
        self.assertFalse((directory / 'request.json').exists(), 'the withdrawn push stayed queued')

    def test_a_dead_or_reused_waiter_marker_never_holds_back_saving(self):
        from csl_sync_state import private_json
        from csl_sync_watch import process_birth
        directory = self.state.root / 'writer-mutation'
        (directory / broker.WAITERS).mkdir(parents=True, mode=0o700, exist_ok=True)
        private_json(directory / broker.WAITERS / 'dead.json', {'pid': 2 ** 22 + 7, 'birth': ['x']})
        private_json(directory / broker.WAITERS / 'reused.json', {'pid': os.getpid(), 'birth': ['not', 'this', 'start']})
        self.assertFalse(broker.writer_waiting(directory))
        self.assertEqual(list((directory / broker.WAITERS).iterdir()), [])  # a killed waiter's marker is removed
        private_json(directory / broker.WAITERS / 'live.json', {'pid': os.getpid(), 'birth': process_birth(os.getpid())})
        self.assertTrue(broker.writer_waiting(directory))
        push = {'provider': 'codex', 'native_id': 'n', 'request_id': 'r', 'request_sha256': 'x'}
        # The slot is free, yet the publish steps aside for the live waiter.
        with patch.object(broker, 'workspace_request', return_value=True), self.assertRaises(SyncError) as busy:
            with broker.client_slot(directory, push): pass
        self.assertEqual((busy.exception.code, busy.exception.retryable), ('collector_busy', True))

    def test_the_next_upload_batch_is_progress_not_unresolved(self):
        from csl_workspace_response import failure
        push = {'request_id': 'r', 'request_sha256': 'x'}
        self.assertEqual(failure(push, SyncError('workspace_pending', retryable=True))['error'], 'pending')
        busy = failure(push, SyncError('writer_request_busy', retryable=True))
        self.assertEqual((busy['error'], busy['retryable']), ('busy', True))
        answer = failure(push, SyncError('workspace_outcome_unknown', retryable=True))
        self.assertEqual((answer['error'], answer['retryable']), ('unresolved', True))

    def test_real_cli_rendezvous_with_running_watch_lock_and_empty_failure_stdout(self):
        self.state.set('settings', {'enabled':True,'kind':'local','endpoint':'https://fixture.invalid'})
        command = [sys.executable, '-E', str(Path(__file__).resolve().parents[1]/'csl'),
                   'sync', '--home', str(self.state.root), 'standalone-writer', '--json-stdin']
        with exclusive(self.state.root) as fd, watch_owner(self.state):
            child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                child.stdin.write(json.dumps(request()).encode()); child.stdin.close(); child.stdin = None
                deadline = time.monotonic()+15
                # Publication can be visible while the client still holds
                # queue.lock. Match the watch loop's next bounded pass.
                while not broker.serve(self.state, fd):
                    if child.poll() is not None or time.monotonic() > deadline:
                        self.fail('CLI did not dispatch its request')
                    time.sleep(.01)
                stdout, stderr = child.communicate(timeout=15)
                self.assertEqual((child.returncode,stdout),(1,b''),stderr)
                self.assertIn(b'writer_device_required',stderr)
                self.assertIsNotNone(watch_identity(self.state))
            finally:
                if child.poll() is None: child.kill(); child.communicate()

    def test_queue_dispatch_removes_request_once_and_keeps_lifetime_lock(self):
        with exclusive(self.state.root) as fd, watch_owner(self.state):
            value = self.envelope(request())
            private_json(self.state.root/'writer-mutation'/'request.json', value)
            def run(state, inherited, envelope):
                self.assertEqual(inherited, fd); self.assertEqual(envelope, value)
                self.assertIsNotNone(watch_identity(state))
                with self.assertRaises(SyncError):
                    with exclusive(state.root): pass
                return {'error':'writer_device_required','retryable':False}
            with patch.object(broker, 'run_worker', side_effect=run) as child:
                self.assertTrue(broker.serve(self.state, fd))
                self.assertFalse(broker.serve(self.state, fd))
                self.assertEqual(child.call_count, 1)

    def test_cleanup_serializes_successor_publication_after_read(self):
        directory = self.state.root/'writer-mutation'
        old, successor = str(uuid.uuid4()), str(uuid.uuid4())
        private_json(directory/'request.json', {'invocation':old})
        read = broker.read_private_json
        def interleave(path):
            value = read(path)
            # Exact reported boundary: successor cannot publish between the
            # old cleanup's read and unlink, even after client.lock was freed.
            with self.assertRaises(SyncError) as busy:
                with exclusive(directory, 'queue.lock'):
                    private_json(directory/'request.json', {'invocation':successor})
            self.assertEqual(busy.exception.code, 'collector_busy')
            return value
        with patch.object(broker, 'read_private_json', side_effect=interleave):
            broker.cleanup_request(directory, old)
        with exclusive(directory, 'queue.lock'):
            private_json(directory/'request.json', {'invocation':successor})
        broker.cleanup_request(directory, old)
        self.assertEqual(read(directory/'request.json')['invocation'], successor)

    def test_claim_does_not_unlink_successor_published_before_claim_read(self):
        directory = self.state.root/'writer-mutation'
        with exclusive(self.state.root) as fd, watch_owner(self.state):
            old = self.envelope(request()); successor = self.envelope(request())
            private_json(directory/'request.json', old)
            read = broker.read_private_json
            def interleave(path):
                value = read(path)
                if path.name.startswith('claimed-'):
                    with exclusive(directory, 'queue.lock'):
                        private_json(directory/'request.json', successor)
                return value
            with patch.object(broker, 'read_private_json', side_effect=interleave), \
                    patch.object(broker, 'run_worker', return_value={'error':'fixture','retryable':False}) as run:
                self.assertTrue(broker.serve(self.state, fd))
            self.assertEqual(run.call_args.args[2], old)
            self.assertEqual(read(directory/'request.json'), successor)

    def test_optional_watch_tuple_only_from_same_verified_owner(self):
        from csl_sync import status_snapshot
        with exclusive(self.state.root), watch_owner(self.state):
            result = status_snapshot(self.state)['collector']
            self.assertEqual(result['watch_pid'], os.getpid())
            self.assertEqual(result['watch_birth'], process_birth(os.getpid()))
        result = status_snapshot(self.state)['collector']
        self.assertNotIn('watch_pid', result); self.assertNotIn('watch_birth', result)

    def test_readback_unknown_never_probes_or_posts_or_creates_intent(self):
        q = request(action='readback', readback_action='adopt_legacy')
        self.state.set('settings', {'enabled':True,'endpoint':'https://fixture.invalid'})
        with patch('csl_sync_writer.Writer.attest', return_value=q['account_id']), \
                patch('csl_sync_writer.native_lock', side_effect=lambda *a, **k: exclusive(self.state.root/'native')), \
                patch.object(writer, 'probe') as probe, patch('csl_sync_http.Registry.call') as call:
            with self.assertRaises(SyncError) as result: writer.execute(self.state, q)
            self.assertEqual(result.exception.code,'writer_outcome_unknown')
            probe.assert_not_called(); call.assert_not_called()
        self.assertFalse((self.state.root/'standalone-writer').exists())

    def test_manifest_commitment_normalizes_json_ascii(self):
        a = {'title':'\u00e9', 'sessions':[]}
        raw = json.dumps(a, separators=(', ', ': '), ensure_ascii=False)
        self.assertEqual(writer.manifest_digest(a), writer.manifest_digest(json.loads(raw)))

    @unittest.skipIf(os.name == 'nt', 'POSIX executable mode and symlink case')
    def test_installed_host_binding_rejects_redirect_and_untrusted_writes(self):
        home = Path(self.temp.name).resolve()/'host'; home.mkdir(mode=0o700)
        binary = home/'vitral-host'; binary.write_text('#!/bin/sh\nexit 0\n'); binary.chmod(0o700)
        value = dict(schema_version=1,host_home=str(home),host_binary=str(binary))
        private_json(self.state.root/'standalone-host.json', value)
        self.assertEqual(writer.installed_host(self.state), (home,binary))
        binary.chmod(0o722)
        with self.assertRaises(SyncError): writer.installed_host(self.state)
        binary.unlink(); binary.symlink_to(sys.executable)
        with self.assertRaises(SyncError): writer.installed_host(self.state)

    @unittest.skipUnless(os.name == 'nt', 'native Windows installed binding ACL')
    def test_windows_installed_host_binding_uses_private_absolute_executable(self):
        from csl_sync_state import private_directory
        from csl_sync_fs import protect_path
        home = private_directory(Path(self.temp.name)/'host')
        binary = home/'vitral-host.exe'; binary.write_bytes(b'fixture')
        protect_path(binary)
        value = dict(schema_version=1,host_home=str(home.resolve()),host_binary=str(binary.resolve()))
        private_json(self.state.root/'standalone-host.json',value)
        self.assertEqual(writer.installed_host(self.state),(home.resolve(),binary.resolve()))
        private_json(self.state.root/'standalone-host.json',value|dict(host_binary=sys.executable))
        with self.assertRaises(SyncError): writer.installed_host(self.state)



class HandoffHTTPTests(unittest.TestCase):
    def setUp(self):
        self.q = writer.validate(request(action='release', source_generation=7,
            target_device_id='77777777-7777-4777-8777-777777777777'))
        self.seen = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass

            def reply(self, status, value):
                raw = json.dumps(value).encode()
                self.send_response(status)
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                owner.seen.append((self.path, dict(self.headers), body))
                if (self.path.endswith('/release') and
                        self.headers.get('X-Vitral-Session-Writer') != str(owner.q['source_generation'])):
                    return self.reply(409, {'error': {'code': 'writer_fenced'}})
                self.reply(200, owner.receipt('released' if self.path.endswith('/release') else 'acquired'))

            def do_GET(self):
                owner.seen.append((self.path, dict(self.headers), None))
                self.reply(200, owner.receipt('released'))

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=.01), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        class Tokens:
            def access_token(self): return 'fixture-source-device'
        self.registry = Registry('http://127.0.0.1:' + str(server.server_port), Tokens())

    def receipt(self, state):
        q = self.q
        return dict(request_id=q['request_id'], request_sha256=q['request_sha256'],
            recording_id=q['registry_session_id'], snapshot_id=q['snapshot_id'],
            source_device_id=q['source_device_id'], target_device_id=q['target_device_id'],
            source_generation=q['source_generation'], target_generation=q['source_generation'] + 1,
            state=state)

    def test_release_requires_exact_source_generation_header(self):
        q = self.q
        path = '/sessions/' + q['registry_session_id'] + '/writer/handoff/release'
        for headers in ({}, {'X-Vitral-Session-Writer': '0'}, {'X-Vitral-Session-Writer': '8'}):
            with self.subTest(headers=headers), self.assertRaises(SyncError) as caught:
                self.registry.call('POST', path, body=writer.handoff_body(q), key=q['request_id'], headers=headers)
            self.assertEqual((caught.exception.code, caught.exception.status), ('writer_fenced', 409))
        self.assertEqual(writer.handoff(self.registry, q, 'release'), self.receipt('released'))
        for seen_path, headers, body in self.seen:
            self.assertEqual(seen_path, path)
            self.assertEqual(body, writer.handoff_body(q))
            self.assertEqual(headers['Idempotency-Key'], q['request_id'])
            self.assertEqual(headers['Authorization'], 'Bearer fixture-source-device')
        self.assertEqual(self.seen[-1][1]['X-Vitral-Session-Writer'], '7')

    def test_acquire_and_readback_do_not_add_writer_header(self):
        self.assertEqual(writer.handoff(self.registry, self.q, 'acquire'), self.receipt('acquired'))
        self.assertEqual(writer.handoff(self.registry, self.q), self.receipt('released'))
        for _, headers, _ in self.seen:
            self.assertNotIn('X-Vitral-Session-Writer', headers)


class NativeDestinationTests(unittest.TestCase):
    def test_claude_target_shares_provider_namespace_without_changing_project_or_uuid(self):
        import csl_claude
        from csl_resume import safe_destination
        from csl_sync_fs import extended_path
        from csl_sync_providers import provider_home
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()/'claude'
            with patch.dict(os.environ, {'CLAUDE_CONFIG_DIR':str(root),
                                       'CLAUDE_CODE_PROJECT_DIR_NAME':'fixture-project'}):
                target = csl_claude.target_path(request()['native_id'],Path(directory))
                expected = extended_path(root/'projects'/'fixture-project'/(request()['native_id']+'.jsonl'))
                self.assertEqual(target, expected)
                self.assertFalse(target.exists())
                safe_destination(target,provider_home('claude'))
                self.assertEqual(target.relative_to(provider_home('claude')).parts,
                                 ('projects','fixture-project',request()['native_id']+'.jsonl'))
                if os.name == 'nt':
                    self.assertTrue(str(target).startswith('\\\\?\\'))
                    # This is the exact ordinary/extended mismatch of the old code.
                    with self.assertRaises(ValueError):
                        (root/'projects'/'fixture-project'/target.name).relative_to(provider_home('claude'))
                else:
                    self.assertEqual(target,root/'projects'/'fixture-project'/target.name)
                with self.assertRaisesRegex(SyncError,'native_destination_conflict'):
                    safe_destination(extended_path(Path(directory)/'outside'/target.name),provider_home('claude'))
                if os.name == 'nt':
                    other_drive = 'Z' if root.drive[0].upper() != 'Z' else 'Y'
                    with self.assertRaisesRegex(SyncError,'native_destination_conflict'):
                        safe_destination(Path(other_drive+':\\outside\\session.jsonl'),provider_home('claude'))

    def test_claude_destination_keeps_reparse_ancestor_visible(self):
        import csl_claude
        from csl_resume import safe_destination
        from csl_sync_providers import provider_home
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()/'claude'; outside = Path(directory)/'outside'
            (root/'projects').mkdir(parents=True); outside.mkdir()
            redirect = root/'projects'/'redirect'
            if os.name == 'nt':
                subprocess.run(['cmd.exe','/d','/c','mklink','/J',str(redirect),str(outside)],
                               check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            else:
                redirect.symlink_to(outside,target_is_directory=True)
            try:
                with patch.dict(os.environ, {'CLAUDE_CONFIG_DIR':str(root),
                                           'CLAUDE_CODE_PROJECT_DIR_NAME':'redirect'}):
                    target = csl_claude.target_path(request()['native_id'],Path(directory))
                    with self.assertRaisesRegex(SyncError,'native_destination_conflict'):
                        safe_destination(target,provider_home('claude'))
                    self.assertEqual(list(outside.iterdir()),[])
            finally:
                if os.name == 'nt': redirect.rmdir()
                else: redirect.unlink()


class OperationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = State(self.root/'profile'); self.addCleanup(self.state.close)
        self.state.set('settings', {'enabled':True,'endpoint':'https://fixture.invalid'})
        self.state.set('device_id', request()['expected_device_id'])
        self.stack = ExitStack(); self.addCleanup(self.stack.close)
        self.stack.enter_context(patch('csl_sync_providers.provider_home', return_value=self.root/'native'))
        self.stack.enter_context(patch('csl_sync_writer.Writer.attest', return_value=request()['account_id']))
        self.probe = self.stack.enter_context(patch.object(writer, 'probe'))
        self.source = self.stack.enter_context(patch.object(writer, 'source_manifest'))
        if not getattr(self, 'real_retirement', False):
            self.stack.enter_context(patch('csl_standalone_return.capture'))
        self.stack.enter_context(patch('csl_sync_http.Registry', return_value=self))
        self.q = request()
        self.row = dict(id=self.q['registry_session_id'], provider='codex', native_id=self.q['native_id'],
            snapshot_id=self.q['snapshot_id'], sync=dict(complete=True),
            writer=dict(device_id=self.q['source_device_id'], generation=0, state='legacy'))
        self.calls = []; self.receipt = None; self.lose_reply = False

    def journal(self):
        return self.state.root/'standalone-writer'/(self.q['request_id']+'-'+writer.operation(self.q)+'.json')

    def call(self, method, path, **kw):
        self.calls.append((method,path,kw))
        if method == 'GET' and '/writer/handoff/' not in path: return self.row
        if method == 'GET':
            if self.receipt is None: raise SyncError('not_found', status=404)
            return self.receipt
        if path.endswith('/writer/location'):
            self.assertEqual(kw, dict(body={k: self.q[k] for k in ('request_id', 'request_sha256', 'cwd')},
                headers={'X-Vitral-Session-Writer': str(self.q['source_generation'] + 1)}))
            self.assertEqual(read_private_json(OperationTests.journal(self))['state'], 'complete')
            if getattr(self, 'lose_location_reply', False):
                self.lose_location_reply = False
                raise SyncError('network_error', retryable=True)
            return dict(cwd=self.q['cwd'], device_id=self.q['target_device_id'],
                        generation=self.q['source_generation'] + 1)
        if path.endswith('/writer/acquire'):
            self.row['writer'] = dict(device_id=self.q['expected_device_id'], generation=1, state='active')
            result = self.row['writer']
        else:
            self.assertEqual(kw['body'], writer.handoff_body(self.q))
            self.receipt = {k:self.q[k] for k in ('request_id','request_sha256','source_device_id','target_device_id','source_generation')}
            self.receipt.update(recording_id=self.q['registry_session_id'], snapshot_id=self.q['snapshot_id'],
                                target_generation=self.q['source_generation']+1,
                                state='released' if path.endswith('/release') else 'acquired')
            if self.receipt['state'] == 'acquired':
                self.row['writer'] = dict(device_id=self.q['expected_device_id'], generation=self.q['source_generation']+1, state='active')
            result = self.receipt
        if self.lose_reply:
            self.lose_reply = False
            raise SyncError('network_error', retryable=True)
        return result

    def transfer(self, action):
        self.q = request(action=action, source_generation=1,
                         target_device_id='77777777-7777-4777-8777-777777777777')
        if action == 'stage':
            self.q['expected_device_id'] = self.q['target_device_id']
            self.q.pop('stopped_proof'); self.q['cwd'] = str(self.root)
        self.state.set('device_id', self.q['expected_device_id'])
        self.row['writer'] = dict(device_id=self.q['source_device_id'],generation=1,state='active')

    def test_adoption_lost_ack_retries_same_intent_and_completed_replay_allows_new_snapshot(self):
        self.lose_reply = True
        with self.assertRaisesRegex(SyncError, 'network_error'): writer.execute(self.state, self.q)
        from csl_sync_writer import read_fence
        self.assertEqual(read_fence('codex', self.q['native_id'])['state'], 'pending')
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'adopted')
        self.assertEqual(self.source.call_count, 1)
        posts = [c for c in self.calls if c[0]=='POST' and not c[1].endswith('/writer/location')]
        self.assertEqual(len(posts), 2); self.assertEqual(posts[0],posts[1])
        self.row['snapshot_id'] = str(uuid.uuid4())
        self.probe.reset_mock(); self.calls.clear()
        readback = self.q | dict(action='readback',readback_action='adopt_legacy')
        self.assertEqual(writer.execute(self.state, readback)['state'],'adopted')
        self.probe.assert_not_called(); self.assertTrue(all(c[0]=='GET' for c in self.calls))

    def test_release_lost_ack_uses_sealed_readback_without_second_post(self):
        self.transfer('release'); self.lose_reply = True
        with self.assertRaisesRegex(SyncError,'network_error'): writer.execute(self.state,self.q)
        self.assertEqual(writer.execute(self.state,self.q)['state'],'released')
        self.assertEqual(sum(c[0]=='POST' for c in self.calls),1)
        self.assertEqual(self.source.call_count,1)
        changed = self.q | dict(target_device_id=str(uuid.uuid4()))
        with self.assertRaisesRegex(SyncError,'writer_request_conflict'): writer.execute(self.state,changed)

    def test_stop_proof_failure_precedes_intent_fence_and_remote_effect(self):
        self.probe.side_effect = SyncError('resume_stop_proof_required')
        with self.assertRaisesRegex(SyncError,'resume_stop_proof_required'): writer.execute(self.state,self.q)
        self.assertFalse(self.journal().exists()); self.assertEqual(self.calls,[])
        from csl_sync_writer import read_fence
        self.assertIsNone(read_fence('codex',self.q['native_id']))

    def test_pending_readback_never_finishes_a_mutation(self):
        private_json(self.journal(),dict(binding=writer.binding(self.q),state='pending'),durable=True)
        with self.assertRaisesRegex(SyncError,'writer_outcome_unknown'):
            writer.execute(self.state,self.q|dict(action='readback',readback_action='adopt_legacy'))
        self.probe.assert_not_called(); self.assertEqual(self.calls,[])

    def test_crash_after_row_before_fence_recovers_exact_pending_adoption(self):
        private_json(self.journal(),dict(binding=writer.binding(self.q),state='pending'),durable=True)
        with patch('csl_sync_writer.save_fence',side_effect=OSError('simulated crash')):
            with self.assertRaises(OSError): writer.record_writer(self.state,self.q,'pending',0)
        self.assertEqual(writer.execute(self.state,self.q)['state'],'adopted')
        self.assertEqual(self.source.call_count,0)

    def test_crash_after_active_publication_recovers_without_reacquiring_or_original_snapshot(self):
        private_json(self.journal(),dict(binding=writer.binding(self.q),state='pending'),durable=True)
        writer.record_writer(self.state,self.q,'active',1)
        self.row['writer'] = dict(device_id=self.q['expected_device_id'],generation=1,state='active')
        self.row['snapshot_id'] = str(uuid.uuid4())
        self.assertEqual(writer.execute(self.state,self.q)['state'],'adopted')
        self.probe.assert_not_called(); self.source.assert_not_called()
        self.assertTrue(all(c[0]=='GET' for c in self.calls))

    def package(self):
        record = (dict(type='user', sessionId=self.q['native_id'], uuid=str(uuid.uuid4()),
                       message=dict(role='user', content='synthetic transfer'))
                  if self.q['provider'] == 'claude' else
                  dict(type='session_meta',payload=dict(id=self.q['native_id'],cwd=str(self.root))))
        raw = (json.dumps(record)+'\n').encode()
        member = 'sessions/'+self.q['native_id']+'/main.jsonl'
        manifest = dict(format='codex-session-librarian',version=3,mode='raw',created_at='2026-12-02T12:00:00Z',
            sessions=[dict(id=self.q['native_id'],provider=self.q['provider'],primary=member,files=[
                dict(file=member,relative_path='session.jsonl',file_key='main',role='transcript',bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())])])
        self.q['manifest_sha256'] = writer.manifest_digest(manifest)
        output = io.BytesIO()
        with zipfile.ZipFile(output,'w') as archive:
            archive.writestr('manifest.json',json.dumps(manifest)); archive.writestr(member,raw)
        self.package_bytes = output.getvalue()
        return raw

    def stage_absent_provider_destination(self, provider):
        from csl_sync_fs import extended_path
        from csl_sync_providers import _resolve
        self.transfer('stage')
        self.q['provider'] = self.row['provider'] = provider
        raw = self.package()
        self.call('POST','/writer/handoff/release',body=writer.handoff_body(self.q))
        self.row['writer']['state'] = 'released'
        # Model provider_home's existing canonicalization, including 8.3 temp aliases.
        root = extended_path((self.root/'native').resolve())
        with patch.dict(os.environ, {'CLAUDE_CONFIG_DIR':str(self.root/'native')}), \
                patch('csl_sync_providers.provider_home', return_value=root):
            self.assertFalse(root.exists())
            self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
            _, path = _resolve(provider, self.q['native_id'], None)
            self.assertTrue(path.is_relative_to(root))
            self.assertEqual(path.read_bytes(),raw)
            self.assertEqual(path.stem[-36:],self.q['native_id'])
            # The staged bytes are recorded so the next sync pass does not re-upload them.
            staged = dict(self.state.session(provider, self.q['native_id'])['staged'])
            self.assertIsInstance(staged.pop('at'), float)
            self.assertEqual(staged,
                             {'snapshot_id': self.q['snapshot_id'], 'files': {'main': hashlib.sha256(raw).hexdigest()}})
            before = list(self.calls)
            self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
            self.assertEqual(self.download_count,1)
            self.assertEqual(sum(c[0]=='POST' for c in self.calls),sum(c[0]=='POST' for c in before))
            self.assertEqual(path.read_bytes(),raw)

    def test_claude_stage_absent_destination_same_id_bytes_and_replay(self):
        self.stage_absent_provider_destination('claude')

    def test_codex_stage_absent_destination_control(self):
        self.stage_absent_provider_destination('codex')

    def download(self, path, output, limit, *, headers=None):
        from urllib.parse import parse_qs, urlsplit
        self.assertEqual(parse_qs(urlsplit(path).query),
            {k:[self.q[k]] for k in ('snapshot_id','request_id','request_sha256')})
        self.assertEqual(headers, {'X-Vitral-Session-Writer':str(self.q['source_generation']+1)})
        self.assertEqual(self.receipt['state'],'acquired')
        self.assertEqual(self.row['writer']['state'],'active')
        self.download_count = getattr(self,'download_count',0)+1
        output.write(self.package_bytes)

    def test_stage_lost_zip_response_retries_same_acquired_request(self):
        self.transfer('stage'); self.package()
        self.call('POST','/writer/handoff/release',body=writer.handoff_body(self.q))
        self.row['writer']['state'] = 'released'
        from csl_sync_providers import ProviderError
        download = self.download
        attempts = []
        def lose(path, output, limit, **kw):
            attempts.append(path)
            download(path, output, limit, **kw)
            if len(attempts) == 1: raise SyncError('registry_unavailable',retryable=True)
        with patch('csl_sync_providers._resolve',side_effect=ProviderError('session_not_found')), \
                patch.object(self,'download',side_effect=lose):
            with self.assertRaisesRegex(SyncError,'registry_unavailable'): writer.execute(self.state,self.q)
            self.assertEqual(self.receipt['state'],'acquired')
            self.assertFalse(list((self.root/'native').rglob('*.jsonl')))
            self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(attempts[0],attempts[1])
        self.assertEqual(sum(c[0]=='POST' and c[1].endswith('/acquire') for c in self.calls),1)

    def test_stage_exact_package_lost_acquire_ack_and_readback_after_snapshot_advance(self):
        self.transfer('stage'); self.q['snapshot_id'] = 'source-checkpoint /?&# +é'
        self.row['snapshot_id'] = self.q['snapshot_id']; raw = self.package()
        # A real source release receipt is the sole admission for a new stage.
        self.call('POST','/writer/handoff/release',body=writer.handoff_body(self.q))
        self.row['writer']['state'] = 'released'; self.lose_reply = True
        from csl_sync_providers import ProviderError
        with patch('csl_sync_providers._resolve',side_effect=ProviderError('session_not_found')):
            with self.assertRaisesRegex(SyncError,'network_error'): writer.execute(self.state,self.q)
            self.assertEqual(getattr(self,'download_count',0),0)
            self.assertEqual(self.receipt['state'],'acquired')
            self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        files = list((self.root/'native'/'sessions').rglob('*.jsonl'))
        self.assertEqual(len(files),1); self.assertEqual(files[0].read_bytes(),raw)
        self.assertEqual(sum(c[0]=='POST' and c[1].endswith('/acquire') for c in self.calls),1)
        self.row['snapshot_id'] = str(uuid.uuid4()); self.calls.clear()
        self.assertEqual(writer.execute(self.state,self.q|dict(action='readback',readback_action='stage'))['state'],'staged')
        self.assertTrue(all(c[0]=='GET' for c in self.calls))


if __name__ == '__main__': unittest.main()
