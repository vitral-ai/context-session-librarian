"""Synthetic coordination/security tests. No native daemon, SSH, auth or inference."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr
import io
import json
import os
from pathlib import Path
import queue
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_bridge import reviewed_text
from csl_bridge_engine import Connector, event_id
from csl_bridge_rpc import RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, Store, decode, encode, validate
from csl_bridge_transport import exchange, local_call, ssh_argv


def uid():
    return str(uuid.uuid4())


class FakeRuntime:
    def __init__(self, thread):
        self.thread = thread
        self.connected = True
        self.events = queue.Queue()
        self.turn = None
        self.history = []
        self.history_mode = 'legacy'
        self.calls = []
        self.lose_ack = False

    def call(self, method, params, **_):
        self.calls.append((method, params))
        if not self.connected:
            raise RuntimeUnavailable('Disconnected synthetic runtime')
        if method == 'thread/resume':
            return {'thread': {'id': self.thread}}
        if method == 'thread/loaded/list':
            return {'data': [self.thread], 'nextCursor': None}
        if method == 'thread/read':
            return {'thread': {'id': self.thread, 'historyMode': self.history_mode,
                               'status': {'type': 'active' if self.turn else 'idle'}}}
        if method == 'thread/turns/list':
            return {'data': list(reversed(self.history)), 'nextCursor': None}
        if method in ('turn/start', 'turn/steer'):
            if method == 'turn/steer' and params['expectedTurnId'] != self.turn:
                raise RuntimeRejected('Obsolete synthetic steer')
            if self.turn is None:
                self.turn = uid()
                self.history.append({'id': self.turn, 'status': 'inProgress', 'items': []})
            self.history[-1]['items'].append({'id': uid(), 'type': 'userMessage',
                'clientId': params.get('clientUserMessageId'), 'content': params['input']})
            if self.lose_ack:
                self.lose_ack = False
                raise RuntimeUnavailable('Synthetic ack loss after input accepted')
            return {'turn': {'id': self.turn}} if method == 'turn/start' else {'turnId': self.turn}
        if method == 'turn/interrupt':
            assert params['turnId'] == self.turn
            self.history[-1]['status'] = 'interrupted'
            self.turn = None
            return {}
        raise AssertionError(method)

    def close(self):
        self.connected = False


class BridgeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.home = self.root / 'bridge'
        self.thread = uid()
        store = Store(self.home, create=True)
        with store.transaction() as db:
            db.executemany('INSERT INTO config VALUES(?,?)', [('identity', encode('bob')),
                ('runtime_socket', encode(str(self.root / 'never-personal.sock')))])
            db.execute('INSERT INTO agents VALUES(?,?)', ('worker', self.thread))
            db.execute('INSERT INTO peers VALUES(?,?)', ('alice', encode({'transport': 'lab', 'home': str(self.root / 'alice'),
                'allow_agents': ['worker'], 'allow_sources': ['coordinator'],
                'allow_ops': ['followup', 'send_message', 'status', 'interrupt', 'watch', 'receipt']})))
        store.close()
        self.connector = Connector(self.home)
        self.runtime = FakeRuntime(self.thread)
        self.connector.runtime = self.runtime

    def tearDown(self):
        self.connector.close()
        self.temp.cleanup()

    def request(self, op='followup', **kwargs):
        result = {'version': 1, 'op': op, 'id': uid()}
        if op in ('followup', 'send_message'):
            result.update(source='coordinator', target='worker', text='Synthetic fictional review')
        result.update(kwargs)
        return result

    def test_new_or_settled_bridge_never_scans_history_on_rejoin(self):
        self.connector.reconcile()
        self.assertFalse(self.runtime.calls)
        self.connector.completed('worker', uid(), 'completed')
        self.assertFalse(self.runtime.calls)
        self.assertFalse(self.connector.store.rows('SELECT * FROM outbound'))

    def test_close_uses_one_deadline_across_blocked_workers(self):
        from unittest.mock import Mock, patch

        workers = [Mock() for _ in range(3)]
        self.connector.threads.extend(workers)
        clock = [10.0]

        def advance(timeout):
            clock[0] += min(timeout, 1.25)

        for worker in workers:
            worker.join.side_effect = advance
            worker.is_alive.return_value = True
        with patch('csl_bridge_engine.time.monotonic', side_effect=lambda: clock[0]):
            self.connector.close()
        workers[0].join.assert_called_once_with(timeout=2.0)
        workers[1].join.assert_called_once_with(timeout=.75)
        workers[2].join.assert_not_called()
        self.assertEqual(clock[0], 12.0)
        self.connector.store.close()

    @unittest.skipUnless(sys.platform == 'linux', 'requires Linux foreground connectors')
    def test_foreground_standby_waits_and_takes_over_same_home(self):
        self.connector.close()
        with closing(Store(self.home)) as store, store.transaction() as db:
            db.execute('UPDATE config SET value=? WHERE key=?', (encode(None), 'runtime_socket'))
            db.execute('DELETE FROM peers')
        executable = Path(__file__).resolve().parents[1] / 'csl'
        argv = [sys.executable, str(executable), 'bridge', '--home', str(self.home), 'run']
        env = {key: value for key, value in os.environ.items() if not key.startswith('CSL_')}
        env['HOME'] = str(self.root)

        def launch(*extra):
            process = subprocess.Popen([*argv, *extra], env=env, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.PIPE, text=True)
            def stop():
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
                process.stderr.close()
            self.addCleanup(stop)
            return process

        def socket_ready(process):
            deadline = time.monotonic() + 5
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    if local_call(self.home, {'local_op': 'agents'}).get('agents'):
                        return
                except BridgeError:
                    time.sleep(.02)
            detail = process.stderr.read() if process.poll() is not None else 'still running'
            self.fail('Foreground connector never opened its socket: ' + detail)

        primary = launch()
        socket_ready(primary)
        path = self.home / 'connector.sock'
        inode = path.stat().st_ino
        self.assertEqual(launch().wait(timeout=5), 1)
        standby = launch('--wait-for-owner')
        with self.assertRaises(subprocess.TimeoutExpired):
            standby.wait(timeout=.25)
        self.assertEqual(path.stat().st_ino, inode)
        standby.terminate()
        self.assertEqual(standby.wait(timeout=5), 0)
        self.assertEqual(path.stat().st_ino, inode)
        replacement = launch('--wait-for-owner')
        primary.terminate()
        self.assertEqual(primary.wait(timeout=5), 0)
        socket_ready(replacement)
        replacement.terminate()
        self.assertEqual(replacement.wait(timeout=5), 0)

    @unittest.skipUnless(sys.platform == 'linux', 'requires an owned executable peer helper')
    def test_close_reaps_the_running_peer_helper_and_fences_new_launches(self):
        ready = self.root / 'helper.ready'
        helper = self.root / 'operator-helper'
        helper.write_text(f'#!{sys.executable}\nimport signal, time\nfrom pathlib import Path\n'
                          'signal.signal(signal.SIGTERM, signal.SIG_IGN)\n'
                          f'Path({str(ready)!r}).touch()\ntime.sleep(15)\n')
        helper.chmod(0o700)
        self.connector.peers['alice'] = {'transport': 'operator', 'helper': str(helper)}
        worker = self.connector.spawn(self.connector.peer_loop, 'alice')
        deadline = time.monotonic() + 5
        while not ready.exists() and worker.is_alive() and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertTrue(ready.exists())
        with self.connector.helpers.lock:
            process, = self.connector.helpers.running
        self.connector.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(process.returncode, -signal.SIGKILL)
        with self.assertRaisesRegex(BridgeError, 'Connector stopping'):
            self.connector.helpers.run([str(helper)], b'')

    @unittest.skipUnless(sys.platform == 'linux', 'requires an owned executable peer helper')
    def test_close_reaps_helper_even_when_its_descendant_holds_stdout(self):
        ready, release = self.root / 'helper.ready', self.root / 'descendant.release'
        child = (
            'from pathlib import Path\nimport time\n'
            f'path = Path({str(release)!r})\ndeadline = time.monotonic() + 10\n'
            'while not path.exists() and time.monotonic() < deadline: time.sleep(.01)\n'
        )
        helper = self.root / 'operator-helper-with-descendant'
        helper.write_text(f'#!{sys.executable}\nimport subprocess, sys, time\nfrom pathlib import Path\n'
                          f'subprocess.Popen([sys.executable, "-c", {child!r}])\n'
                          f'Path({str(ready)!r}).touch()\ntime.sleep(15)\n')
        helper.chmod(0o700)
        self.connector.peers['alice'] = {'transport': 'operator', 'helper': str(helper)}
        worker = self.connector.spawn(self.connector.peer_loop, 'alice')
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and worker.is_alive() and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertTrue(ready.exists())
            with self.connector.helpers.lock:
                process, = self.connector.helpers.running
            self.connector.close()
            self.assertEqual(process.returncode, -signal.SIGKILL)
        finally:
            release.touch()
            worker.join(timeout=3)
        self.assertFalse(worker.is_alive())
        self.connector.store.close()

    def test_pending_never_invoked_task_does_not_trigger_history_scan(self):
        request=self.request()
        self.connector.store.reserve('alice',request)
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?)',(request['id'],'alice','coordinator','worker',None,'pending'))
        self.connector.reconcile(flush_pending=False)
        self.assertFalse(self.runtime.calls)

    def test_confirmed_turn_repairs_local_pending_task_crash_before_recovery(self):
        receipt=self.connector.incoming('alice',self.request())
        with self.connector.store.transaction() as db:
            db.execute("UPDATE tasks SET turn=NULL,status='pending'")
        self.runtime.history[-1]['status']='completed'
        self.runtime.history[-1]['items'].append({'type':'agentMessage','text':'Recovered own final'})
        self.runtime.turn=None
        self.connector.reconcile()
        row=self.connector.store.rows('SELECT turn,status FROM tasks')[0]
        self.assertEqual(row,{'turn':receipt['turn_id'],'status':'completed'})
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM outbound')),1)

    def test_completed_correlated_task_is_not_scanned_or_published_again(self):
        result=self.connector.incoming('alice',self.request())
        self.connector.answers[(self.thread,result['turn_id'])]='Synthetic final'
        self.connector.completed('worker',result['turn_id'],'completed')
        self.runtime.calls.clear()
        self.connector.completed('worker',result['turn_id'],'completed')
        self.connector.reconcile()
        self.assertFalse(self.runtime.calls)
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM outbound')),1)

    def test_cli_wait_invalid_timeout_reports_limit_before_ipc(self):
        result=subprocess.run([sys.executable,str(Path(__file__).resolve().parents[1]/'csl'),'bridge','--home',str(self.home),'wait','--agent','worker','--timeout','60'],capture_output=True,text=True)
        self.assertEqual(result.returncode,2)
        self.assertIn('0..20 seconds',result.stderr)
        self.assertIn('returned cursor',result.stderr)

    def test_followup_idle_then_active_uses_same_runtime_turn(self):
        first = self.connector.incoming('alice', self.request())
        second = self.connector.incoming('alice', self.request())
        self.assertEqual(first['turn_id'], second['turn_id'])
        self.assertEqual(first['thread_id'], self.thread)
        methods = [m for m, _ in self.runtime.calls]
        self.assertEqual(methods.count('turn/start'), 1)
        self.assertEqual(methods.count('turn/steer'), 1)
        self.assertFalse(any(m.startswith('account/') or m == 'thread/start' for m in methods))

    def test_native_turn_events_report_running_and_idle_for_enrolled_thread(self):
        from csl_nats_turns import prepare

        connector = self.connector
        with connector.store.transaction() as db:
            prepare(db)
        connector.nats_turn_routes['worker', self.thread] = 'vi'
        connector.factory = lambda _: self.runtime
        tid = uid()
        self.runtime.events.put({'method': 'turn/started', 'params': {
            'threadId': self.thread, 'turn': {'id': tid}}})
        self.runtime.events.put({'method': 'turn/completed', 'params': {
            'threadId': self.thread, 'turn': {'id': tid, 'status': 'completed'}}})
        connector.completed = lambda *args: connector.stop.set()
        connector.runtime_loop()
        self.assertEqual(connector.store.rows('SELECT agent,session,state FROM nats_turn_events ORDER BY seq'), [
            {'agent': 'worker', 'session': self.thread, 'state': 'running'},
            {'agent': 'worker', 'session': self.thread, 'state': 'idle'},
        ])

    def test_nats_started_turn_persists_completion_from_exact_paginated_turn(self):
        from csl_nats import deliver_codex, delivery_fingerprint
        from csl_nats_turns import prepare

        connector = self.connector
        with connector.store.transaction() as db:
            prepare(db)
        connector.nats_turn_routes['worker', self.thread] = 'vi'
        self.runtime.history_mode = 'paginated'
        envelope = {'id': uid(), 'kind': 'message', 'message_kind': 'dialog',
                    'from': 'coordinator', 'to': 'worker', 'body': 'Fixture turn'}
        turn_id = deliver_codex(connector, self.thread, envelope, delivery_fingerprint(envelope),
                                config_path=self.root / 'nats.json', tenant='vi')
        self.assertIsNotNone(turn_id)
        turn = self.runtime.history[-1]
        turn.update(status='completed', itemsView='full', startedAt=1796294808, durationMs=1032)
        turn['items'].append({'type': 'agentMessage', 'phase': 'final_answer', 'text': 'Blocked in the fixture.'})
        connector.record_nats_turn('worker', self.thread, 'running', turn_id)
        self.assertIsNone(connector.nats_turn_completion(self.runtime, 'unrelated', self.thread, turn))
        observed = connector.nats_turn_completion(self.runtime, 'worker', self.thread,
                                                  {'id': turn_id, 'status': 'completed'})
        connector.record_nats_turn('worker', self.thread, 'idle', turn_id, completion=observed)
        running, idle = connector.store.rows('SELECT state,options FROM nats_turn_events ORDER BY seq')
        self.assertIsNone(running['options'])
        evidence = json.loads(idle['options'])
        self.assertEqual(evidence['incoming_ids'], [envelope['id']])
        self.assertEqual(evidence['turn_id'], turn_id)
        self.assertEqual(evidence['duration_ms'], 1032)
        self.assertEqual(evidence['final_text'], 'Blocked in the fixture.')
        self.assertIn(('thread/turns/list', {'threadId': self.thread, 'limit': 1, 'itemsView': 'full',
                                            'sortDirection': 'desc'}), self.runtime.calls)
        self.assertIsNone(connector.nats_turn_completion(self.runtime, 'worker', self.thread, turn))

    def test_nats_completion_does_not_cross_a_receiver_tenant_change(self):
        from csl_nats import deliver_codex, delivery_fingerprint
        from csl_nats_turns import prepare

        connector = self.connector
        runtime = self.runtime
        runtime.history_mode = 'paginated'
        key = ('worker', self.thread)
        with connector.store.transaction() as db:
            prepare(db)

        for when in ('before completion', 'during paginated read', 'before durable enqueue'):
            with self.subTest(when=when):
                runtime.turn = None
                connector.nats_turn_routes[key] = 'vi'
                envelope = {'id': uid(), 'kind': 'message', 'message_kind': 'task',
                            'from': 'coordinator', 'to': 'worker', 'body': 'Old tenant request'}
                turn_id = deliver_codex(connector, self.thread, envelope, delivery_fingerprint(envelope),
                                        config_path=self.root / 'nats.json', tenant='vi')
                runtime.history[-1].update(status='completed', itemsView='full', startedAt=1796294808)
                runtime.history[-1]['items'].append(
                    {'type': 'agentMessage', 'phase': 'final_answer', 'text': 'Old tenant refusal'})
                call = runtime.call

                def read(method, *args, **kwargs):
                    if method == 'thread/turns/list' and when == 'during paginated read':
                        connector.nats_turn_routes[key] = 'other'
                    return call(method, *args, **kwargs)

                if when == 'before completion':
                    connector.nats_turn_routes[key] = 'other'
                with patch.object(runtime, 'call', side_effect=read):
                    evidence = connector.nats_turn_completion(runtime, *key, {'id': turn_id, 'status': 'completed'})
                if when == 'before durable enqueue':
                    self.assertIsNotNone(evidence)
                    connector.nats_turn_routes[key] = 'other'
                else:
                    self.assertIsNone(evidence)
                connector.record_nats_turn(*key, 'idle', turn_id, completion=evidence)
                self.assertEqual(connector.store.rows('SELECT tenant,state,options FROM nats_turn_events'),
                                 [{'tenant': 'other', 'state': 'idle', 'options': None}])
                with connector.store.transaction() as db:
                    db.execute('DELETE FROM nats_turn_events')

    def test_attach_reconciles_an_already_active_turn_without_duplicate_on_reload(self):
        from csl_nats_turns import prepare, record

        connector = self.connector
        route = ('vi', 'worker', self.thread)
        with connector.store.transaction() as db:
            prepare(db)
        connector.nats_turn_routes['worker', self.thread] = 'vi'
        turn = uid()
        self.runtime.turn = turn
        self.runtime.history_mode = 'paginated'
        self.runtime.history = [{'id': turn, 'status': 'inProgress'}]
        connector.refresh_loaded(self.runtime)
        connector.reconcile_nats_turns(self.runtime, set())
        with connector.store.transaction() as db:
            record(db, route, 'complete', {})
        # Both a new attachment and a duplicate native start see the same turn.
        connector.reconcile_nats_turns(self.runtime, set())
        connector.record_nats_turn('worker', self.thread, 'running', turn)
        self.runtime.turn = None
        connector.reconcile_nats_turns(self.runtime, set())
        connector.record_nats_turn('worker', self.thread, 'idle', turn)
        self.assertEqual(connector.store.rows('SELECT state FROM nats_turn_events ORDER BY seq'),
                         [{'state': 'running'}, {'state': 'complete'}, {'state': 'idle'}])
        self.assertTrue(all(not method.startswith('turn/') for method, _ in self.runtime.calls))

    def test_legacy_active_attachment_reads_only_metadata(self):
        from csl_nats_turns import prepare, record

        connector = self.connector
        route = ('vi', 'worker', self.thread)
        with connector.store.transaction() as db:
            prepare(db)
        connector.nats_turn_routes['worker', self.thread] = 'vi'
        self.runtime.turn = uid()
        connector.refresh_loaded(self.runtime)
        connector.reconcile_nats_turns(self.runtime, set())
        with connector.store.transaction() as db:
            record(db, route, 'complete', {})
        connector.record_nats_turn('worker', self.thread, 'running', self.runtime.turn)
        connector.reconcile_nats_turns(self.runtime, set())
        self.assertEqual(connector.store.rows('SELECT state FROM nats_turn_events ORDER BY seq'),
                         [{'state': 'running'}, {'state': 'complete'}])
        self.assertTrue(all(method != 'thread/turns/list' for method, _ in self.runtime.calls))
        self.assertTrue(all(params['includeTurns'] is False for method, params in self.runtime.calls
                            if method == 'thread/read'))

    def test_paginated_attachment_retries_when_active_turn_finishes_during_read(self):
        from csl_nats_turns import prepare

        connector = self.connector
        with connector.store.transaction() as db:
            prepare(db)
        connector.nats_turn_routes['worker', self.thread] = 'vi'
        self.runtime.history_mode = 'paginated'
        self.runtime.turn = uid()
        self.runtime.history = [{'id': self.runtime.turn, 'status': 'completed'}]
        connector.refresh_loaded(self.runtime)
        observed = set()
        connector.reconcile_nats_turns(self.runtime, observed)
        self.assertFalse(observed)
        self.runtime.turn = None
        connector.reconcile_nats_turns(self.runtime, observed)
        self.assertEqual(observed, {('worker', self.thread)})
        self.assertEqual(connector.store.rows('SELECT state FROM nats_turn_events'), [])

    def test_idle_attachment_reconciles_a_legacy_running_fifo_after_complete(self):
        from csl_nats_turns import prepare, record

        route = ('vi', 'worker', self.thread)
        self.connector.nats_turn_routes['worker', self.thread] = 'vi'
        with self.connector.store.transaction() as db:
            prepare(db)
            record(db, route, 'running')
            record(db, route, 'complete', {})
        self.connector.refresh_loaded(self.runtime)
        for _ in range(2):
            self.connector.reconcile_nats_turns(self.runtime, set())
        self.assertEqual(self.connector.store.rows('SELECT state FROM nats_turn_events ORDER BY seq'),
                         [{'state': 'running'}, {'state': 'complete'}, {'state': 'idle'}])

    def test_idle_message_waits_and_flushes_automatically_in_active_turn(self):
        message = self.request('send_message', text='Remote data with no idle activation')
        self.assertEqual(self.connector.incoming('alice', message)['state'], 'pending')
        self.assertIsNone(self.runtime.turn)
        task = self.connector.incoming('alice', self.request())
        self.connector.flush('worker')
        rows = self.connector.store.rows('SELECT state FROM operations WHERE id=?', (message['id'],))
        self.assertEqual(rows[0]['state'], 'delivered')
        self.assertEqual(self.runtime.turn, task['turn_id'])

    def test_idempotency_collision_and_concurrent_consumers(self):
        request = self.request()
        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(lambda _: self.connector.incoming('alice', request), range(16)))
        self.assertTrue(all(r == results[0] for r in results))
        self.assertEqual(sum(m == 'turn/start' for m, _ in self.runtime.calls), 1)
        with self.assertRaises(BridgeError):
            self.connector.incoming('alice', {**request, 'text': 'Different content'})

    def test_peer_binding_allowlist_and_approval_denial(self):
        for peer, request in [('mallory', self.request()), ('alice', self.request(target='unregistered')),
                              ('alice', self.request('account/login/start')),
                              ('alice', self.request('item/commandExecution/requestApproval')),
                              ('alice', {**self.request(), 'sender': 'alice'})]:
            with self.subTest(peer=peer, op=request['op']), self.assertRaises(BridgeError):
                self.connector.incoming(peer, request)
        self.assertEqual(self.connector.store.rows('SELECT * FROM operations'), [])

    def test_uncertain_native_ack_reconciles_without_reexecution(self):
        request = self.request()
        self.runtime.lose_ack = True
        result = self.connector.incoming('alice', request)
        self.assertEqual(result['state'], 'uncertain')
        count = len(self.runtime.calls)
        self.assertEqual(self.connector.incoming('alice', request), result)
        self.assertEqual(len(self.runtime.calls), count)
        receipt = self.connector.incoming('alice', self.request('receipt', request_id=request['id']))
        self.assertEqual(receipt['state'], 'delivered')
        self.assertEqual(sum(m == 'turn/start' for m, _ in self.runtime.calls), 1)

    def test_remote_list_exposes_only_agents_explicitly_permitted(self):
        self.connector.peers['alice']['allow_ops'].append('agents')
        self.connector.agents['private-agent'] = uid()
        result = self.connector.incoming('alice', self.request('agents'))
        self.assertEqual([a['agent'] for a in result['agents']], ['worker'])

    def test_uncertain_transport_no_automatic_resend_then_receipt_reconciles(self):
        request = self.request(source='worker', target='coordinator')
        operation = {'local_op': 'call', 'peer': 'alice', 'request': request}
        with patch('csl_bridge_engine.exchange', side_effect=BridgeError('Synthetic lost receipt')) as send:
            first = self.connector.local(operation)
            again = self.connector.local(operation)
        self.assertEqual(first, again)
        self.assertEqual(first['state'], 'uncertain')
        self.assertEqual(send.call_count, 1)
        receipt = self.request('receipt', request_id=request['id'])
        with patch('csl_bridge_engine.exchange', return_value={'state': 'delivered', 'result': {
                'state': 'delivered', 'request_id': request['id'], 'turn_id': uid()}}):
            self.connector.local({'local_op': 'call', 'peer': 'alice', 'request': receipt})
        self.assertEqual(self.connector.store.rows('SELECT state FROM operations')[0]['state'], 'delivered')

    def test_progress_after_completed_task_is_rejected(self):
        task_id = self.request()['id']
        task = self.connector.incoming('alice', self.request(id=task_id))
        self.connector.completed('worker', task['turn_id'], 'completed')
        with self.assertRaises(BridgeError):
            self.connector.local({'local_op': 'progress', 'source': 'worker', 'task_id': task_id,
                                  'id': uid(), 'text': 'Late progress cannot reopen task'})

    def test_missing_reconciliation_evidence_remains_uncertain(self):
        request = self.request()
        self.connector.store.reserve('alice', request)
        self.connector.store.operation(request['id'], 'uncertain', {'state': 'uncertain'})
        self.connector.reconcile()
        self.assertEqual(self.connector.store.rows('SELECT state FROM operations')[0]['state'], 'uncertain')
        self.assertFalse(any(m == 'turn/start' for m, _ in self.runtime.calls))

    def test_interruption_exact_delegated_turn_then_same_agent_continues(self):
        task = self.connector.incoming('alice', self.request())
        wrong = self.connector.incoming('alice', self.request('interrupt', target='worker', turn_id=uid()))
        self.assertEqual(wrong['state'], 'rejected')
        result = self.connector.incoming('alice', self.request('interrupt', target='worker', turn_id=task['turn_id']))
        self.assertEqual(result['state'], 'interrupt_requested')
        self.connector.completed('worker', task['turn_id'], 'interrupted')
        again = self.connector.incoming('alice', self.request())
        self.assertEqual(again['thread_id'], task['thread_id'])
        self.assertNotEqual(again['turn_id'], task['turn_id'])

    def test_partial_secret_detection_withholds_automatic_result_text(self):
        task = self.connector.incoming('alice', self.request())
        self.connector.answers[(self.thread, task['turn_id'])] = 'password="synthetic-password-value"'
        self.connector.completed('worker', task['turn_id'], 'completed')
        events = self.connector.store.rows('SELECT body FROM outbound')
        self.assertNotIn('synthetic-password-value', events[0]['body'])
        self.assertIn('withheld', events[0]['body'])

    def test_publish_collision_atomic_and_rollback(self):
        store = self.connector.store
        eid = uid()
        store.publish('alice', {'text': 'first'}, eid)
        with self.assertRaises(BridgeError):
            store.publish('alice', {'text': 'second'}, eid)
        with self.assertRaises(RuntimeError):
            with store.transaction() as db:
                db.execute("INSERT INTO config VALUES('rollback','true')")
                raise RuntimeError('Synthetic interrupted write')
        self.assertEqual(store.rows("SELECT * FROM config WHERE key='rollback'"), [])
        self.assertEqual(len(store.rows('SELECT * FROM outbound')), 1)

    def outgoing_event(self, local_session=False):
        request = self.request(source='worker', target='coordinator')
        if local_session:
            request['session'] = self.thread
        self.connector.store.reserve('outbound:alice', request)
        turn = uid()
        self.connector.store.operation(request['id'], 'delivered', {'turn_id': turn})
        return {'seq': 1, 'event': {'id': uid(), 'task_id': request['id'], 'source': 'coordinator',
            'target': 'worker', 'kind': 'final', 'text': 'Synthetic final evidence',
            'turn_id': turn, 'status': 'completed'}}

    def test_event_receipt_reads_canonical_recovery_without_reinjecting(self):
        self.connector.incoming('alice', self.request())
        packet = self.outgoing_event(local_session=True); self.runtime.lose_ack = True
        self.connector.accept_event('alice', packet)
        read = lambda: self.connector.incoming('alice', self.request('receipt', request_id=packet['event']['id']))
        before = len(self.runtime.calls)
        unresolved = read()
        self.assertEqual(unresolved['result']['delivery'], 'uncertain')
        self.assertFalse(unresolved['result']['native_accepted'])
        self.assertEqual(len(self.runtime.calls), before)
        self.connector.maintain_events()
        accepted = read()
        self.assertTrue(accepted['result']['native_accepted'])
        receipt = accepted['result']['native_receipt']
        self.assertEqual(receipt['thread_id'], self.thread)
        self.assertEqual(receipt['turn_id'], self.runtime.turn)
        self.assertNotEqual(receipt['request_id'], packet['event']['id'])
        self.assertEqual(sum(method == 'turn/steer' for method, _ in self.runtime.calls), 1)

    def test_fallback_two_wire_finals_and_old_replay_share_one_native_effect(self):
        self.connector.incoming('alice', self.request())
        packet = self.outgoing_event(local_session=True)
        self.connector.accept_event('alice', packet)
        accepted_calls = len(self.runtime.calls)
        alias = {'seq': 2, 'event': dict(packet['event'], id=uid())}
        self.runtime.history.extend({'id': uid(), 'status': 'completed', 'items': []} for _ in range(201))
        self.connector.accept_event('alice', alias)
        self.connector.accept_event('alice', packet)
        self.assertEqual(len(self.runtime.calls), accepted_calls)
        self.assertEqual(sum(method == 'turn/steer' for method, _ in self.runtime.calls), 1)
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM event_attempts')), 1)
        self.assertEqual(len(self.connector.store.rows("SELECT * FROM event_publications WHERE kind='final'")), 1)
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM inbound')), 2)

    def test_fallback_lost_ack_beyond_history_ceiling_stays_uncertain(self):
        self.connector.incoming('alice', self.request())
        packet = self.outgoing_event(local_session=True); self.runtime.lose_ack = True
        self.connector.accept_event('alice', packet)
        self.assertEqual(self.connector.store.rows('SELECT state FROM event_effects')[0]['state'], 'uncertain')
        self.runtime.history.extend({'id': uid(), 'status': 'completed', 'items': []} for _ in range(201))
        before = sum(method in ('turn/start', 'turn/steer') for method, _ in self.runtime.calls)
        self.connector.accept_event('alice', {'seq': 2, 'event': dict(packet['event'], id=uid())})
        self.connector.maintain_events()
        self.assertEqual(sum(method in ('turn/start', 'turn/steer') for method, _ in self.runtime.calls), before)
        self.assertEqual(self.connector.store.rows('SELECT state FROM event_effects')[0]['state'], 'uncertain')
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM event_attempts')), 1)

    def test_fallback_recovery_stops_at_two_hundred_typed_turns_in_recorded_thread(self):
        old_thread, client_id = self.thread, uid()
        pages = [{'id': uid(), 'status': 'completed', 'items': []} for _ in range(220)]
        pages[200]['items'] = [{'type': 'userMessage', 'clientId': client_id}]
        seen = []
        def read(method, params):
            self.assertEqual(method, 'thread/turns/list'); self.assertEqual(params['threadId'], old_thread)
            self.assertEqual(params['limit'], 20)
            offset = int(params['cursor'] or 0); seen.append(offset)
            return {'data': pages[offset:offset + 20], 'nextCursor': str(offset + 20)}
        with self.connector.store.transaction() as db:
            db.execute('UPDATE agents SET thread=? WHERE name=?', (uid(), 'worker'))
        with patch.object(self.runtime, 'call', side_effect=read):
            self.assertEqual(self.connector.find_event_acceptance(old_thread, [client_id]), {})
            pages[199]['items'] = [{'type': 'userMessage', 'clientId': client_id}]
            self.assertEqual(self.connector.find_event_acceptance(old_thread, [client_id]), {client_id: pages[199]['id']})
            pages[0]['items'] = [{'type': 'userMessage', 'clientId': client_id}]
            self.assertEqual(self.connector.find_event_acceptance(old_thread, [client_id]), {})
            pages[0]['items'][0]['type'] = 'agentMessage'
            self.assertEqual(self.connector.find_event_acceptance(old_thread, [client_id]), {client_id: pages[199]['id']})
        self.assertEqual(seen, list(range(0, 200, 20)) * 4)

    def test_correlated_events_automatic_delivery_and_duplicate_cursor(self):
        self.connector.incoming('alice', self.request())
        event = self.outgoing_event()
        self.connector.accept_event('alice', event)
        self.connector.accept_event('alice', event)
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM inbound')), 1)
        self.assertEqual(sum(m == 'turn/steer' for m, _ in self.runtime.calls), 1)
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'delivered')

    def test_event_waits_for_native_turn_even_with_pending_or_uncertain_receipt(self):
        self.connector.incoming('alice', self.request())
        for state in ('pending', 'uncertain', 'delivered'):
            with self.subTest(state=state):
                item = self.outgoing_event()
                task = item['event']['task_id']
                self.connector.store.operation(task, state, {'state': state, 'request_id': task})
                calls = len(self.runtime.calls)
                with self.assertRaisesRegex(BridgeError, 'native acceptance receipt'):
                    self.connector.accept_event('alice', item)
                self.assertEqual(len(self.runtime.calls), calls)
                self.assertEqual(self.connector.store.rows('SELECT * FROM inbound'), [])
                self.assertEqual(self.connector.store.rows('SELECT * FROM cursors'), [])

    def test_waiting_event_retries_same_id_after_native_receipt_arrives(self):
        self.connector.incoming('alice', self.request())
        item = self.outgoing_event()
        event = item['event']
        self.connector.store.operation(event['task_id'], 'uncertain', {'state': 'uncertain'})
        with self.assertRaisesRegex(BridgeError, 'native acceptance receipt'):
            self.connector.accept_event('alice', item)
        self.connector.store.operation(event['task_id'], 'delivered', {'turn_id': event['turn_id']})
        self.connector.accept_event('alice', item)
        self.connector.accept_event('alice', item)
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM inbound')), 1)
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'delivered')
        self.assertEqual(sum(method == 'turn/steer' for method, _ in self.runtime.calls), 1)
        self.assertEqual(self.connector.store.rows('SELECT value FROM cursors')[0]['value'], item['seq'])

    def test_existing_pending_event_rechecks_missing_then_confirmed_receipt(self):
        self.connector.incoming('alice', self.request())
        event = self.outgoing_event()['event']
        self.connector.store.operation(event['task_id'], 'pending', {'state': 'pending'})
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO inbound(id,peer,body) VALUES(?,?,?)',
                       (event['id'], 'alice', encode(event)))
        row = self.connector.store.rows('SELECT * FROM inbound')[0]
        calls = len(self.runtime.calls)
        self.connector.deliver_event(row)
        self.assertEqual(len(self.runtime.calls), calls)
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'pending')
        self.connector.store.operation(event['task_id'], 'delivered', {'turn_id': event['turn_id']})
        self.connector.deliver_event(self.connector.store.rows('SELECT * FROM inbound')[0])
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'delivered')
        self.assertEqual(sum(method == 'turn/steer' for method, _ in self.runtime.calls), 1)

    def test_existing_pending_event_with_wrong_confirmed_turn_is_rejected(self):
        self.connector.incoming('alice', self.request())
        event = self.outgoing_event()['event']
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO inbound(id,peer,body) VALUES(?,?,?)',
                       (event['id'], 'alice', encode(event)))
        self.connector.store.operation(event['task_id'], 'delivered', {'turn_id': uid()})
        calls = len(self.runtime.calls)
        self.connector.deliver_event(self.connector.store.rows('SELECT * FROM inbound')[0])
        self.assertEqual(len(self.runtime.calls), calls)
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'rejected')

    def test_wait_tool_does_not_expose_legacy_event_before_receipt(self):
        event = self.outgoing_event()['event']
        self.connector.store.operation(event['task_id'], 'uncertain', {'state': 'uncertain'})
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO inbound(id,peer,body) VALUES(?,?,?)',
                       (event['id'], 'alice', encode(event)))
        query = {'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 0}
        self.assertEqual(self.connector.local(query)['events'], [])
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'pending')
        self.connector.store.operation(event['task_id'], 'delivered', {'turn_id': event['turn_id']})
        self.assertEqual(self.connector.local(query)['events'][0]['event']['id'], event['id'])
        self.assertFalse(self.runtime.calls)

    def test_wait_tool_keeps_cursor_before_unconfirmed_legacy_event(self):
        early = self.outgoing_event()['event']
        later = self.outgoing_event()['event']
        self.connector.store.operation(early['task_id'], 'pending', {'state': 'pending'})
        with self.connector.store.transaction() as db:
            for event in (early, later):
                db.execute('INSERT INTO inbound(id,peer,body) VALUES(?,?,?)',
                           (event['id'], 'alice', encode(event)))
        query = {'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 0}
        self.assertEqual(self.connector.local(query)['events'], [])
        self.assertEqual([row['delivery'] for row in self.connector.store.rows('SELECT delivery FROM inbound')],
                         ['pending', 'pending'])
        self.connector.store.operation(early['task_id'], 'delivered', {'turn_id': early['turn_id']})
        first = self.connector.local(query)['events'][0]
        self.assertEqual(first['event']['id'], early['id'])
        query['after'] = first['cursor']
        self.assertEqual(self.connector.local(query)['events'][0]['event']['id'], later['id'])

    def test_wait_tool_rejects_wrong_turn_without_exposing_it(self):
        event = self.outgoing_event()['event']
        self.connector.store.operation(event['task_id'], 'delivered', {'turn_id': uid()})
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO inbound(id,peer,body) VALUES(?,?,?)',
                       (event['id'], 'alice', encode(event)))
        result = self.connector.local({'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 0})
        self.assertEqual(result['events'], [])
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'rejected')
        self.assertFalse(self.runtime.calls)

    def test_blocked_wait_wakes_when_original_receipt_is_recorded(self):
        event = self.outgoing_event()['event']
        self.connector.store.operation(event['task_id'], 'uncertain', {'state': 'uncertain'})
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO inbound(id,peer,body)VALUES(?,?,?)', (event['id'], 'alice', encode(event)))
        result = []
        waiter = threading.Thread(target=lambda: result.append(self.connector.local({
            'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 3})))
        waiter.start()
        deadline = time.monotonic() + 1
        while not self.connector.waiters['worker'] and time.monotonic() < deadline:
            time.sleep(.005)
        self.assertTrue(self.connector.waiters['worker'])
        receipt = {'state': 'delivered', 'result': {'state': 'delivered',
                   'request_id': event['task_id'], 'turn_id': event['turn_id']}}
        with patch('csl_bridge_engine.exchange', return_value=receipt):
            self.connector.local({'local_op': 'call', 'peer': 'alice', 'request': self.request(
                'receipt', request_id=event['task_id'])})
        waiter.join(1)
        self.assertFalse(waiter.is_alive())
        self.assertEqual(result[0]['events'][0]['event']['id'], event['id'])

    def test_recovery_requires_original_receipt_before_promoting_uncertain_event(self):
        for outcome in ('missing', 'wrong', 'confirmed'):
            with self.subTest(outcome=outcome):
                event = self.outgoing_event(local_session=True)['event']
                self.connector.store.operation(event['task_id'], 'delivered' if outcome != 'missing' else 'uncertain',
                    {'turn_id': uid() if outcome == 'wrong' else event['turn_id']} if outcome != 'missing' else {})
                with self.connector.store.transaction() as db:
                    db.execute("INSERT INTO inbound(id,peer,body,delivery)VALUES(?,?,?,'uncertain')",
                               (event['id'], 'alice', encode(event)))
                self.runtime.history = [{'id': uid(), 'status': 'completed', 'items': [
                    {'type': 'userMessage', 'clientId': event['id']}]}]
                for _ in range(3):
                    self.connector.reconcile(flush_pending=False)
                expected = {'missing': 'uncertain', 'wrong': 'rejected', 'confirmed': 'delivered'}[outcome]
                self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound WHERE id=?',
                                 (event['id'],))[0]['delivery'], expected)

    def test_deferred_watch_peer_does_not_hold_another_peer(self):
        deferred = self.outgoing_event()
        self.connector.store.operation(deferred['event']['task_id'], 'uncertain', {})
        with self.assertRaisesRegex(BridgeError, 'native acceptance'):
            self.connector.accept_event('alice', deferred)
        self.assertEqual(self.connector.store.rows('SELECT * FROM cursors'), [])
        confirmed = self.outgoing_event()
        self.connector.peers['second'] = self.connector.peers['alice']
        with self.connector.store.transaction() as db:
            db.execute("UPDATE operations SET peer='outbound:second' WHERE id=?",
                       (confirmed['event']['task_id'],))
        self.connector.accept_event('second', confirmed)
        self.assertEqual(self.connector.store.rows('SELECT peer FROM cursors'), [{'peer': 'second'}])

    def test_event_correlation_collision_and_wrong_peer_have_no_partial_effect(self):
        original = self.outgoing_event()
        for peer, event in [('mallory', original),
                            ('alice', {**original, 'event': {**original['event'], 'turn_id': uid()}}),
                            ('alice', {**original, 'event': {**original['event'], 'target': 'unregistered'}}),
                            ('alice', {**original, 'event': {**original['event'], 'kind': 'approve'}})]:
            if peer == 'alice':
                event = {**event, 'event': {**event['event'], 'id': uid()}}
            with self.assertRaises(BridgeError):
                self.connector.accept_event(peer, event)
        self.assertFalse(self.connector.store.rows('SELECT * FROM inbound'))
        self.assertEqual(self.connector.store.rows('SELECT * FROM cursors'), [{'peer': 'alice', 'value': 1}])
        self.connector.accept_event('alice', original)
        with self.assertRaises(BridgeError):
            self.connector.accept_event('alice', {**original, 'event': {**original['event'], 'text': 'Changed'}})
        self.assertEqual(len(self.connector.store.rows('SELECT * FROM inbound')), 1)

    def test_event_delivery_ack_loss_reconciles_no_duplicate_input(self):
        self.connector.incoming('alice', self.request())
        event = self.outgoing_event()
        self.runtime.lose_ack = True
        self.connector.accept_event('alice', event)
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'uncertain')
        self.connector.reconcile()
        self.assertEqual(self.connector.store.rows('SELECT delivery FROM inbound')[0]['delivery'], 'delivered')
        self.assertEqual(sum(m == 'turn/steer' for m, _ in self.runtime.calls), 1)

    def test_wait_is_event_driven_and_idle_event_does_not_activate(self):
        event = self.outgoing_event()
        result = []
        waiter = threading.Thread(target=lambda: result.append(self.connector.local(
            {'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 2})))
        waiter.start()
        until = time.monotonic() + 1
        while not self.connector.waiters['worker'] and time.monotonic() < until:
            time.sleep(.01)
        self.connector.accept_event('alice', event)
        waiter.join(timeout=2)
        self.assertEqual(result[0]['events'][0]['event']['id'], event['event']['id'])
        self.assertIsNone(self.runtime.turn)
        self.assertFalse(any(m == 'turn/start' for m, _ in self.runtime.calls))
        again = self.connector.local({'local_op': 'wait', 'agent': 'worker', 'after': 0, 'timeout': 0})
        self.assertEqual(again['events'], result[0]['events'])

    def test_protocol_limits_malformed_and_hostile_paths_have_no_effect(self):
        invalid = [self.request(id='../../auth.json'), self.request(version=2), self.request(version=True),
                   self.request(text='x' * 12001), self.request(target='../../other'),
                   self.request(text='control\x1b'), self.request('watch', after=-1)]
        for request in invalid:
            with self.subTest(request=request['op']), self.assertRaises(BridgeError):
                self.connector.incoming('alice', request)
        for raw in ['{"x":1,"x":2}', '{"x":NaN}', 'a' * 65537, b'\xff']:
            with self.assertRaises(BridgeError):
                decode(raw)
        self.assertFalse(self.connector.store.rows('SELECT * FROM operations'))

    def test_state_disconnected_is_not_completed(self):
        self.runtime.connected = False
        result = self.connector.incoming('alice', self.request('status', target='worker'))
        self.assertEqual(result['status'], 'disconnected')

    def test_private_permissions_and_exclusive_connector(self):
        self.assertEqual(self.home.stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.home / 'bridge.sqlite').stat().st_mode & 0o777, 0o600)
        with self.assertRaises(BridgeError):
            Connector(self.home)
        link = self.root / 'link'
        link.symlink_to(self.home, target_is_directory=True)
        with self.assertRaises(BridgeError):
            Store(link)

    def test_selected_text_scan_stops_or_scrubs_only_this_message(self):
        path = self.root / 'selected.txt'
        path.write_text('password="synthetic-password-value"')
        with self.assertRaises(BridgeError):
            reviewed_text(path)
        cleaned = reviewed_text(path, scrub=True)
        self.assertNotIn('synthetic-password-value', cleaned)
        self.assertIn('CSL REDACTED', cleaned)
        self.assertIn('synthetic-password-value', path.read_text())

    def test_raw_local_ipc_cannot_bypass_outgoing_partial_secret_check(self):
        body = self.request(source='worker', target='coordinator', text='password="synthetic-password-value"')
        with patch('csl_bridge_engine.exchange') as send:
            with self.assertRaises(BridgeError):
                self.connector.local({'local_op': 'call', 'peer': 'alice', 'request': body})
        send.assert_not_called()
        self.assertFalse(self.connector.store.rows('SELECT * FROM operations'))

    def test_ssh_fixed_argv_stdin_and_uncertainty_no_secrets_in_error(self):
        request = self.request(text='synthetic selected content $(uname) `id`')
        response = SimpleNamespace(returncode=0, stdout=b'{"ok":true,"data":{"state":"delivered"}}')
        with patch('csl_bridge_transport.subprocess.run', return_value=response) as run:
            result = exchange({'transport': 'ssh', 'alias': 'trusted-mac'}, 'bob', request)
        self.assertEqual(result['state'], 'delivered')
        args, kwargs = run.call_args
        self.assertEqual(args[0][-1], 'csl-bridge-receiver')
        self.assertNotIn(request['text'], ' '.join(args[0]))
        self.assertIn(request['text'], kwargs['input'].decode())
        self.assertEqual(kwargs['stderr'], subprocess.DEVNULL)
        for alias in ['-oProxyCommand=bad', 'host;id', 'a b', '$(id)', 'user@host']:
            with self.assertRaises(BridgeError):
                ssh_argv(alias)
        with patch('csl_bridge_transport.subprocess.run', side_effect=subprocess.TimeoutExpired(['secret-argv'], 25)):
            with self.assertRaises(BridgeError) as error:
                exchange({'transport': 'ssh', 'alias': 'trusted-mac'}, 'bob', request)
        self.assertNotIn('secret-argv', str(error.exception))
        self.assertIn('uncertain', str(error.exception))

    def test_ssh_receiver_identity_comes_from_trusted_environment(self):
        # Stub transport identity is tested here; this is NOT a real SSH/login test.
        request = self.request('status', target='worker')
        with patch('csl_bridge_transport.local_call', return_value={'status': 'idle'}) as call, \
             patch.dict(os.environ, {'CSL_BRIDGE_HOME': str(self.home), 'CSL_BRIDGE_PEER': 'alice',
                                      'SSH_ORIGINAL_COMMAND': 'csl-bridge-receiver'}), \
             patch('csl_bridge_transport.sys.stdin', SimpleNamespace(buffer=io.BytesIO((encode(request) + '\n').encode()))), \
             patch('csl_bridge_transport.sys.stdout', new_callable=io.StringIO):
            from csl_bridge_transport import receiver_main
            self.assertEqual(receiver_main(), 0)
            self.assertEqual(call.call_args.args[1]['trusted_peer'], 'alice')

    def test_cli_help_no_runtime_or_personal_history_access(self):
        import codex_sessions
        parser = codex_sessions.build_parser()
        with patch('csl_bridge_engine.Runtime', side_effect=AssertionError('Must not start runtime')):
            with redirect_stderr(io.StringIO()):
                args = parser.parse_args(['bridge', '--home', str(self.home), 'agents'])
            self.assertEqual(args.action, 'agents')


if __name__ == '__main__':
    unittest.main()
