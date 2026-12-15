import asyncio
from pathlib import Path
import os
import json
import shlex
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from threading import Condition, Event, RLock, Thread
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from csl_bridge_store import BridgeError, Store, encode
from csl_nats import ClaudeInbox, Client, Ledger, delivery_fingerprint, drained, message_text, receive_loop, start
from csl_nats_machine import Machine, ReceiverDrain, ReceiverRun, Receivers, provision_loop, read_private, write_private


class FakeProcesses:
    """Stands in for tmux creation and Linux pidfds: tmux servers by name, live
    processes by pid with their kernel start time, and every signal sent."""

    def __init__(self, servers=(), processes=None):
        self.servers, self.processes, self.signalled, self.tmux_calls = set(servers), dict(processes or {}), [], []
        self.descriptors = {}
        self.next_pid = 4242

    def run(self, argv, **_):
        self.tmux_calls.append(argv)
        name, verb = argv[2], argv[3]
        if verb == 'list-sessions':
            return subprocess.CompletedProcess(argv, 0 if name in self.servers else 1, stdout='', stderr='')
        if verb == 'new-session':
            self.servers.add(name)
            pid, self.next_pid = self.next_pid, self.next_pid + 1
            self.processes[pid] = '1000'
            return subprocess.CompletedProcess(argv, 0, stdout=f'%7 {pid}\n')
        raise AssertionError(f'unexpected tmux call {argv}')

    def start_ticks(self, pid):
        if pid not in self.processes:
            raise FileNotFoundError(pid)
        return self.processes[pid]

    def pidfd_open(self, pid):
        if pid not in self.processes:
            raise ProcessLookupError(pid)
        descriptor = os.open(os.devnull, os.O_RDONLY)  # a real descriptor the code may close
        self.descriptors[descriptor] = pid
        return descriptor

    def pidfd_send_signal(self, descriptor, signum):
        self.signalled.append((self.descriptors[descriptor], signum))

    def patches(self):
        import contextlib
        stack = contextlib.ExitStack()
        stack.enter_context(patch('subprocess.run', self.run))
        stack.enter_context(patch('csl_bridge_claude_notify.start_ticks', self.start_ticks))
        stack.enter_context(patch('os.pidfd_open', self.pidfd_open, create=True))
        stack.enter_context(patch('signal.pidfd_send_signal', self.pidfd_send_signal, create=True))
        return stack


class MachineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        environment = patch.dict(os.environ, {'HOME': str(self.root), 'CODEX_HOME': str(self.root / '.codex'),
                                               'CLAUDE_CONFIG_DIR': str(self.root / '.claude')})
        environment.start()
        self.addCleanup(environment.stop)
        self.store = Store(self.root / 'bridge', create=True)
        self.addCleanup(self.store.close)
        self.thread = str(uuid.uuid4())
        self.profile = self.root / 'claude'
        self.config = self.root / 'vi.json'
        self.routes = self.root / 'routes.json'
        self.launcher = Path(__file__).resolve().parents[1] / 'csl'
        self.connector = SimpleNamespace(store=self.store, agents={}, locks={}, waiters={}, ready=Mock(),
                                         client_only=False, spawn=Mock(), nats_turn_routes={},
                                         attached_threads={self.thread}, changed=Condition(),
                                         attach_loaded_thread=Mock(return_value=True))
        runtime = self.connector.ready.return_value
        runtime.call.return_value = {'thread': {'id': self.thread, 'status': {'type': 'idle'}}}
        self.receivers = SimpleNamespace(connector=self.connector, path=self.config, stop=Mock(), start=Mock())
        ready = Event()
        ready.set()
        self.receivers.start.return_value = ready
        self.metadata = self.root / 'machine.json'
        write_private(self.metadata, encode({
            'machine': 'threadripper', 'credentials': str(self.root / 'machine.creds'),
            'credentials_dir': str(self.root / 'creds'), 'mailbox_dir': str(self.root / 'mailboxes'),
            'claude_configs': [str(self.profile)], 'sender_routes': str(self.routes), 'launcher': str(self.launcher),
        }))
        write_private(self.root / 'machine.creds', 'synthetic credential')
        write_private(self.config, encode({'tenant': 'vi', 'servers': ['tls://localhost:4222'], 'cafile': '/fixture/ca',
                                         'connector_home': str(self.store.home), 'agents': {}}))
        self.machine = Machine(self.receivers, self.metadata)
        signing = patch('csl_nats_machine.enrollment_credentials', return_value='fixture agent credential')
        signing.start()
        self.addCleanup(signing.stop)

    def apply(self, action, cli, *, name='worker', thread=None):
        request = {'action': action, 'name': name, 'cli': cli}
        if action == 'onboard':
            request.update(thread=thread or self.thread, jwt='fixture', seed='fixture')
        return self.machine.apply(encode(request).encode())

    def test_codex_mapping_and_offboard_are_repeatable(self):
        for _ in range(2):
            self.assertEqual(self.apply('onboard', 'codex'), {'state': 'ready', 'step': 'onboarded'})
            self.assertEqual(self.connector.agents, {'worker': self.thread})
        creds = self.root / 'creds' / 'worker.creds'
        from csl_nats_hierarchy import has_instructions, instruction_path
        self.assertTrue(has_instructions(instruction_path().read_bytes()))
        self.assertFalse((self.root / '.claude').exists())
        self.assertEqual(creds.stat().st_mode & 0o777, 0o600)
        self.assertEqual(read_private(self.routes)['senders'], {'worker': str(self.config)})
        for _ in range(2):
            self.assertEqual(self.apply('offboard', 'codex'), {'state': 'ready', 'step': 'offboarded'})
        self.assertEqual(self.store.agents(), {})
        self.assertEqual(read_private(self.config)['agents'], {})
        self.assertEqual(read_private(self.routes)['senders'], {})

    def test_codex_onboard_requires_exact_attachment_before_local_changes(self):
        self.connector.attach_loaded_thread.return_value = False
        original = self.config.read_bytes()

        self.assertEqual(self.apply('onboard', 'codex'),
                         {'state': 'failed', 'step': 'native_thread_not_loaded'})
        self.connector.attach_loaded_thread.assert_called_once_with(self.thread)
        self.receivers.stop.assert_not_called()
        self.receivers.start.assert_not_called()
        self.assertEqual(self.config.read_bytes(), original)
        self.assertEqual(self.store.agents(), {})
        self.assertEqual(self.store.rows('SELECT * FROM nats_provisioning'), [])
        self.assertFalse((self.root / 'creds' / 'worker.creds').exists())
        self.assertFalse(self.routes.exists())

    def prepare_rebind_fixture(self):
        self.assertEqual(self.apply('onboard', 'codex')['state'], 'ready')
        with self.store.transaction() as db:
            db.execute('CREATE TABLE nats_move_pauses(agent PRIMARY KEY, session, operation, state)')
        self.receivers.lock = RLock()
        self.receivers.paused = lambda name: next(iter(self.store.rows(
            'SELECT * FROM nats_move_pauses WHERE agent=?', (name,))), None)

        def move_pause(name, session, operation, *, resume=False):
            with self.store.transaction() as db:
                if resume:
                    db.execute('DELETE FROM nats_move_pauses WHERE operation=?', (operation,))
                else:
                    db.execute("INSERT INTO nats_move_pauses VALUES (?,?,?,'paused')",
                               (name, session, operation))
            return {'state': 'resumed' if resume else 'paused'}

        self.receivers.move_pause = Mock(side_effect=move_pause)
        return {'name': 'worker', 'cli': 'codex', 'operation_id': str(uuid.uuid4()),
                'from_thread': self.thread, 'thread': str(uuid.uuid4())}

    def rebind(self, request, action):
        return self.machine.apply(encode(dict(request, action='rebind-' + action)).encode())

    def test_live_rebind_is_exact_idempotent_and_preserves_credential(self):
        request = self.prepare_rebind_fixture()
        self.assertEqual(self.rebind(request, 'prepare')['state'], 'prepared')
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.assertEqual(self.apply('offboard', 'codex')['step'], 'rebind_pending')
        self.assertEqual(self.rebind(dict(request, thread=str(uuid.uuid4())), 'commit')['state'], 'failed')
        credential = self.root / 'creds/worker.creds'
        seed_before = credential.read_bytes()
        self.assertEqual(self.rebind(request, 'commit')['state'], 'ready')
        self.assertEqual(self.store.agents(), {'worker': request['thread']})
        self.assertEqual(read_private(self.config)['agents']['worker']['session'], request['thread'])
        self.assertEqual(credential.read_bytes(), seed_before)
        self.machine = Machine(self.receivers, self.metadata)
        self.assertEqual(self.rebind(request, 'commit')['state'], 'ready')
        self.assertEqual(self.rebind(request, 'abort')['step'], 'already_committed')
        self.receivers.move_pause.assert_called_once()

    def test_rebind_aborts_prepared_and_refuses_unloaded_target(self):
        request = self.prepare_rebind_fixture()
        self.connector.attach_loaded_thread.return_value = False
        self.assertEqual(self.rebind(request, 'prepare')['step'], 'native_thread_not_loaded')
        self.assertEqual(self.rebind(request, 'prepare')['step'], 'native_thread_not_loaded')
        self.connector.attach_loaded_thread.return_value = True
        request['operation_id'] = str(uuid.uuid4())
        self.assertEqual(self.rebind(request, 'prepare')['state'], 'prepared')
        self.assertEqual(self.rebind(request, 'abort')['state'], 'aborted')
        self.assertEqual(self.rebind(request, 'commit')['state'], 'aborted')
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.receivers.move_pause.assert_not_called()

    def test_rebind_failed_attachment_replays_failure_and_releases_local_reservation(self):
        request = self.prepare_rebind_fixture()
        self.connector.attach_loaded_thread.side_effect = OSError('synthetic disconnect')
        first = self.rebind(request, 'prepare')
        self.assertEqual((first['state'], first['step']), ('failed', 'native_attachment'))
        self.assertEqual(self.rebind(request, 'prepare'), first)
        self.connector.attach_loaded_thread.side_effect = None
        self.assertEqual(self.rebind(dict(request, operation_id=str(uuid.uuid4())), 'prepare')['state'], 'prepared')

    def test_interrupted_rebind_finishes_with_same_id_after_reopen(self):
        request = self.prepare_rebind_fixture()
        self.assertEqual(self.rebind(request, 'prepare')['state'], 'prepared')

        def durable_then_fail(path, contents):
            write_private(path, contents)
            raise OSError('lost after adapter replace')

        with patch('csl_nats_machine.write_private', side_effect=durable_then_fail):
            self.assertEqual(self.rebind(request, 'commit')['step'], 'local_binding')
        self.assertEqual(read_private(self.config)['agents']['worker']['session'], request['thread'])
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.assertEqual(self.receivers.paused('worker')['state'], 'paused')
        self.machine = Machine(self.receivers, self.metadata)
        self.connector.attach_loaded_thread.reset_mock()
        self.connector.attach_loaded_thread.return_value = False
        self.receivers.start.reset_mock()
        self.assertEqual(self.rebind(request, 'commit'), {
            'operation_id': request['operation_id'], 'state': 'pending', 'step': 'native_thread_not_loaded',
        })
        self.connector.attach_loaded_thread.assert_called_once_with(request['thread'])
        self.receivers.start.assert_not_called()
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.assertEqual(self.receivers.paused('worker')['operation'], request['operation_id'])
        self.assertEqual(self.store.rows('SELECT phase FROM nats_codex_rebinds WHERE id=?',
                                         (request['operation_id'],))[0]['phase'], 'committing')
        self.connector.attach_loaded_thread.return_value = True
        self.assertEqual(self.rebind(request, 'commit')['state'], 'ready')
        self.assertEqual(self.store.agents(), {'worker': request['thread']})
        self.assertIsNone(self.receivers.paused('worker'))

    def test_move_pause_is_operation_bound_and_survives_adapter_reopen(self):
        endpoint = {'session': self.thread}
        settings = {'tenant': 'vi', 'agents': {'worker': endpoint}}
        operation = str(uuid.uuid4())
        stop = Event()
        thread = Mock()
        thread.is_alive.return_value = False
        receivers = Receivers(self.connector, self.config)
        with (patch.object(receivers, 'move_endpoint', return_value=(settings, endpoint)),
              patch.object(receivers, 'source_idle', return_value=False)):
            self.assertEqual(receivers.move_pause('worker', self.thread, operation)['step'], 'source_idle')
        Ledger(self.store, 'vi', 'worker', self.thread)
        receivers.running['worker'] = ReceiverRun(stop, thread, self.thread, ReceiverDrain(), Event())
        with (patch.object(receivers, 'move_endpoint', return_value=(settings, endpoint)),
              patch.object(receivers, 'source_idle', return_value=True),
              patch('csl_nats_machine.Event') as event):
            event.return_value.wait.return_value = False
            self.assertEqual(receivers.move_pause('worker', self.thread, operation)['step'], 'source_drain')
            self.assertFalse(stop.is_set())
            self.assertIsNone(receivers.paused('worker'))
            event.return_value.wait.return_value = True
            self.assertEqual(receivers.move_pause('worker', self.thread, operation), {'state': 'paused'})
        self.assertTrue(stop.is_set())
        reopened = Receivers(self.connector, self.config)
        self.assertFalse(reopened.start(settings, 'worker', endpoint).is_set())
        self.connector.spawn.assert_not_called()
        restored = Mock()
        restored.is_alive.return_value = True
        self.connector.spawn.side_effect = OSError('fixture spawn refused')
        with patch.object(reopened, 'move_endpoint', return_value=(settings, endpoint)):
            with self.assertRaisesRegex(BridgeError, 'Another operation'):
                reopened.move_pause('worker', self.thread, str(uuid.uuid4()), resume=True)
            with self.assertRaisesRegex(OSError, 'fixture spawn refused'):
                reopened.move_pause('worker', self.thread, operation, resume=True)
            self.assertEqual(reopened.paused('worker')['state'], 'resuming')
            self.assertEqual(reopened.move_pause('worker', self.thread, operation)['step'], 'receiver_resume')
            self.connector.spawn.side_effect = None
            self.connector.spawn.return_value = restored
            with patch('csl_nats_machine.PROVISION_WAIT', 0):
                self.assertEqual(reopened.move_pause('worker', self.thread, operation, resume=True),
                                 {'state': 'busy', 'step': 'receiver_ready'})
            self.assertEqual(reopened.paused('worker')['state'], 'resuming')
            with patch.object(reopened.running['worker'].ready, 'wait', return_value=True):
                self.assertEqual(reopened.move_pause('worker', self.thread, operation, resume=True),
                                 {'state': 'busy', 'step': 'receiver_ready'})
            reopened.running['worker'].ready.set()
            self.assertEqual(reopened.move_pause('worker', self.thread, operation, resume=True),
                             {'state': 'resumed'})
        self.assertIsNone(reopened.paused('worker'))
        self.assertEqual(self.connector.spawn.call_count, 2)

    def test_watchdog_picks_up_restarts_and_retires_receivers(self):
        self.assertEqual(self.apply('onboard', 'codex'), {'state': 'ready', 'step': 'onboarded'})
        receivers = Receivers(self.connector, self.config)
        threads = []

        def spawn(*args):
            thread = Mock()
            thread.is_alive.return_value = True
            threads.append(thread)
            return thread

        self.connector.spawn.side_effect = spawn
        quiet = set()
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 1, 'a configured agent is started without a connector restart')
        first = receivers.running['worker']
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 1, 'a healthy receiver is left alone')
        threads[0].is_alive.return_value = False
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 2, 'an exited receiver is restarted')
        second = receivers.running['worker']
        self.assertIsNot(second, first)
        second.drain.beat -= 1000
        task = second.drain.task = Mock()
        receivers.supervise_once(quiet)
        task.get_loop.return_value.call_soon_threadsafe.assert_called_once_with(task.cancel)
        self.assertTrue(second.stop.is_set())
        self.assertEqual(len(threads), 2, 'no twin starts while the stuck thread is alive')
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 2)
        with self.assertRaisesRegex(BridgeError, 'still stopping'):
            receivers.stop('worker')
        threads[1].is_alive.return_value = False
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 3, 'a stuck receiver is replaced once its thread exits')
        self.assertEqual(receivers.retiring, {})
        with self.store.transaction() as db:
            db.execute("INSERT INTO nats_provisioning VALUES ('worker','onboard','{}')")
        threads[2].is_alive.return_value = False
        receivers.supervise_once(quiet)
        self.assertEqual(len(threads), 3, 'pending provisioning owns the receiver')
        with self.store.transaction() as db:
            db.execute('DELETE FROM nats_provisioning')
        threads[2].is_alive.return_value = True
        raw = read_private(self.config)
        raw['agents'].pop('worker')
        write_private(self.config, encode(raw))
        threads[2].is_alive.side_effect = [True, False]
        receivers.supervise_once(quiet)
        self.assertNotIn('worker', receivers.running, 'a removed agent is stopped')
        self.assertEqual(len(threads), 3)

    def test_move_commit_removes_only_the_exact_source_mapping(self):
        self.assertEqual(self.apply('onboard', 'codex'), {'state': 'ready', 'step': 'onboarded'})
        receivers = Receivers(self.connector, self.config)
        operation = str(uuid.uuid4())
        with self.store.transaction() as db:
            db.execute("INSERT INTO nats_move_pauses VALUES (?,?,?,'paused')",
                       ('worker', self.thread, operation))
        with patch('csl_agents.SENDER_ROUTES', self.routes):
            with self.assertRaisesRegex(BridgeError, 'not paused for this operation'):
                receivers.move_commit('worker', self.thread, str(uuid.uuid4()))
            self.assertEqual(read_private(self.routes)['senders'], {'worker': str(self.config)})
            self.assertEqual(receivers.move_commit('worker', self.thread, operation), {'state': 'finished'})
            self.assertEqual(receivers.move_commit('worker', self.thread, operation), {'state': 'finished'})
        self.assertEqual(read_private(self.config)['agents'], {})
        self.assertEqual(read_private(self.routes), {'senders': {}, 'nats_recipients': ['worker']})
        self.assertEqual(self.store.agents(), {})
        self.assertEqual(receivers.paused('worker')['state'], 'finished')

    def test_move_accepts_only_verified_idle_or_unloaded_codex_source(self):
        receivers = Receivers(self.connector, self.config)
        runtime = self.connector.ready.return_value
        with patch('csl_move_native.codex_source_may_be_open', return_value=False) as process:
            for status, expected in (('idle', True), ('active', False), ('notLoaded', True)):
                runtime.call.return_value = {'thread': {'id': self.thread, 'status': {'type': status}}}
                self.assertEqual(receivers.source_idle('worker', {'session': self.thread}, 'vi'), expected)
            process.assert_called_once_with(self.thread, None)
            process.return_value = True
            self.assertFalse(receivers.source_idle('worker', {'session': self.thread}, 'vi'))
            runtime.call.assert_called_with('thread/read', {'threadId': self.thread, 'includeTurns': False})

    def test_cross_host_source_guard_requires_exact_clean_pause(self):
        self.assertEqual(self.apply('onboard', 'codex')['state'], 'ready')
        receivers = Receivers(self.connector, self.config)
        self.machine.receivers = receivers
        ledger = Ledger(self.store, 'vi', 'worker', self.thread)
        operation = str(uuid.uuid4())
        request = {'action': 'rebind-source-check', 'name': 'worker', 'operation_id': operation}

        def check():
            return self.machine.apply(encode(request).encode())

        self.assertEqual(check()['step'], 'source_not_paused')
        handoff = str(uuid.uuid4())
        ledger.handoff(handoff, 'fixture', [handoff])
        native = str(uuid.uuid4())
        self.store.reserve('_nats', {'id': native, 'op': 'followup', 'target': 'worker'})
        self.store.operation(native, 'uncertain', {'state': 'uncertain', 'request_id': native})
        self.assertEqual(check(), {'state': 'busy', 'step': 'source_inflight', 'operation_id': operation,
                                   'blocking_ids': sorted([handoff, native]), 'blockers_truncated': False})
        self.assertIsNotNone(ledger.handoff(handoff, 'fixture'))
        ledger.clear_handoff(handoff)
        self.store.operation(native, 'delivered', {'state': 'delivered', 'request_id': native})
        with self.store.transaction() as db:
            db.execute("INSERT INTO nats_move_pauses VALUES (?,?,?,'paused')", ('worker', self.thread, operation))
        self.assertEqual(check(), {'state': 'ready', 'step': 'source_guard', 'operation_id': operation})
        request['operation_id'] = str(uuid.uuid4())
        self.assertEqual(check()['step'], 'source_not_paused')

    def test_codex_move_drains_only_after_native_delivery_is_settled(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.thread))
        ledger = Ledger(self.store, 'vi', 'worker', self.thread)
        message_id = str(uuid.uuid4())
        request = {'id': message_id, 'op': 'followup', 'target': 'worker'}
        self.store.reserve('_nats', request)
        self.assertFalse(drained(ledger, None))
        self.store.operation(message_id, 'pending', {
            'state': 'pending', 'request_id': message_id, 'reason': 'agent_not_loaded', 'activated': False,
        })
        self.assertTrue(drained(ledger, None))
        self.store.operation(message_id, 'uncertain', {'state': 'uncertain', 'request_id': message_id})
        self.assertFalse(drained(ledger, None))
        ledger.delivered(message_id, 'fixture', str(uuid.uuid4()))
        ledger.mark(message_id, 'broker_acked', 'fixture')
        self.assertFalse(drained(ledger, None))
        ledger.mark(message_id, 'acked', 'fixture')
        self.assertTrue(drained(ledger, None))

    def test_move_drain_requires_confirmed_ack_for_staged_claude_mail(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.thread))
        ledger = Ledger(self.store, 'vi', 'worker', self.thread)
        claude = ClaudeInbox(self.store, 'vi', 'worker', self.thread)
        message = str(uuid.uuid4())
        with self.store.transaction() as db:
            db.execute('''INSERT INTO nats_claude_inbox
                (tenant,agent,session,id,fingerprint,body,surfaced) VALUES (?,?,?,?,?,?,?)''',
                       (*claude.route, message, 'fixture', '', 1))
        self.assertFalse(drained(ledger, claude))
        digest = str(uuid.uuid4())
        ledger.delivered(digest, 'fixture', self.thread, [message])
        ledger.mark(digest, 'broker_acked', 'fixture')
        self.assertFalse(drained(ledger, claude))
        ledger.mark(digest, 'acked', 'fixture')
        self.assertTrue(drained(ledger, claude))
        with self.store.transaction() as db:
            db.execute('''INSERT INTO nats_claude_inbox
                (tenant,agent,session,id,fingerprint,body) VALUES (?,?,?,?,?,'')''',
                       (*claude.route, str(uuid.uuid4()), 'retired fixture'))
        self.assertTrue(drained(ledger, claude))

    def test_claude_move_guard_transfers_only_unshown_mail_and_rolls_back_exactly(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.thread))
        ledger = Ledger(self.store, 'vi', 'worker', self.thread)
        claude = ClaudeInbox(self.store, 'vi', 'worker', self.thread)
        message, operation = str(uuid.uuid4()), str(uuid.uuid4())
        envelope = {'id': message, 'kind': 'message', 'from': 'sender', 'to': 'worker',
                    'body': 'unsurfaced fixture'}
        body = message_text(envelope, self.config)
        fingerprint = delivery_fingerprint(envelope)
        with self.store.transaction() as db:
            db.execute('''INSERT INTO nats_claude_inbox
                (tenant,agent,session,id,fingerprint,body) VALUES (?,?,?,?,?,?)''',
                       (*claude.route, message, fingerprint, encode([body])))
        self.assertFalse(drained(ledger, claude))
        self.assertTrue(claude.move_guard(operation, pause=True))
        reopened = ClaudeInbox(self.store, 'vi', 'worker', self.thread)
        self.assertFalse(reopened.move_guard(str(uuid.uuid4()), pause=True))
        self.assertFalse(drained(ledger, reopened, carry_unsurfaced=True))
        self.assertIsNone(reopened.stage(envelope, fingerprint, config_path=self.config))
        self.assertTrue(drained(ledger, reopened, carry_unsurfaced=True))
        seen = []
        with patch('csl_bridge_claude_notify.wake') as wake:
            reopened.wake_waiting(self.profile)
            wake.assert_not_called()
        self.assertFalse(reopened.surface(str, seen.append, 10, event='PostToolUse'))
        self.assertEqual(seen, [])
        reopened.move_guard(str(uuid.uuid4()), pause=False)
        self.assertFalse(reopened.surface(str, seen.append, 10, event='PostToolUse'))
        reopened.move_guard(operation, pause=False)
        self.assertTrue(reopened.surface(str, seen.append, 10, event='PostToolUse'))
        self.assertEqual(seen, [body])
        self.assertFalse(drained(ledger, reopened, carry_unsurfaced=True))
        ledger.delivered(message, 'fixture', self.thread)
        ledger.mark(message, 'acked', 'fixture')
        self.assertTrue(drained(ledger, reopened, carry_unsurfaced=True))
        colliding = message[:8] + str(uuid.uuid4())[8:]
        with self.store.transaction() as db:
            db.execute('''INSERT INTO nats_claude_inbox
                (tenant,agent,session,id,fingerprint,body) VALUES (?,?,?,?,?,?)''',
                       (*claude.route, colliding, 'legacy partial digest', encode([body])))
        self.assertFalse(drained(ledger, reopened, carry_unsurfaced=True))

    def test_claude_move_drain_timeout_reopens_the_original_mailbox(self):
        mailbox = Store(self.root / 'move-mailbox', create=True)
        self.addCleanup(mailbox.close)
        with mailbox.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.thread))
        claude = ClaudeInbox(mailbox, 'vi', 'worker', self.thread)
        message, operation = str(uuid.uuid4()), str(uuid.uuid4())
        with mailbox.transaction() as db:
            db.execute('''INSERT INTO nats_claude_inbox
                (tenant,agent,session,id,fingerprint,body) VALUES (?,?,?,?,?,?)''',
                       (*claude.route, message, 'fixture', encode(['still queued'])))
        endpoint = {'session': self.thread, 'cli': 'claude', 'mailbox_home': mailbox.home,
                    'claude_config': self.profile}
        settings = {'tenant': 'vi', 'agents': {'worker': endpoint}}
        receivers = Receivers(self.connector, self.config)
        run = ReceiverRun(Event(), Mock(), self.thread, ReceiverDrain(), Event())
        receivers.running['worker'] = run
        output = []

        def timeout(_):
            self.assertTrue(run.drain.carry_claude)
            self.assertEqual(receivers.paused('worker')['state'], 'draining')
            self.assertFalse(claude.surface(str, output.append, 10, event='PostToolUse'))
            return False

        with (patch.object(receivers, 'move_endpoint', return_value=(settings, endpoint)),
              patch('csl_bridge_claude_notify.wake_incarnation', return_value=None),
              patch('csl_nats_machine.Event') as event):
            event.return_value.wait.side_effect = timeout
            self.assertEqual(receivers.move_pause('worker', self.thread, operation),
                             {'state': 'busy', 'step': 'source_drain'})
        self.assertIsNone(receivers.paused('worker'))
        self.assertIsNone(run.drain.request)
        self.assertFalse(run.stop.is_set())
        self.assertTrue(claude.surface(str, output.append, 10, event='PostToolUse'))
        self.assertEqual(output, ['still queued'])

    def test_second_name_for_codex_thread_is_rejected_before_mutation(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('other', self.thread))
        self.connector.agents['other'] = self.thread
        self.assertEqual(self.apply('onboard', 'codex'), {'state': 'failed', 'step': 'validate'})
        self.assertEqual(self.connector.agents, {'other': self.thread})
        self.assertEqual(read_private(self.config)['agents'], {})
        self.assertFalse((self.root / 'creds' / 'worker.creds').exists())
        self.receivers.stop.assert_not_called()
        self.receivers.start.assert_not_called()

    def test_pending_replay_failure_leaves_healthy_receiver_available(self):
        self.assertEqual(self.apply('onboard', 'codex')['state'], 'ready')
        endpoint = read_private(self.config)['agents']['worker']
        self.machine.save_change('offboard', 'worker', endpoint)
        Path(endpoint['credentials']).unlink()
        healthy_thread = str(uuid.uuid4())
        credentials = self.root / 'creds' / 'healthy.creds'
        write_private(credentials, 'fixture healthy credential')
        raw = read_private(self.config)
        raw['agents']['healthy'] = {'session': healthy_thread, 'credentials': str(credentials)}
        write_private(self.config, encode(raw))
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('healthy', healthy_thread))
        self.connector.agents['healthy'] = healthy_thread
        with (patch.dict(os.environ, {'CSL_NATS_MACHINE_CONFIG': str(self.metadata)}),
              patch.dict(sys.modules, {'nats': SimpleNamespace()}),
              patch('csl_nats_machine.Machine.sender', side_effect=OSError),
              patch('csl_nats_machine.Receivers.start') as receiver,
              self.assertLogs('csl_nats_machine', level='WARNING')):
            start(self.connector, self.config)
        self.assertEqual([call.args[1] for call in receiver.call_args_list], ['healthy'])
        self.assertEqual(self.connector.agents, {'healthy': healthy_thread})
        self.assertEqual(self.store.rows('SELECT name FROM nats_provisioning'), [{'name': 'worker'}])
        entrant_thread = str(uuid.uuid4())
        self.connector.attached_threads.add(entrant_thread)
        self.connector.ready.return_value.call.return_value = {
            'thread': {'id': entrant_thread, 'status': {'type': 'idle'}},
        }
        self.assertEqual(self.apply('onboard', 'codex', name='entrant', thread=entrant_thread),
                         {'state': 'ready', 'step': 'onboarded'})
        self.assertEqual(self.receivers.start.call_args.args[1], 'entrant')
        self.assertEqual(set(self.receivers.start.call_args.args[0]['agents']), {'entrant'})
        self.assertEqual(self.store.rows('SELECT name FROM nats_provisioning'), [{'name': 'worker'}])

    def test_bad_claude_binding_and_credentials_leave_healthy_receivers_available(self):
        global_claude = self.root / '.claude' / 'CLAUDE.md'
        write_private(global_claude, 'Personal instructions\n')
        raw = read_private(self.config)
        for name in ('claude-mismatch', 'claude-missing-key', 'claude-healthy'):
            session = str(uuid.uuid4())
            credentials = self.root / (name + '.creds')
            if name != 'claude-missing-key':
                write_private(credentials, 'synthetic credential')
            mailbox = Store(self.root / name, create=True)
            try:
                actual = str(uuid.uuid4()) if name == 'claude-mismatch' else session
                with mailbox.transaction() as db:
                    db.execute('INSERT INTO agents VALUES (?,?)', (name, actual))
            finally:
                mailbox.close()
            raw['agents'][name] = {'cli': 'claude', 'session': session,
                                   'credentials': str(credentials), 'mailbox_home': str(mailbox.home),
                                   'claude_config': str(self.profile)}
        credentials = self.root / 'codex-healthy.creds'
        write_private(credentials, 'synthetic credential')
        raw['agents']['codex-healthy'] = {'session': self.thread, 'credentials': str(credentials)}
        self.connector.agents['codex-healthy'] = self.thread
        write_private(self.config, encode(raw))

        with (patch.dict(os.environ, {'CSL_NATS_MACHINE_CONFIG': ''}),
              patch.dict(sys.modules, {'nats': SimpleNamespace()}),
              self.assertLogs('csl_nats', level='WARNING') as warnings):
            start(self.connector, self.config)
        self.assertEqual(set(self.connector.nats_receivers.running), {'claude-healthy', 'codex-healthy'})
        # Two receivers, machine renewal, and the receiver watchdog.
        self.assertEqual(self.connector.spawn.call_count, 4)
        self.connector.spawn.assert_called_with(self.connector.nats_receivers.supervise)
        self.assertIn('claude-missing-key', warnings.output[0])
        self.assertIn('claude-mismatch', warnings.output[1])
        self.assertEqual(read_private(self.config), raw)
        from csl_nats_hierarchy import has_instructions, instruction_path
        self.assertTrue(has_instructions(instruction_path().read_bytes()))
        self.assertEqual(global_claude.read_bytes(), b'Personal instructions\n')
        self.assertFalse((self.profile / 'CLAUDE.md').exists())

    def test_watchdog_replaces_receiver_stalled_during_network_flap(self):
        try:
            from nats.aio.client import Client as SDKClient
            from nats.js.errors import NotFoundError
        except ImportError:
            self.skipTest('nats-py SDK not installed')

        self.assertEqual(self.apply('onboard', 'codex')['state'], 'ready')
        self.connector.stop = Event()
        receivers = Receivers(self.connector, self.config)
        entered_close, release = Event(), Event()
        tasks = []
        self.addCleanup(release.set)

        def spawn(target, *args):
            thread = Thread(target=target, args=args, daemon=True)
            tasks.append(thread)
            thread.start()
            return thread

        self.connector.spawn.side_effect = spawn
        failed = SDKClient()
        failed._status = SDKClient.CONNECTED
        failed._flush_queue = asyncio.Queue()

        async def stall_tls_shutdown():
            entered_close.set()
            while not release.is_set():
                await asyncio.sleep(.01)

        failed._transport = SimpleNamespace(close=Mock(), wait_closed=stall_tls_shutdown)

        async def fetch(*args, **kwargs):
            await asyncio.Future()

        restored = SimpleNamespace(
            connection=SimpleNamespace(is_closed=False, close=AsyncMock()),
            broker='fixture', pull=AsyncMock(return_value=SimpleNamespace(fetch=fetch)),
        )
        broken = SimpleNamespace(connection=failed, pull=AsyncMock(side_effect=NotFoundError))
        quiet = set()
        with (patch.object(Client, 'connect_active', AsyncMock(side_effect=[broken, restored])),
              patch('csl_nats_renewal.renew_if_due', AsyncMock(return_value=False)),
              patch('csl_nats_hierarchy.HierarchySubscription.start', AsyncMock()),
              patch('csl_nats_hierarchy.HierarchySubscription.refresh', AsyncMock()),
              patch('csl_nats.CONNECTION_CLOSE_TIMEOUT', 30, create=True)):
            try:
                receivers.supervise_once(quiet)
                original = receivers.running['worker']
                self.assertTrue(entered_close.wait(2))
                original.drain.beat -= 1000
                receivers.supervise_once(quiet)
                original.thread.join(2)
                self.assertFalse(original.thread.is_alive(), 'retirement must interrupt a stalled TLS shutdown')
                receivers.supervise_once(quiet)
                replacement = receivers.running['worker']
                self.assertTrue(replacement.ready.wait(2))
                self.assertEqual(len(tasks), 2)
                self.assertIsNot(replacement, original)
                self.assertEqual(receivers.retiring, {})
                self.assertFalse(self.connector.stop.is_set())
            finally:
                release.set()
                self.connector.stop.set()
                if 'worker' in receivers.running:
                    receivers.abandon('worker')
                for thread in tasks:
                    thread.join(2)

    def test_claude_retirement_retries_cancellation_during_batched_pull(self):
        try:
            from nats.aio.client import Client as SDKClient
            from nats.aio.msg import Msg
            from nats.aio.subscription import Subscription
            from nats.js.client import JetStreamContext
            from nats.js.errors import NotFoundError
        except ImportError:
            self.skipTest('nats-py SDK not installed')

        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')
        self.connector.stop = Event()
        receivers = Receivers(self.connector, self.config)
        first_publish, second_publish = Event(), Event()
        threads = []

        def spawn(target, *args):
            thread = Thread(target=target, args=args, daemon=True)
            threads.append(thread)
            thread.start()
            return thread

        self.connector.spawn.side_effect = spawn
        failed = SDKClient()
        failed._status = SDKClient.CONNECTED
        failed._flush_queue = asyncio.Queue()
        failed._transport = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
        flap = SimpleNamespace(connection=failed, pull=AsyncMock(side_effect=NotFoundError))

        sdk = SDKClient()
        sdk._status = SDKClient.CONNECTED
        sdk._max_pending_size = 1
        sdk._flusher_task = Mock()
        sdk._flusher_task.done.return_value = False
        sub = Subscription(sdk, subject='fixture-inbox')
        pull = JetStreamContext.PullSubscription(sdk.jetstream(), sub, 'CSL_MSG', 'agent-worker', b'fixture-inbox')

        class StalledFlusher(asyncio.Queue):
            async def put(self, future):
                if not first_publish.is_set():
                    sub._pending_queue.put_nowait(Msg(sdk, headers={'Status': '404'}))
                    first_publish.set()
                else:
                    second_publish.set()
                await asyncio.Future()

        sdk._flush_queue = StalledFlusher(maxsize=1)
        sdk._flush_queue.put_nowait(None)
        sdk._transport = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
        blocked = SimpleNamespace(connection=sdk, broker='fixture', pull=AsyncMock(return_value=pull))

        async def healthy_fetch(*args, **kwargs):
            await asyncio.Future()

        restored = SimpleNamespace(connection=SimpleNamespace(is_closed=False, close=AsyncMock()),
                                   broker='fixture', pull=AsyncMock(return_value=SimpleNamespace(fetch=healthy_fetch)))
        quiet = set()
        with (patch.object(Client, 'connect_active', AsyncMock(side_effect=[flap, blocked, restored])),
              patch('csl_nats_renewal.renew_if_due', AsyncMock(return_value=False)),
              patch('csl_nats_hierarchy.HierarchySubscription.start', AsyncMock()),
              patch('csl_nats_hierarchy.HierarchySubscription.refresh', AsyncMock()),
              patch('csl_nats_turns.report', AsyncMock())):
            try:
                receivers.supervise_once(quiet)
                old = receivers.running['worker']
                self.assertTrue(first_publish.wait(8), 'expected network flap followed by a blocked batch fetch')
                old.drain.beat -= 1000
                receivers.supervise_once(quiet)
                self.assertTrue(second_publish.wait(2), 'SDK consumes the first cancel and starts a second publish')
                self.assertIs(receivers.retiring['worker'], old)
                self.assertEqual(len(threads), 1)
                receivers.supervise_once(quiet)
                old.thread.join(3)
                self.assertFalse(old.thread.is_alive(), 'retirement must finish after the SDK swallowed a cancel')
                receivers.supervise_once(quiet)
                replacement = receivers.running['worker']
                self.assertTrue(replacement.ready.wait(2))
                self.assertEqual(len(threads), 2)
                self.assertEqual(receivers.retiring, {})
                self.assertFalse(self.connector.stop.is_set())
            finally:
                self.connector.stop.set()
                for run in [*receivers.running.values(), *receivers.retiring.values()]:
                    run.stop.set()
                    if task := run.drain.task:
                        task.get_loop().call_soon_threadsafe(task.cancel)
                for thread in threads:
                    thread.join(2)

    def test_machine_stop_cancels_pending_progress_without_stopping_siblings(self):
        self.connector.stop = Event()
        stop, ready = Event(), Event()
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('worker', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'worker', self.thread)

        async def fetch(*args, **kwargs):
            self.assertTrue(ready.is_set())
            stop.set()
            return []

        connection = SimpleNamespace(close=AsyncMock(), is_closed=False)
        client = SimpleNamespace(connection=connection, broker='fixture',
                                 pull=AsyncMock(return_value=SimpleNamespace(fetch=fetch)))
        settings = {'tenant': 'vi', 'agents': {'worker': {'credentials': Path('/fixture/creds'),
                                                         'claude_config': self.profile}}}
        with (patch.dict(sys.modules, {'nats.errors': SimpleNamespace(Error=ConnectionError, TimeoutError=TimeoutError)}),
              patch.object(Client, 'connect_active', AsyncMock(return_value=client)),
              patch('csl_nats_renewal.renew_if_due', AsyncMock(return_value=False)),
              patch('csl_nats_hierarchy.HierarchySubscription.start', AsyncMock()),
              patch('csl_nats_hierarchy.HierarchySubscription.refresh', AsyncMock())):
            asyncio.run(asyncio.wait_for(
                receive_loop(self.connector, settings, 'worker', self.thread, self.config, inbox,
                             stop=stop, ready=ready), timeout=1))
        self.assertFalse(ready.is_set())
        self.assertFalse(self.connector.stop.is_set())
        connection.close.assert_awaited_once()

    def test_provision_broker_reconnect_and_callback_cancellation_preserve_one_writer(self):
        self.connector.stop = Event()
        subject = 'csl.vi.adapter.threadripper.provision'
        entered, release = Event(), Event()

        def apply(body):
            entered.set()
            if not release.wait(2):
                raise RuntimeError('fixture was not released')
            return {'state': 'ready', 'step': 'offboarded'}

        self.machine.apply = Mock(side_effect=apply)

        async def fixture():
            callbacks, closed, connections = {}, {}, {}
            first_east_retry, both_ready, terminal_east_retry = asyncio.Event(), asyncio.Event(), asyncio.Event()
            servers = ['tls://east:4222', 'tls://north:4222']
            east, north = servers

            async def connect(*, servers, closed_cb, **kwargs):
                server, = servers
                attempts = connections.setdefault(server, [])
                first_east_attempt = server == east and not attempts

                async def subscribe(subscription, cb):
                    self.assertEqual(subscription, subject)
                    callbacks[server] = cb

                async def flush(**kwargs):
                    if first_east_attempt:
                        raise ConnectionError('first flush failed')
                    if server == east:
                        first_east_retry.set()
                        if len(attempts) >= 3:
                            terminal_east_retry.set()
                    if first_east_retry.is_set() and north in callbacks:
                        both_ready.set()

                closed[server] = closed_cb
                connection = SimpleNamespace(subscribe=subscribe, flush=flush, close=AsyncMock())
                attempts.append(connection)
                return connection

            settings = {'tenant': 'vi', 'cafile': '/fixture/ca', 'servers': servers}

            def message():
                return SimpleNamespace(subject=subject, reply='_INBOX.csl.vi.csl-control.provision.fixture',
                                       data=b'{"action":"offboard","cli":"codex","name":"worker"}',
                                       respond=AsyncMock())

            with (patch.dict(sys.modules, {'nats': SimpleNamespace(connect=connect),
                                          'nats.errors': SimpleNamespace(Error=ConnectionError)}),
                  patch('csl_nats_machine.ssl.create_default_context'),
                  patch('csl_nats_machine.SUBSCRIBE_RETRY_DELAY', 0),
                  self.assertLogs('csl_nats_machine', level='WARNING')):
                task = asyncio.create_task(provision_loop(self.machine, settings))
                try:
                    await asyncio.wait_for(both_ready.wait(), timeout=1)
                    original = asyncio.create_task(callbacks[east](message()))
                    self.assertTrue(await asyncio.to_thread(entered.wait, 1))
                    original.cancel()
                    await asyncio.gather(original, return_exceptions=True)
                    reply = message()
                    await callbacks[north](reply)
                    result = json.loads(reply.respond.await_args.args[0])
                    self.assertEqual(result, {'state': 'failed', 'step': 'machine_busy'})
                    self.machine.apply.assert_called_once()
                    release.set()
                    await closed[east]()
                    await asyncio.wait_for(terminal_east_retry.wait(), timeout=1)
                finally:
                    release.set()
                    self.connector.stop.set()
                    await asyncio.wait_for(task, timeout=1)
                for attempts in connections.values():
                    for connection in attempts:
                        connection.close.assert_awaited_once()

        asyncio.run(fixture())

    def test_claude_hooks_are_session_scoped_and_offboard_preserves_other_hooks(self):
        settings = self.profile / 'settings.json'
        unrelated = {'hooks': {'Stop': [{'hooks': [{'type': 'command', 'command': 'existing-command'}]}]}}
        write_private(settings, encode(unrelated))
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')
        hook = read_private(settings)['hooks']['UserPromptSubmit'][0]['hooks'][0]['command']
        process = subprocess.run(shlex.split(hook), text=True, capture_output=True, check=True, input=json.dumps({
            'session_id': str(uuid.uuid4()), 'hook_event_name': 'UserPromptSubmit',
        }))
        self.assertEqual((process.stdout, process.stderr), ('', ''))
        mailbox = self.root / 'mailboxes' / 'worker'
        self.assertTrue(mailbox.is_dir())
        creds = Path(read_private(self.config)['agents']['worker']['credentials'])
        self.assertTrue(creds.is_file())
        outside = self.root / 'outside-mailbox'
        outside.mkdir()
        self.machine.remove_mailbox('worker', outside)
        self.assertTrue(outside.is_dir(), 'a mailbox outside the CSL mailbox directory is untouched')
        # A session the fork flow did not record is never stopped, even one running claude --resume <session>.
        fake = FakeProcesses(servers={'worker'}, processes={77: '500'})
        with fake.patches():
            self.assertEqual(self.apply('offboard', 'claude')['state'], 'ready')
        self.assertEqual((fake.signalled, fake.tmux_calls), ([], []))
        for event, groups in read_private(settings)['hooks'].items():
            self.assertEqual(groups, unrelated['hooks'].get(event, []))
        self.assertFalse(mailbox.exists(), 'offboard removes the CSL mailbox')
        self.assertFalse(creds.exists(), 'offboard removes the revoked CSL credential')
        self.assertEqual(self.apply('offboard', 'claude')['state'], 'ready')

    def test_install_issued_sets_up_a_laptop_claude_agent_without_the_connector(self):
        from csl_nats_machine import install_issued

        self.store.close()
        session = str(uuid.uuid4())
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            result = install_issued(self.metadata, self.config, 'laptop-worker', 'claude', session, 'fixture-jwt', 'fixture-seed')
        self.assertEqual(result, {'state': 'ready', 'step': 'onboarded'})
        endpoint = read_private(self.config)['agents']['laptop-worker']
        self.assertEqual((endpoint['session'], endpoint['claude_config']), (session, str(self.profile)))
        creds = Path(endpoint['credentials'])
        self.assertEqual(creds.stat().st_mode & 0o777, 0o600)
        self.assertTrue((self.root / 'mailboxes' / 'laptop-worker').is_dir())
        hooks = read_private(self.profile / 'settings.json')['hooks']
        self.assertTrue(all(any('laptop-worker' in handler['command'] for group in hooks[event] for handler in group['hooks'])
                            for event in ('SessionStart', 'UserPromptSubmit', 'PostToolUse', 'Stop')))
        self.assertEqual(read_private(self.routes)['senders']['laptop-worker'], str(self.config))
        import fcntl
        lock = os.open(str(self.config) + '.lock', os.O_RDWR)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(lock)
        self.assertEqual(install_issued(self.metadata, self.config, 'laptop-codex', 'codex', session, 'j', 's'),
                         {'state': 'failed', 'step': 'unsupported_cli'})
        with patch('csl_bridge_claude_notify.endpoint', return_value=None):
            failed = install_issued(self.metadata, self.config, 'laptop-other', 'claude', str(uuid.uuid4()), 'j', 's')
        self.assertEqual(failed['state'], 'failed')
        self.assertNotIn('laptop-other', read_private(self.config)['agents'])

    def test_install_issued_tightens_a_default_claude_settings_file(self):
        from csl_nats_machine import install_issued

        self.store.close()
        settings = self.profile / 'settings.json'
        self.profile.mkdir(exist_ok=True)
        self.profile.chmod(0o755)  # Claude creates ~/.claude 0755
        settings.write_text('{"theme": "dark"}')
        settings.chmod(0o644)  # what Claude itself writes
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            result = install_issued(self.metadata, self.config, 'laptop-worker', 'claude', str(uuid.uuid4()), 'j', 's')
        self.assertEqual(result, {'state': 'ready', 'step': 'onboarded'})
        self.assertEqual(settings.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.profile.stat().st_mode & 0o777, 0o755, 'the profile directory is left as it was')
        self.assertEqual(read_private(settings)['theme'], 'dark')
        settings.chmod(0o664)  # others may write: still refused
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            refused = install_issued(self.metadata, self.config, 'laptop-other', 'claude', str(uuid.uuid4()), 'j', 's')
        self.assertEqual(refused['state'], 'failed')

    def test_launcher_must_be_the_python_entry(self):
        from csl_nats_machine import check_launcher

        self.assertEqual(check_launcher(self.launcher), self.launcher)
        wrapper = self.root / 'csl-wrapper'
        wrapper.write_text('#!/bin/sh\nexec python3 /opt/csl/csl "$@"\n')
        with self.assertRaisesRegex(BridgeError, 'not a Python script'):
            check_launcher(wrapper)
        laptop = read_private(self.metadata)
        laptop['launcher'] = str(wrapper)
        write_private(self.metadata, encode(laptop))
        with self.assertRaisesRegex(BridgeError, 'not a Python script'):
            Machine(self.receivers, self.metadata)

    def test_install_issued_accepts_a_default_config_csl_directory(self):
        from csl_nats_machine import install_issued

        self.store.close()
        config_csl = self.root / 'config-csl'
        config_csl.mkdir(mode=0o755)
        config_csl.chmod(0o755)  # ~/.config/csl as usually created
        laptop = read_private(self.metadata)
        laptop['sender_routes'] = str(config_csl / 'sender-routes.json')
        write_private(self.metadata, encode(laptop))
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            result = install_issued(self.metadata, self.config, 'laptop-worker', 'claude', str(uuid.uuid4()), 'j', 's')
        self.assertEqual(result, {'state': 'ready', 'step': 'onboarded'})
        routes = config_csl / 'sender-routes.json'
        self.assertEqual(read_private(routes)['senders']['laptop-worker'], str(self.config))
        self.assertEqual(routes.stat().st_mode & 0o777, 0o600)
        self.assertEqual(config_csl.stat().st_mode & 0o777, 0o755)
        config_csl.chmod(0o775)  # others may write: refused, and the rollback still completes
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            refused = install_issued(self.metadata, self.config, 'laptop-other', 'claude', str(uuid.uuid4()), 'j', 's')
        self.assertEqual((refused['state'], refused['step'], refused['rolled_back']), ('failed', 'sender_routes', True))
        self.assertFalse((self.root / 'creds' / 'laptop-other.creds').exists())

    def test_discard_issued_stops_a_started_fork_session(self):
        from csl_nats_machine import discard_issued, install_issued

        self.store.close()
        session = str(uuid.uuid4())
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(install_issued(self.metadata, self.config, 'laptop-fork', 'claude', session, 'j', 's')['state'],
                             'ready')
        store = Store(self.root / 'bridge')
        with store.transaction() as db:
            db.execute('INSERT INTO nats_started_fork_sessions VALUES (?,?,?)', ('laptop-fork', session, '%7'))
        store.close()
        fake = FakeProcesses(servers={'laptop-fork'}, processes={4242: '1000'})
        with fake.patches(), self.assertLogs('csl_nats_machine', 'WARNING') as logged:
            self.assertEqual(discard_issued(self.metadata, self.config, 'laptop-fork'), [])
        self.assertEqual((fake.signalled, fake.tmux_calls), ([], []), 'the cleanup route stops nothing')
        self.assertIn('session left running: tmux -L laptop-fork (pane %7)', '\n'.join(logged.output))
        self.assertNotIn('laptop-fork', read_private(self.config)['agents'])

    def test_failed_issued_install_leaves_nothing_behind(self):
        from csl_nats_machine import install_issued

        self.store.close()
        laptop = read_private(self.metadata)
        laptop.pop('credentials')  # a laptop has no machine credentials
        write_private(self.metadata, encode(laptop))
        sender = Machine.sender

        def broken_sender(machine, name, enabled):
            if enabled:
                raise BridgeError('fixture: routes unwritable')
            return sender(machine, name, enabled)

        session = str(uuid.uuid4())
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'), \
                patch.object(Machine, 'sender', broken_sender):
            result = install_issued(self.metadata, self.config, 'laptop-worker', 'claude', session, 'j', 's')
        self.assertEqual((result['state'], result['step'], result['rolled_back']), ('failed', 'sender_routes', True))
        self.assertNotIn('laptop-worker', read_private(self.config)['agents'])
        self.assertFalse((self.root / 'creds' / 'laptop-worker.creds').exists())
        self.assertFalse((self.root / 'mailboxes' / 'laptop-worker').exists())
        hooks = read_private(self.profile / 'settings.json').get('hooks', {})
        self.assertFalse(any('laptop-worker' in handler['command']
                             for groups in hooks.values() for group in groups for handler in group['hooks']))
        store = Store(self.root / 'bridge')
        try:
            self.assertEqual(store.rows('SELECT name FROM nats_provisioning'), [])
        finally:
            store.close()

    def test_inspect_and_doctor_report_and_fix_safe_local_state(self):
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')
        thread = Mock()
        thread.is_alive.return_value = True
        self.connector.spawn.return_value = thread
        machine = Machine(Receivers(self.connector, self.config), self.metadata)
        settings = self.profile / 'settings.json'

        def ask(action, name='worker'):
            return machine.apply(encode({'action': action, 'name': name}).encode())

        with patch('csl_bridge_claude_notify.endpoint', return_value=None):
            reply = ask('inspect')
            self.assertEqual(reply['state'], 'ready')
            self.assertEqual(reply['inspect'], {'session': self.thread, 'cwd': None, 'process': 'absent',
                                                'adapter': 'stopped', 'hooks': 'ok', 'cross_session': None,
                                                'claude_config': str(self.profile)})
            self.assertEqual(ask('inspect', 'nobody')['inspect']['adapter'], 'not_configured')
            raw = read_private(settings)
            raw['hooks'].pop('Stop')
            write_private(settings, encode(raw))
            report = ask('doctor')['doctor']
        states = {finding['check']: finding['state'] for finding in report['findings']}
        self.assertEqual(states, {'adapter': 'fixed', 'hooks': 'fixed', 'session': 'needs_person',
                                  'cross_session': 'needs_person'})
        self.assertEqual(report['inspect']['hooks'], 'ok')
        self.assertEqual(report['inspect']['adapter'], 'connecting')
        self.assertNotIn('seed', encode(report))
        with self.assertRaises(Exception):
            machine.apply_request({'action': 'inspect', 'name': 'worker', 'extra': 1})

    def test_doctor_preserves_legacy_hooks_and_refuses_partial_or_mixed_routes(self):
        from csl_nats_machine import HOOK_EVENTS

        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')
        settings = self.profile / 'settings.json'
        issued = read_private(settings)['hooks']
        launcher = self.root / 'csl-live/nats-slice5-fixture/csl'
        wrapper = launcher.parent.parent / 'claude-hooks/worker-hook.py'
        write_private(wrapper, '# Existing private wrapper')
        self.machine.launcher = launcher
        legacy = {event: [{'hooks': [{'type': 'command',
                                     'command': shlex.join([sys.executable, str(wrapper), event])}]}]
                  for event in HOOK_EVENTS}
        cases = [
            (legacy, 'legacy', 'ok'),
            ({event: legacy[event] + issued[event] for event in HOOK_EVENTS}, 'mixed', 'needs_person'),
            ({event: legacy[event] for event in HOOK_EVENTS if event != 'Stop'}, 'legacy_incomplete', 'needs_person'),
        ]
        with (patch('csl_bridge_claude_notify.endpoint', return_value=None),
              patch.object(self.machine, 'adapter_state', return_value='ready')):
            for hooks, state, finding in cases:
                with self.subTest(state=state):
                    write_private(settings, encode({'hooks': hooks, 'unrelated': 'keep'}))
                    original = settings.read_bytes()
                    report = self.machine.doctor('worker')
                    self.assertEqual(report['inspect']['hooks'], state)
                    facts = {item['check']: item['state'] for item in report['findings']}
                    self.assertEqual(facts['hooks'], finding)
                    self.assertEqual(settings.read_bytes(), original)

    def test_claude_reonboard_preserves_legacy_hooks_and_refuses_conflicts_before_install(self):
        from csl_nats_machine import HOOK_EVENTS

        name = 'top-level'
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude', name=name)['state'], 'ready')
        settings = self.profile / 'settings.json'
        issued = read_private(settings)['hooks']
        launcher = self.root / 'csl-live/nats-slice5-fixture/csl'
        wrapper = launcher.parent.parent / 'claude-hooks' / f'{name}-hook.py'
        write_private(wrapper, '# Existing private wrapper')
        self.machine.launcher = launcher
        legacy = {event: [{'hooks': [{'type': 'command',
                                     'command': shlex.join([sys.executable, str(wrapper), event])}]}]
                  for event in HOOK_EVENTS}
        write_private(settings, encode({'hooks': legacy, 'unrelated': 'keep'}))
        original = settings.read_bytes()
        old_stat = settings.stat()
        credential = self.root / 'creds' / f'{name}.creds'
        with patch('csl_nats_machine.enrollment_credentials', return_value='replacement credential'):
            self.assertEqual(self.apply('onboard', 'claude', name=name), {'state': 'ready', 'step': 'onboarded'})
        self.assertEqual(credential.read_text(), 'replacement credential')
        self.assertEqual(settings.read_bytes(), original)
        self.assertEqual((settings.stat().st_ino, settings.stat().st_mtime_ns),
                         (old_stat.st_ino, old_stat.st_mtime_ns))
        config_before = self.config.read_bytes()
        self.receivers.stop.reset_mock()
        self.receivers.start.reset_mock()
        for hooks in ({event: legacy[event] + issued[event] for event in HOOK_EVENTS},
                      {event: legacy[event] for event in HOOK_EVENTS if event != 'Stop'}):
            write_private(settings, encode({'hooks': hooks, 'unrelated': 'keep'}))
            before = settings.read_bytes()
            self.assertEqual(self.apply('onboard', 'claude', name=name),
                             {'state': 'failed', 'step': 'claude_hook_preflight'})
            self.assertEqual(settings.read_bytes(), before)
        self.assertEqual(credential.read_text(), 'replacement credential')
        self.assertEqual(self.config.read_bytes(), config_before)
        self.receivers.stop.assert_not_called()
        self.receivers.start.assert_not_called()
        self.assertFalse(self.store.rows('SELECT * FROM nats_provisioning'))

    def test_fork_creates_a_new_native_session_for_codex_and_claude(self):
        self.assertEqual(self.apply('onboard', 'codex'), {'state': 'ready', 'step': 'onboarded'})
        forked = str(uuid.uuid4())
        runtime = self.connector.ready.return_value
        runtime.call.side_effect = lambda method, params, **_: (
            {'thread': {'id': forked}} if method == 'thread/fork'
            else {'thread': {'id': self.thread, 'status': {'type': 'idle'}}})
        reply = self.machine.apply(encode({'action': 'fork', 'name': 'worker', 'as': 'worker-fork'}).encode())
        self.assertEqual(reply, {'state': 'ready', 'step': 'forked', 'session': forked})
        runtime.call.assert_any_call('thread/fork', {'threadId': self.thread, 'sandbox': 'danger-full-access',
                                                     'approvalPolicy': 'never'}, timeout=10)
        self.assertEqual(self.machine.apply(encode({'action': 'fork', 'name': 'nobody', 'as': 'x'}).encode())['state'],
                         'failed')
        self.assertEqual(self.machine.apply(encode({'action': 'fork', 'name': 'worker', 'as': 'x', 'jwt': 'j'}).encode())['state'],
                         'failed')

        claude_session = str(uuid.uuid4())
        project = self.profile / 'projects' / '-work'
        project.mkdir(parents=True)
        self.profile.chmod(0o700)
        source = project / (claude_session + '.jsonl')
        records = [{'type': 'user', 'uuid': 'u1', 'parentUuid': None, 'sessionId': claude_session, 'cwd': '/work',
                    'message': {'role': 'user', 'content': 'hello'}},
                   {'type': 'assistant', 'uuid': 'a1', 'parentUuid': 'u1', 'sessionId': claude_session, 'cwd': '/work',
                    'message': {'role': 'assistant', 'content': [{'type': 'text', 'text': 'hi'}]}}]
        source.write_text(''.join(json.dumps(record) + '\n' for record in records))
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude', name='lead', thread=claude_session)['state'], 'ready')
        with patch.object(self.machine, 'start_claude', side_effect=BridgeError('no tmux')):
            failed = self.machine.apply(encode({'action': 'fork', 'name': 'lead', 'as': 'lead-fork'}).encode())
        self.assertEqual(failed, {'state': 'failed', 'step': 'fork_start'})
        self.assertEqual(sorted(path.name for path in project.iterdir()), [claude_session + '.jsonl'],
                         'a fork that could not start leaves no transcript')
        with patch.object(self.machine, 'start_claude') as start:
            reply = self.machine.apply(encode({'action': 'fork', 'name': 'lead', 'as': 'lead-fork'}).encode())
        self.assertEqual(reply['state'], 'ready')
        start.assert_called_once_with('lead-fork', self.profile, reply['session'], '/work')
        copy = project / (reply['session'] + '.jsonl')
        self.assertEqual(copy.stat().st_mode & 0o777, 0o600)
        copied = [json.loads(line) for line in copy.read_text().splitlines()]
        self.assertEqual({record['sessionId'] for record in copied}, {reply['session']})
        self.assertEqual({record['cwd'] for record in copied}, {'/work'})
        self.assertEqual(source.read_text(), ''.join(json.dumps(record) + '\n' for record in records))
        # The fork is onboarded before anyone opens it: no live process is needed.
        with patch('csl_bridge_claude_notify.endpoint', side_effect=BridgeError('not live')):
            self.assertEqual(self.apply('onboard', 'claude', name='lead-fork', thread=reply['session'])['state'], 'ready')
        self.assertEqual(read_private(self.config)['agents']['lead-fork']['claude_config'], str(self.profile))
        # A fork whose enrollment failed is discarded: session stopped, transcript removed.
        unrelated = subprocess.CompletedProcess([], 0, stdout='/usr/bin/vim notes.txt\n')
        with patch('subprocess.run', return_value=unrelated) as run:
            self.machine.discard_fork('lead-fork', str(uuid.uuid4()))
        self.assertFalse(any(call.args[0][-1] == 'kill-server' for call in run.call_args_list),
                         'a tmux server not running this fork is left alone')
        with self.store.transaction() as db:
            db.execute('INSERT INTO nats_started_fork_sessions VALUES (?,?,?)', ('lead-fork', reply['session'], '%7'))
        fake = FakeProcesses(servers={'lead-fork'}, processes={4242: '1000'})
        with fake.patches(), self.assertLogs('csl_nats_machine', 'WARNING') as logged:
            self.assertEqual(self.machine.apply(encode({'action': 'fork_discard', 'name': 'lead-fork',
                                                        'session': reply['session']}).encode())['state'], 'ready')
        self.assertEqual((fake.signalled, fake.tmux_calls), ([], []), 'discard stops nothing')
        self.assertIn('session left running: tmux -L lead-fork', '\n'.join(logged.output))
        self.assertTrue(copy.exists(), 'a running fork keeps its transcript')
        with fake.patches(), self.assertLogs('csl_nats_machine', 'WARNING'):
            self.assertEqual(self.machine.apply(encode({'action': 'fork_discard', 'name': 'lead-fork',
                                                        'session': reply['session']}).encode())['state'], 'ready')
        self.assertTrue(copy.exists(), 'a repeated discard still keeps the running fork transcript')
        self.assertIn(4242, fake.processes)
        self.assertEqual((fake.signalled, fake.tmux_calls), ([], []))
        unstarted = str(uuid.uuid4())
        orphan = project / (unstarted + '.jsonl')
        orphan.write_text('{}\n')
        with self.store.transaction() as db:
            db.execute('INSERT INTO nats_forked_profiles VALUES (?, ?)', (unstarted, str(self.profile)))
        self.machine.discard_fork('never-started', unstarted)
        self.assertFalse(orphan.exists(), 'a fork with no started session loses its transcript')
        self.assertTrue(source.exists())

    def test_offboard_reports_a_started_fork_and_never_stops_it(self):
        claude = str(self.launcher)  # any existing file stands in for the claude binary
        which = lambda tool: '/usr/bin/tmux' if tool == 'tmux' else claude
        session, fake = str(uuid.uuid4()), FakeProcesses()
        with patch('shutil.which', which), fake.patches():
            self.machine.start_claude('fork-a', self.root / '.claude', session, str(self.root))
        self.assertIn('-P', next(call for call in fake.tmux_calls if call[3] == 'new-session'))
        fake.tmux_calls.clear()
        with patch('shutil.which', which), fake.patches(), self.assertLogs('csl_nats_machine', 'WARNING') as logged:
            notice = self.machine.report_started_fork('fork-a', session)
        self.assertEqual(notice, 'session left running: tmux -L fork-a (pane %7); close it')
        self.assertIn(notice, '\n'.join(logged.output))
        self.assertEqual((fake.signalled, fake.tmux_calls), ([], []), 'no signal and no tmux command')
        self.assertIn(4242, fake.processes, 'the fork keeps running')
        with self.assertLogs('csl_nats_machine', 'WARNING'):
            self.assertEqual(self.machine.report_started_fork('fork-a', session), notice, 'still reported on a retry')
        self.assertIsNone(self.machine.report_started_fork('untracked', str(uuid.uuid4())))
        # The name is reused for a later fork: the earlier session keeps its protection.
        later = str(uuid.uuid4())
        with patch('shutil.which', which), FakeProcesses().patches():
            self.machine.start_claude('fork-a', self.root / '.claude', later, str(self.root))
        project = self.profile / 'projects' / '-reuse'
        project.mkdir(parents=True)
        earlier = project / (session + '.jsonl')
        earlier.write_text('{}\n')
        with self.store.transaction() as db:
            db.execute('INSERT INTO nats_forked_profiles VALUES (?, ?)', (session, str(self.profile)))
        with self.assertLogs('csl_nats_machine', 'WARNING'):
            self.machine.discard_fork('fork-a', session)
        self.assertTrue(earlier.exists(), 'a late discard of the earlier fork keeps its transcript after name reuse')
        with self.assertLogs('csl_nats_machine', 'WARNING') as logged:
            self.machine.report_started_fork('fork-a', later)
        self.assertIn('tmux -L fork-a', '\n'.join(logged.output))
        busy = FakeProcesses(servers={'fork-d'})
        with patch('shutil.which', which), busy.patches(), self.assertRaisesRegex(BridgeError, 'already exists'):
            self.machine.start_claude('fork-d', self.root / '.claude', str(uuid.uuid4()), str(self.root))
        self.assertFalse(any(call[3] == 'new-session' for call in busy.tmux_calls), 'nothing joins an existing server')

    def test_fork_local_then_install_issued_onboards_a_laptop_fork(self):
        from csl_nats_machine import fork_local, install_issued

        session = str(uuid.uuid4())
        project = self.profile / 'projects' / '-work'
        project.mkdir(parents=True)
        self.profile.chmod(0o700)
        (project / (session + '.jsonl')).write_text(json.dumps(
            {'type': 'user', 'uuid': 'u1', 'parentUuid': None, 'sessionId': session, 'cwd': '/work',
             'message': {'role': 'user', 'content': 'hello'}}) + '\n')
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude', name='lead', thread=session)['state'], 'ready')
        self.assertEqual(self.apply('onboard', 'codex')['state'], 'ready')
        self.store.close()
        with patch('csl_nats_machine.Machine.start_claude') as start:
            forked = fork_local(self.metadata, self.config, 'lead', 'lead-fork')
        start.assert_not_called()  # nothing is started on a laptop; the owner opens the fork
        self.assertEqual((forked['state'], forked['step']), ('ready', 'forked'))
        self.assertTrue((project / (forked['session'] + '.jsonl')).is_file())
        # A separate process installs the issued credential; the fork is not live yet.
        with patch('csl_bridge_claude_notify.endpoint', side_effect=BridgeError('not live')):
            self.assertEqual(install_issued(self.metadata, self.config, 'lead-fork', 'claude', forked['session'], 'j', 's'),
                             {'state': 'ready', 'step': 'onboarded'})
        self.assertEqual(read_private(self.config)['agents']['lead-fork']['claude_config'], str(self.profile))
        self.assertEqual(fork_local(self.metadata, self.config, 'worker', 'x'),
                         {'state': 'failed', 'step': 'unsupported_cli', 'session': None})
        self.assertEqual(fork_local(self.metadata, self.config, 'nobody', 'x')['state'], 'failed')

    def test_runtime_entry_has_no_session_and_no_receiver(self):
        from csl_nats import config, local_receivers

        creds = self.root / 'runtime.creds'
        creds.write_text('fixture')
        creds.chmod(0o600)
        raw = read_private(self.config)
        raw['agents']['uxv-runtime'] = {'cli': 'none', 'credentials': str(creds)}
        write_private(self.config, encode(raw))
        settings = config(self.config)
        self.assertEqual(settings['agents']['uxv-runtime']['cli'], 'none')
        self.assertNotIn('uxv-runtime', local_receivers(self.connector, settings))
        raw['agents']['uxv-runtime']['session'] = str(uuid.uuid4())
        write_private(self.config, encode(raw))
        with self.assertRaises(BridgeError):
            config(self.config)
        del raw['agents']['uxv-runtime']['session']
        write_private(self.config, encode(raw))
        # Installing a conversation agent next to it still works.
        with patch('csl_bridge_claude_notify.endpoint', return_value='1:100'):
            self.assertEqual(self.apply('onboard', 'claude')['state'], 'ready')

    def test_interrupted_change_recovers_on_connector_restart(self):
        with patch.object(self.machine, 'sender', side_effect=OSError):
            self.assertEqual(self.apply('onboard', 'codex'), {'state': 'failed', 'step': 'sender_routes'})
        self.assertEqual(self.store.agents(), {'worker': self.thread})
        self.assertEqual(read_private(self.config)['agents'], {})
        Machine(self.receivers, self.metadata).resume_pending()
        self.assertEqual(read_private(self.config)['agents']['worker']['session'], self.thread)
        self.assertEqual(self.store.rows('SELECT * FROM nats_provisioning'), [])
