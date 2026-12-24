"""Installation-lock contention at watcher startup, using disposable profiles."""
from contextlib import closing, ExitStack
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from csl_sync_auth import Tokens
from csl_sync_engine import Collector
from csl_sync_host_binding import bind
from csl_sync_state import State, SyncError, exclusive
import csl_sync_watch as supervisor
import csl_sync_state as locks


class WatchStartupTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = State(Path(tmp.name).resolve() / 'profile')
        self.addCleanup(self.state.close)
        self.args = SimpleNamespace(providers=['codex'])
        self.hints = Mock()
        self.hints.module.provider_home.return_value = self.state.root / 'empty'
        self.before = signal.getsignal(signal.SIGTERM)
        self.addCleanup(self.assert_signal_restored)

    def assert_signal_restored(self):
        self.assertEqual(signal.getsignal(signal.SIGTERM), self.before)

    def start(self):
        supervisor.watch(self.args, self.state, self.hints)

    def test_same_binding_registration_finishes_before_first_pass(self):
        identity = dict(account_id='a'*24, device_id=self.state.get('device_id'))
        binding = dict(host_id='host-'+'b'*16, environment_id='22222222-2222-4222-8222-222222222222')
        record = dict(identity, binding=binding)
        self.state.set('settings', dict(enabled=True, kind='local', endpoint='https://registry.invalid'))
        self.state.set('host_binding', record)
        self.state.set('selection_policy', dict(selection='new', configured_at='2026-01-01T00:00:00Z'))
        before = self.state.get('selection_policy')
        registering, release = threading.Event(), threading.Event()
        results = []

        def register():
            registering.set()
            if not release.wait(10):
                raise AssertionError('registration was never released')
            return dict(id=identity['device_id'], kind='local', environment=binding['environment_id'])

        def rebind():
            with closing(State(self.state.root)) as other:
                results.append(bind(other, dict(record, schema_version=1, expected_binding=binding)))

        def pause(seconds):
            self.assertGreater(seconds, 0)
            self.assertIsNone(self.state.get('watch_owner'))
            release.set()
            thread.join(10)
            self.assertFalse(thread.is_alive())

        def first_pass(*_):
            self.assertTrue(results[0]['published'])
            self.assertEqual(supervisor.watch_pid(self.state), os.getpid())
            with self.assertRaisesRegex(SyncError, 'collector_busy'), exclusive(self.state.root):
                self.fail('watcher lost the installation lock')
            raise KeyboardInterrupt()

        with patch('csl_sync.attest_installation', return_value=identity), \
                patch.object(Collector, 'register', side_effect=register), \
                patch.object(locks, 'time', sleep=pause, monotonic=time.monotonic), \
                patch.object(supervisor, 'run_pass', side_effect=first_pass) as run:
            thread = threading.Thread(target=rebind)
            thread.start()
            try:
                self.assertTrue(registering.wait(10))
                with self.assertRaises(KeyboardInterrupt):
                    self.start()
            finally:
                release.set()
                thread.join(10)
            run.assert_called_once()
        self.assertIsNone(self.state.get('watch_owner'))
        self.assertEqual(self.state.get('selection_policy'), before)
        self.assertEqual(self.state.get('host_binding'), record)
        self.assertEqual(self.state.get('device_id'), identity['device_id'])

    def test_prebind_refresh_finishes_before_first_token_read_only(self):
        root = self.state.root
        tokens = Tokens(root, {}, watch_startup=True)
        with ExitStack() as attestation:
            attestation.enter_context(exclusive(root, 'oauth.lock'))
            tokens._save(dict(refresh_state='inflight', access_token='old'))

            def finish(seconds):
                self.assertGreater(seconds, 0)
                tokens._save(dict(refresh_state='ready', access_token='updated', expires_at=time.time()+600))
                attestation.close()

            with patch.object(locks, 'time', sleep=Mock(side_effect=finish), monotonic=time.monotonic) as clock, \
                    patch.object(tokens, '_exchange') as exchange:
                self.assertEqual(tokens.access_token(), 'updated')
                with exclusive(root, 'oauth.lock'), self.assertRaisesRegex(SyncError, 'collector_busy'):
                    tokens.access_token()
                clock.sleep.assert_called_once()
                exchange.assert_not_called()

    def test_oauth_startup_deadline_and_errors_never_replay_auth(self):
        root = self.state.root
        with exclusive(root, 'oauth.lock'), patch.object(locks, 'time') as clock:
            clock.monotonic.side_effect = [0, 6.875, 7]
            with self.assertRaisesRegex(SyncError, 'collector_busy'):
                Tokens(root, {}, watch_startup=True).access_token()
            clock.sleep.assert_called_once_with(0.125)
        tokens = Tokens(root, dict(client_id='fixture'), watch_startup=True)
        tokens._save(dict(refresh_state='ready', refresh_token='fixture', expires_at=0))
        with patch.object(tokens, '_exchange', side_effect=SyncError('invalid_grant')) as exchange, \
                patch.object(locks, 'time') as clock:
            with self.assertRaisesRegex(SyncError, 'credential_revoked'):
                tokens.access_token()
            exchange.assert_called_once()
            clock.sleep.assert_not_called()
        with patch.object(locks, 'exclusive', side_effect=SyncError('unsafe_lock_file')) as lock:
            with self.assertRaisesRegex(SyncError, 'unsafe_lock_file'):
                Tokens(root, {}, watch_startup=True).access_token()
            lock.assert_called_once_with(root, 'oauth.lock')

    def test_only_first_worker_receives_startup_wait(self):
        def worker(args, fd, first):
            if not first:
                raise KeyboardInterrupt()
            return 1, '', '', 1

        with patch.object(supervisor, 'run_pass', side_effect=worker) as run, \
                patch.object(supervisor, 'time'), self.assertRaises(KeyboardInterrupt):
            self.start()
        self.assertEqual([call.args[2] for call in run.call_args_list], [True, False])

    def test_competing_verified_watcher_is_not_replaced(self):
        with exclusive(self.state.root), supervisor.watch_owner(self.state), \
                patch.object(locks, 'time') as clock, patch.object(supervisor, 'run_pass') as run:
            owner = self.state.get('watch_owner')
            self.assertTrue(owner['birth'])
            with self.assertRaisesRegex(SyncError, 'collector_busy'):
                self.start()
            self.assertEqual(self.state.get('watch_owner'), owner)
            clock.sleep.assert_not_called()
            run.assert_not_called()

    def test_deadline_and_cancellation_leave_no_owner(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel), exclusive(self.state.root), \
                    patch.object(locks, 'time') as clock, patch.object(supervisor, 'run_pass') as run:
                wait = supervisor.WATCH_LOCK_WAIT_SECONDS  # .63: was 30 s
                clock.monotonic.side_effect = [0, wait - 0.125, wait]
                if cancel:
                    clock.sleep.side_effect = KeyboardInterrupt
                with self.assertRaises(KeyboardInterrupt if cancel else SyncError) as stopped:
                    self.start()
                if not cancel:
                    self.assertEqual(stopped.exception.code, 'collector_busy')
                clock.sleep.assert_called_once_with(0.125)
                run.assert_not_called()
                self.assertIsNone(self.state.get('watch_owner'))

    def test_permanent_error_and_busy_after_admission_are_not_retried(self):
        with patch.object(locks, 'time') as clock:
            with patch.object(locks, 'exclusive', side_effect=SyncError('unsafe_lock_file')) as lock:
                with self.assertRaisesRegex(SyncError, 'unsafe_lock_file'):
                    self.start()
                lock.assert_called_once()
            with patch.object(supervisor, 'run_pass', side_effect=SyncError('collector_busy')) as run:
                with self.assertRaisesRegex(SyncError, 'collector_busy'):
                    self.start()
                run.assert_called_once()
            clock.sleep.assert_not_called()
        self.assertIsNone(self.state.get('watch_owner'))
