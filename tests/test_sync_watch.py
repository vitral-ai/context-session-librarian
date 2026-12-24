"""Pass supervision, including an actual synthetic signal crash without a core."""
import argparse
from contextlib import redirect_stdout, redirect_stderr
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from csl_sync_state import State, SyncError, exclusive, private_json
from csl_sync_watch import LOCK_ENV, pass_lock, process_birth, run_pass, watch, watch_owner, watch_pid
from sync_support import Peer


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = State(self.root/'state'); self.addCleanup(self.state.close)
        self.peer = Peer(); self.addCleanup(self.peer.close)
        self.state.set('settings', {'enabled':True,'endpoint':self.peer.url,'client_id':'fixture'})
        private_json(self.state.root/'credentials.json', {'access_token':'fixture-access','refresh_token':'fixture-refresh',
                     'refresh_state':'ready','expires_at':time.time()+600})
        self.args = argparse.Namespace(sync_home=self.state.root,days=30,all=True,providers=['codex'],interval=60)
        self.hints = Mock(); self.hints.changed.return_value = False

    def test_watch_identity_requires_lock_and_matching_process_incarnation(self):
        if process_birth(os.getpid()) is None:
            self.skipTest('Exact native process identity unavailable')
        with exclusive(self.state.root), watch_owner(self.state):
            self.assertEqual(watch_pid(self.state), os.getpid())
            record = self.state.get('watch_owner')
            self.state.set('watch_owner', {**record, 'birth': ['prior-process']})
            self.assertIsNone(watch_pid(self.state))
            self.state.set('watch_owner', record)
        self.assertIsNone(self.state.get('watch_owner'))
        # Even an exact live PID must not be attributed without the state lock.
        self.state.set('watch_owner', record)
        self.assertIsNone(watch_pid(self.state))

    def test_dead_watch_and_unavailable_identity_are_not_attributed_to_busy_lock(self):
        child = subprocess.Popen([sys.executable, '-c', 'pass'])
        child.wait(timeout=5)
        with exclusive(self.state.root):
            self.state.set('watch_owner', {'pid': child.pid, 'birth': ['stale']})
            self.assertIsNone(watch_pid(self.state))
            self.state.set('watch_owner', {'pid': os.getpid(), 'birth': ['unavailable']})
            with patch('csl_sync_watch.process_birth', return_value=None):
                self.assertIsNone(watch_pid(self.state))

    def test_pass_does_not_replace_watch_identity_and_cleanup_precedes_unlock(self):
        def worker(*_):
            self.state.set('lock_action', 'run')  # What the pass interpreter writes.
            if process_birth(os.getpid()) is not None:
                self.assertEqual(watch_pid(self.state), os.getpid())
            raise KeyboardInterrupt()
        with patch('csl_sync_watch.run_pass', side_effect=worker), self.assertRaises(KeyboardInterrupt):
            watch(self.args, self.state, self.hints)
        with exclusive(self.state.root):
            self.assertIsNone(self.state.get('watch_owner'))

    def test_a_pass_that_gave_way_serves_the_request_and_goes_on_at_once(self):
        # T8 (cl-win): a pass gives way to a queued move request; the watcher
        # serves it and starts the next pass without waiting out the interval.
        passes, served = [], []
        def worker(*_):
            passes.append(time.monotonic())
            if len(passes) == 3:
                raise KeyboardInterrupt()
            return 0, '{"synced":0,"pending":0,"yielded":true}\n', '', 123
        with patch('csl_sync_watch.run_pass', side_effect=worker), \
                patch('csl_sync_mutation.serve', side_effect=lambda *a: served.append(1) or False), \
                self.assertRaises(KeyboardInterrupt):
            watch(self.args, self.state, self.hints)
        self.assertEqual(len(passes), 3)
        self.assertLess(passes[-1] - passes[0], 2, 'waited for the interval after a yield')
        self.assertGreaterEqual(len(served), 4)

    def test_real_signal_crash_restarts_in_fresh_child_and_keeps_installation_lock(self):
        original = subprocess.Popen
        pids = []
        def spawn(command, **kwargs):
            with self.assertRaises(SyncError):
                with exclusive(self.state.root): pass
            if not pids:
                command = [sys.executable,'-c','import resource,os,signal;resource.setrlimit(resource.RLIMIT_CORE,(0,0));os.kill(os.getpid(),signal.SIGSEGV)']
            process = original(command, **kwargs); pids.append(process.pid)
            return process
        out, err = io.StringIO(), io.StringIO()
        with patch.dict(os.environ,CODEX_HOME=str(self.root/'empty-codex')), \
             patch('csl_sync_watch.subprocess.Popen',side_effect=spawn), \
             patch('csl_sync_watch.time.sleep',side_effect=[None,KeyboardInterrupt]), \
             redirect_stdout(out),redirect_stderr(err),self.assertRaises(KeyboardInterrupt):
            watch(self.args,self.state,self.hints)
        self.assertEqual(len(set(pids)),2)
        event = json.loads(err.getvalue().splitlines()[0])
        self.assertEqual(event['state'],'pass_crashed');self.assertEqual(event['exit_code'],139)
        self.assertEqual(event['signal'],'SIGSEGV')
        self.assertIn('"synced":0',out.getvalue())
        with exclusive(self.state.root): pass  # Released after supervisor shutdown.

    def test_crash_backoff_is_bounded_and_stderr_text_is_not_reflected(self):
        delays = []
        def pause(value):
            delays.append(value)
            if sum(delays)==183: raise KeyboardInterrupt()
        out,err=io.StringIO(),io.StringIO()
        with patch('csl_sync_watch.run_pass',return_value=(-11,'','private transcript must not be echoed',123)), \
             patch('csl_sync_watch.time.sleep',side_effect=pause),redirect_stdout(out),redirect_stderr(err), \
             self.assertRaises(KeyboardInterrupt):
            watch(self.args,self.state,self.hints)
        self.assertEqual(delays,[1]*183)
        self.assertEqual([json.loads(v)['retry_in_seconds'] for v in err.getvalue().splitlines()],
                         [1,2,4,8,16,32,60,60])
        self.assertNotIn('private transcript',out.getvalue()+err.getvalue())

    def test_revoked_credentials_stop_without_replaying_old_token_forever(self):
        with patch('csl_sync_watch.run_pass',return_value=(2,'','{"error":"credential_revoked"}',123)), \
             patch('csl_sync_watch.time.sleep') as pause,redirect_stderr(io.StringIO()),self.assertRaises(SyncError) as failed:
            watch(self.args,self.state,self.hints)
        self.assertEqual(failed.exception.code,'credential_revoked');pause.assert_not_called()

    def test_watch_cli_returns_terminal_exit_after_one_failed_pass(self):
        from codex_sessions import main
        from csl_sync_watch import WATCH_TERMINAL_EXIT

        failure = '{"state":"stopped","error":"refresh_outcome_unknown","retryable":false}'
        with (patch('csl_sync_watch.run_pass', return_value=(2, '', failure, 123)) as run,
              # Keep subprocess timeout polling on the real shared time module.
              patch('csl_sync_watch.time', sleep=Mock(), monotonic=time.monotonic) as clock,
              redirect_stderr(io.StringIO()) as stderr,
              self.assertRaises(SystemExit) as exited):
            main(['sync', '--home', str(self.state.root), 'watch'])
        self.assertEqual(exited.exception.code, WATCH_TERMINAL_EXIT)
        run.assert_called_once()
        clock.sleep.assert_not_called()
        self.assertEqual(json.loads(stderr.getvalue()), {
            'state': 'stopped', 'error': 'refresh_outcome_unknown', 'retryable': False,
        })
        self.assertEqual(self.state.get('last_error'), 'refresh_outcome_unknown')

    def test_a_pending_renewal_is_retried_with_backoff_never_terminal(self):
        # R8-2: an outage during renewal keeps the watch alive; it never exits 78.
        from csl_sync_watch import pass_error
        pending = '{"state":"stopped","error":"refresh_pending","retryable":true}'
        self.assertEqual(pass_error(pending), ('refresh_pending', False))
        unknown = '{"state":"stopped","error":"refresh_outcome_unknown","retryable":false}'
        self.assertEqual(pass_error(unknown), ('refresh_outcome_unknown', True))

    def test_watch_terminal_notice_uses_one_approved_local_send(self):
        from codex_sessions import main
        from csl_sync_watch import WATCH_TERMINAL_EXIT

        failure = '{"state":"stopped","error":"refresh_outcome_unknown","retryable":false}'
        with (patch('csl_sync_watch.run_pass', return_value=(2, '', failure, 123)),
              patch('csl_version.build_version', return_value='fixture'),
              patch('csl_sync_watch.subprocess.run', return_value=subprocess.CompletedProcess([], 0)) as send,
              redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exited):
            main(['sync', '--home', str(self.state.root), 'watch',
                  '--notice-from', 'worker-fixture', '--notice-machine', 'threadripper',
                  '--notice-csl', '/fixture/csl'])
        self.assertEqual(exited.exception.code, WATCH_TERMINAL_EXIT)
        send.assert_called_once()
        self.assertEqual(send.call_args.args[0], [
            '/fixture/csl', 'send', '--again', '--from', 'worker-fixture', '--to', 'comms-orchestrator', '--text',
            'CSL collector on threadripper stopped (refresh_outcome_unknown); sign the collector in again.',
        ])

    def test_safe_retryable_error_keeps_the_existing_backoff(self):
        failure = '{"state":"stopped","error":"registry_unavailable","retryable":true}'
        with (patch('csl_sync_watch.run_pass', return_value=(2, '', failure, 123)) as run,
              patch('csl_sync_watch.time.sleep', side_effect=KeyboardInterrupt) as pause,
              redirect_stderr(io.StringIO()) as stderr,
              self.assertRaises(KeyboardInterrupt)):
            watch(self.args, self.state, self.hints)
        run.assert_called_once()
        pause.assert_called_once_with(1)
        self.assertEqual(json.loads(stderr.getvalue())['retry_in_seconds'], 1)

    def test_invalid_inherited_lock_descriptor_is_rejected(self):
        with patch.dict(os.environ,{LOCK_ENV:'999999'}),self.assertRaises(SyncError) as failed:
            with pass_lock(self.state.root): pass
        self.assertEqual(failed.exception.code,'invalid_pass_lock')

    def test_interrupted_supervisor_terminates_running_worker(self):
        original = subprocess.Popen
        child = original([sys.executable,'-c','import time;time.sleep(60)'],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        communicate = child.communicate
        first = [True]
        def interrupted(*args,**kwargs):
            if first[0]: first[0]=False; raise KeyboardInterrupt()
            return communicate(*args,**kwargs)
        with exclusive(self.state.root) as fd,patch('csl_sync_watch.subprocess.Popen',return_value=child), \
             patch.object(child,'communicate',side_effect=interrupted),self.assertRaises(KeyboardInterrupt):
            run_pass(self.args,fd)
        self.assertIsNotNone(child.poll())
