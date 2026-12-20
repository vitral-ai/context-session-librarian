import argparse
from contextlib import redirect_stdout, redirect_stderr
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import csl_sync
from csl_sync import status_snapshot, command, configure_choice, collector_launcher, sign_in_retry_command
from csl_sync_state import State, SyncError, private_json
from csl_sync_state import exclusive
from csl_sync_watch import process_birth, watch_owner


class CLITests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='csl-sync-cli-');self.root=Path(self.tmp.name);self.home=self.root/'sync'
    def tearDown(self):self.tmp.cleanup()
    def cli(self,*args):
        env=dict(os.environ,HOME=str(self.root/'home'),CODEX_HOME=str(self.root/'codex'),CLAUDE_CONFIG_DIR=str(self.root/'claude'))
        return subprocess.run([sys.executable,str(Path(__file__).resolve().parents[1]/'codex_sessions.py'),'sync','--home',str(self.home),*args],env=env,capture_output=True,text=True,timeout=5)

    def test_unsigned_cli_cannot_sync_and_status_does_not_discover_private_sources(self):
        status=self.cli('status','--json');self.assertEqual(status.returncode,0)
        self.assertFalse(json.loads(status.stdout)['authentication']['signed_in'])
        run=self.cli('run');self.assertEqual(run.returncode,2);self.assertIn('sign_in_required',run.stderr)
        self.assertNotIn(str(self.root),run.stderr);self.assertFalse((self.root/'codex').exists())

    def test_policy_status_contract_is_local_and_default_is_short(self):
        result = self.cli('configure', '--selection', 'new')
        self.assertEqual(result.returncode, 0, result.stderr)
        policy = json.loads(result.stdout)['policy']
        status = json.loads(self.cli('status', '--json').stdout)
        self.assertEqual(status['schema_version'], 1)
        self.assertEqual(status['policy'], policy)
        self.assertFalse(status['paired'])
        self.assertFalse(status['collector']['running'])
        self.assertEqual(status['totals']['pending'], 0)
        self.assertIn('Collector stopped; not paired; policy new.', self.cli('status').stdout)

    def test_workload_schema_refusal_is_visible_in_short_and_json_status(self):
        state = State(self.home)
        state.set('last_error', 'workload_text_format_refused')
        state.close()
        result = self.cli('status')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Upload refused: unsupported workload transcript schema or version', result.stdout)
        result = self.cli('status', '--json')
        self.assertEqual(json.loads(result.stdout)['last_error'], 'workload_text_format_refused')

    def test_interactive_choices_and_cancel_preserve_local_optouts(self):
        state = State(self.home)
        self.addCleanup(state.close)
        state.select('claude', 'private-old', False)
        choices = [('new', ['']), ('all', ['3']),
                   ('folders', ['4', str(self.root / 'project'), '']),
                   ('last', ['2', '1'])]
        for expected, answers in choices:
            with self.subTest(expected=expected), patch('csl_sync.sys.stdin.isatty', return_value=True), patch('builtins.input', side_effect=answers), patch('csl_sync.Providers') as providers, redirect_stderr(io.StringIO()):
                providers.return_value.list_sessions.return_value = [dict(native_id='recent', updated_at='2026-11-26T10:00:00Z')]
                policy = configure_choice(state)
                self.assertEqual(policy['selection'], expected)
                self.assertFalse(state.selection('claude', 'private-old'))
                if expected == 'last': self.assertEqual(policy['limit'], 1)
                else: providers.assert_not_called()
        before = state.get('selection_policy')
        with patch('csl_sync.sys.stdin.isatty', return_value=True), patch('builtins.input', side_effect=['4', EOFError]), redirect_stderr(io.StringIO()), self.assertRaises(SyncError) as error:
            configure_choice(state)
        self.assertEqual(error.exception.code, 'selection_cancelled')
        self.assertEqual(state.get('selection_policy'), before)
        result = self.cli('configure')
        self.assertEqual(result.returncode, 2)
        self.assertIn('selection_required', result.stderr)
        self.assertEqual(state.get('selection_policy'), before)

    def test_status_recovery_is_actionable_without_changing_credentials(self):
        state = State(self.home)
        self.addCleanup(state.close)
        state.set('settings', dict(enabled=True, endpoint='https://registry.example.test/v1',
                  discovery_url='https://identity.example.test/discovery', client_id='collector',
                  scope='session_sync offline_access'))
        state.set('registered', True)
        credentials = self.home / 'credentials.json'
        private_json(credentials, dict(access_token='PRIVATE_ACCESS', refresh_token='PRIVATE_REFRESH',
                     refresh_state='inflight', expires_at=time.time()+600))
        before = credentials.read_bytes()
        result = self.cli('status', '--json')
        self.assertEqual(result.returncode, 0, result.stderr)
        status = json.loads(result.stdout)
        self.assertFalse(status['paired'])
        recovery = status['recovery']
        self.assertEqual(recovery['reason'], 'refresh_outcome_unknown')
        entry = str(Path(csl_sync.__file__).resolve().with_name('csl'))
        self.assertEqual(recovery['argv'][:7], [sys.executable, '-E', entry, 'sync', '--home', str(self.home), 'sign-in'])
        self.assertIn('https://registry.example.test/v1', recovery['argv'])
        human = self.cli('status')
        self.assertIn('Sign in again: ' + shlex.join([sys.executable, '-E', entry, 'sync', '--home']), human.stdout)
        self.assertEqual(credentials.read_bytes(), before)
        self.assertNotIn('PRIVATE_', result.stdout + result.stderr + human.stdout + human.stderr)

    def test_status_shows_a_released_conversation_as_moved(self):
        state = State(self.home)
        self.addCleanup(state.close)
        moved = '11111111-1111-4111-8111-111111111111'
        state.save_session('claude', moved, {'files': {}, 'status': 'error', 'last_error': 'writer_fenced',
                           'writer': {'state': 'released', 'moved_to': '22222222-2222-4222-8222-222222222222'}})
        state.save_session('claude', '33333333-3333-4333-8333-333333333333', {'files': {}, 'status': 'synced'})
        result = json.loads(self.cli('status', '--json').stdout)
        row = next(r for r in result['sessions'] if r['native_id'].startswith('11111111'))
        self.assertEqual((row['status'], row['last_error'], row['moved_to']),
                         ('moved', None, '22222222-2222-4222-8222-222222222222'))
        self.assertEqual((result['totals']['moved'], result['totals']['pending']), (1, 0))
        human = self.cli('status', '--verbose').stdout
        self.assertIn('1 moved to another machine', human)
        self.assertIn('moved to another machine (device 22222222)', human)
        self.assertNotIn('writer_fenced', human)

    def test_sign_in_state_is_lock_free_and_read_only(self):
        missing = self.cli('sign-in-state')
        self.assertEqual(missing.returncode, 0, missing.stderr)
        self.assertEqual(json.loads(missing.stdout), {'schema_version': 1, 'device_id': None, 'paired': False, 'recovery': None})
        self.assertFalse((self.home / 'state.sqlite').exists())
        state = State(self.home)
        self.addCleanup(state.close)
        state.set('settings', dict(enabled=True, endpoint='https://registry.example.test/v1',
                  discovery_url='https://identity.example.test/discovery', client_id='collector'))
        state.set('registered', True)
        private_json(self.home / 'credentials.json', dict(refresh_state='revoked'))
        before = (self.home / 'state.sqlite').read_bytes()
        # A running collector holds its lock; this check must neither wait nor report it busy.
        with exclusive(self.home), exclusive(self.home, 'oauth.lock'):
            result = self.cli('sign-in-state')
        self.assertEqual(result.returncode, 0, result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual((value['device_id'], value['paired']), (state.get('device_id'), False))
        self.assertEqual(value['recovery']['reason'], 'sign_in_required')
        self.assertIn('sign-in', value['recovery']['argv'])
        self.assertEqual((self.home / 'state.sqlite').read_bytes(), before)
        private_json(self.home / 'credentials.json', dict(access_token='PRIVATE_ACCESS', refresh_token='PRIVATE_REFRESH',
                     refresh_state='ready', expires_at=time.time() + 600))
        signed_in = json.loads(self.cli('sign-in-state').stdout)
        self.assertEqual((signed_in['paired'], signed_in['recovery']), (True, None))
        self.assertNotIn('PRIVATE_', result.stdout + result.stderr)
        # T111: a renewal that is running is not a lost one; only an old inflight asks for sign-in.
        for started, needs_sign_in in ((time.time(), False), (time.time() - 600, True)):
            private_json(self.home / 'credentials.json', dict(access_token='PRIVATE_ACCESS', refresh_token='PRIVATE_REFRESH',
                         refresh_state='inflight', refresh_started_at=started, expires_at=time.time() + 600))
            value = json.loads(self.cli('sign-in-state').stdout)
            self.assertEqual(value['recovery'] is not None, needs_sign_in, value)

    def test_launcher_names_runtime_unless_this_csl_is_on_path(self):
        entry = Path(csl_sync.__file__).resolve().with_name('csl')
        with patch('csl_sync.shutil.which', return_value=None):
            self.assertEqual(collector_launcher(), [sys.executable, '-E', str(entry)])
        with patch('csl_sync.shutil.which', return_value=str(entry)):
            self.assertEqual(collector_launcher(), ['csl'])
        with patch('csl_sync.shutil.which', return_value='/elsewhere/csl'):
            self.assertEqual(collector_launcher()[2], str(entry))
        with patch('csl_sync.shutil.which', return_value=None), \
                patch('csl_sync.sys.executable', r'C:\Users\A B\py\pythonw.exe'):
            launcher = collector_launcher()
        self.assertEqual(launcher[0], r'C:\Users\A B\py\python.exe')
        # PowerShell runs a quoted path only with the call operator.
        command = sign_in_retry_command([r'C:\Users\A B\py\python.exe', '-E', r"C:\it's\csl", 'sync'], windows=True)
        self.assertEqual(command, "& 'C:\\Users\\A B\\py\\python.exe' '-E' 'C:\\it''s\\csl' 'sync'")

    def test_status_error_does_not_replace_collector_diagnostic(self):
        state = State(self.home)
        self.addCleanup(state.close)
        state.set('last_error', 'registry_unavailable')
        private_json(self.home / 'credentials.json', ['malformed-credentials'])
        result = self.cli('status', '--follow')
        self.assertEqual(result.returncode, 2)
        self.assertEqual(state.get('last_error'), 'registry_unavailable')

    def test_recovery_retains_manual_browser_and_loopback_port(self):
        args = argparse.Namespace(sync_home=self.home, sync_action='sign-in',
            endpoint='http://127.0.0.1:1/v1', client_id='public-client',
            discovery_url='http://127.0.0.1:1/discovery', scope='session_sync offline_access',
            audience=None, refresh_replay_grace_seconds=0, label='Fixture', kind='local',
            environment_name=None, manual_browser=True, callback_port=8765)
        with patch('csl_sync.discover', return_value={'authorization_endpoint':'http://127.0.0.1:1/authorize','token_endpoint':'http://127.0.0.1:1/token'}), patch('csl_sync.Tokens.sign_in', return_value={'signed_in':True}), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            command(args, None)
        private_json(self.home / 'credentials.json', dict(access_token='PRIVATE_ACCESS', refresh_state='inflight'))
        result = json.loads(self.cli('status', '--json').stdout)
        argv = result['recovery']['argv']
        self.assertIn('--manual-browser', argv)
        self.assertEqual(argv[argv.index('--callback-port')+1], '8765')
        self.assertIsNone(result['recovery']['instructions'])

    def test_follow_refreshes_cached_state_without_releasing_watch_owner(self):
        state = State(self.home)
        self.addCleanup(state.close)
        args = argparse.Namespace(sync_home=self.home, sync_action='status', json=True, verbose=False, follow=True, interval=1)
        out, err = io.StringIO(), io.StringIO()
        updates = iter([True, False])
        def update(_):
            if next(updates): state.set('last_error', 'registry_unavailable')
            else: raise KeyboardInterrupt
        with exclusive(state.root), watch_owner(state), patch('csl_sync.time.sleep', side_effect=update):
            with redirect_stdout(out), redirect_stderr(err), self.assertRaises(SystemExit) as stopped:
                command(args, None)
            self.assertEqual(stopped.exception.code, 130)
            rows = [json.loads(line) for line in out.getvalue().splitlines()]
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[1]['last_error'], 'registry_unavailable')
            self.assertTrue(rows[0]['collector']['busy'])
            with self.assertRaises(SyncError):
                with exclusive(state.root): pass
            self.assertEqual(state.get('watch_owner')['pid'], os.getpid())

    def test_status_reports_actual_watch_supervisor_not_busy_operation(self):
        if process_birth(os.getpid()) is None:
            self.skipTest('Exact native process identity unavailable')
        state = State(self.home)
        self.addCleanup(state.close)
        with exclusive(state.root), watch_owner(state):
            state.set('lock_action', 'run')
            status = json.loads(self.cli('status', '--json').stdout)
            self.assertTrue(status['collector']['running'])
            self.assertEqual(status['collector']['watch_pid'], os.getpid())
            record = state.get('watch_owner')
            state.set('watch_owner', {**record, 'birth': ['stale-pid-incarnation']})
            self.assertNotIn('watch_pid', json.loads(self.cli('status', '--json').stdout)['collector'])
        self.assertNotIn('watch_pid', json.loads(self.cli('status', '--json').stdout)['collector'])

    def test_local_selection_and_sign_out_do_not_delete_remote_data(self):
        for action in ['include','exclude']:
            r=self.cli(action,'claude','fixture-session');self.assertEqual(r.returncode,0)
            self.assertFalse(json.loads(r.stdout)['remote_deleted'])
        s=State(self.home);s.set('settings',{'enabled':True});s.close()
        private_json(self.home/'credentials.json',{'access_token':'fixture-access','refresh_token':'fixture-refresh','refresh_state':'ready','expires_at':time.time()+600})
        r=self.cli('sign-out');self.assertEqual(r.returncode,0);self.assertFalse(json.loads(r.stdout)['remote_revocation'])
        self.assertNotIn('fixture-access',r.stdout+r.stderr);self.assertFalse(json.loads(self.cli('status','--json').stdout)['enabled'])

    def test_foreground_watch_survives_transient_outage_with_bounded_backoff(self):
        s=State(self.home);s.set('settings',{'enabled':True,'endpoint':'http://127.0.0.1:1','token_endpoint':'http://127.0.0.1:1/token','client_id':'fake'});s.close()
        private_json(self.home/'credentials.json',{'access_token':'fixture-access','refresh_token':'fixture-refresh','refresh_state':'ready','expires_at':time.time()+600})
        args=argparse.Namespace(sync_home=self.home,sync_action='watch',all=False,days=30,providers=None,interval=2)
        out,err=io.StringIO(),io.StringIO()
        with patch('csl_sync_cache.CachedProviders'),patch('csl_sync_watch.run_pass') as worker,patch('csl_sync_watch.time.sleep',side_effect=[None,KeyboardInterrupt]):
            worker.side_effect=[(2,'','{"error":"registry_unavailable"}',123),
                                (0,'{"pending":0,"synced":0,"sessions":[]}','',124)]
            with redirect_stdout(out),redirect_stderr(err),self.assertRaises(SystemExit) as stopped:command(args,None)
            self.assertEqual(stopped.exception.code,130);self.assertEqual(worker.call_count,2)
        self.assertIn('pass_failed',err.getvalue());self.assertNotIn('fixture-access',out.getvalue()+err.getvalue())

    def test_watch_retries_a_pass_that_found_the_lock_busy(self):
        # T99: on Windows a pass found the lock briefly busy during a move's
        # stage, reported collector_busy as stopped, and the watch exited 2.
        s=State(self.home);s.set('settings',{'enabled':True,'endpoint':'http://127.0.0.1:1','token_endpoint':'http://127.0.0.1:1/token','client_id':'fake'});s.close()
        private_json(self.home/'credentials.json',{'access_token':'fixture-access','refresh_token':'fixture-refresh','refresh_state':'ready','expires_at':time.time()+600})
        args=argparse.Namespace(sync_home=self.home,sync_action='watch',all=False,days=30,providers=None,interval=2)
        out,err=io.StringIO(),io.StringIO()
        with patch('csl_sync_cache.CachedProviders'),patch('csl_sync_watch.run_pass') as worker,patch('csl_sync_watch.time.sleep',side_effect=[None,KeyboardInterrupt]):
            worker.side_effect=[(2,'','{"state":"stopped","error":"collector_busy","retryable":false}',123),
                                (0,'{"pending":0,"synced":0,"sessions":[]}','',124)]
            with redirect_stdout(out),redirect_stderr(err),self.assertRaises(SystemExit) as stopped:command(args,None)
            self.assertEqual(stopped.exception.code,130);self.assertEqual(worker.call_count,2)
        self.assertIn('pass_failed',err.getvalue())

    def test_a_lock_that_stays_busy_shows_in_status(self):
        # A busy lock that never clears must not loop silently: after a few
        # failed passes in a row, status names it (and doctor reads it).
        s=State(self.home);s.set('settings',{'enabled':True,'endpoint':'http://127.0.0.1:1','token_endpoint':'http://127.0.0.1:1/token','client_id':'fake'});s.close()
        private_json(self.home/'credentials.json',{'access_token':'fixture-access','refresh_token':'fixture-refresh','refresh_state':'ready','expires_at':time.time()+600})
        args=argparse.Namespace(sync_home=self.home,sync_action='watch',all=False,days=30,providers=None,interval=2)
        busy=(2,'','{"state":"stopped","error":"collector_busy","retryable":false}',123)
        with patch('csl_sync_cache.CachedProviders'),patch('csl_sync_watch.run_pass',return_value=busy),patch('csl_sync_watch.time.sleep',side_effect=[None]*14+[KeyboardInterrupt]):
            with redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()),self.assertRaises(SystemExit):command(args,None)
        state=State(self.home)
        try: fault=status_snapshot(state)['collector'].get('watch_error')
        finally: state.close()
        self.assertEqual(fault['error'],'collector_busy');self.assertGreaterEqual(fault['repeats'],3)

    def test_watch_survives_a_file_error_between_passes(self):
        # A file renamed while the watch re-lists provider files after a pass
        # must not stop the service (T99): it records the error and retries.
        # Repeated in a row, status reports it; a clean round clears it.
        s=State(self.home);s.set('settings',{'enabled':True,'endpoint':'http://127.0.0.1:1','token_endpoint':'http://127.0.0.1:1/token','client_id':'fake'});s.close()
        private_json(self.home/'credentials.json',{'access_token':'fixture-access','refresh_token':'fixture-refresh','refresh_state':'ready','expires_at':time.time()+600})
        args=argparse.Namespace(sync_home=self.home,sync_action='watch',all=False,days=30,providers=None,interval=2)
        clean=(0,'{"pending":0,"synced":0,"sessions":[]}','',123)
        seen=[]
        def status_after_error(seconds):
            state=State(self.home)
            try: seen.append(status_snapshot(state)['collector'].get('watch_error'))
            finally: state.close()
            if len(seen)==4: raise KeyboardInterrupt
        out,err=io.StringIO(),io.StringIO()
        gone=FileNotFoundError(2,'No such file or directory',str(self.home/'secret-name.jsonl'))
        with patch('csl_sync_cache.CachedProviders') as cached,patch('csl_sync_watch.run_pass',return_value=clean) as worker,patch('csl_sync_watch.time.sleep',side_effect=status_after_error):
            cached.return_value.load_hints.side_effect=[gone,gone,gone,None]
            with redirect_stdout(out),redirect_stderr(err),self.assertRaises(SystemExit) as stopped:command(args,None)
            self.assertEqual(stopped.exception.code,130);self.assertEqual(worker.call_count,4)
        self.assertEqual([row and row['repeats'] for row in seen],[None,None,3,None])
        self.assertEqual(seen[2]['error'],'watch_filenotfounderror')
        self.assertEqual(seen[2]['message'],'No such file or directory errno=2')
        self.assertIn('"watch_filenotfounderror"',err.getvalue());self.assertNotIn('secret-name',err.getvalue())

    def test_sign_in_discloses_raw_privacy_before_enabling_without_starting_sync(self):
        args=argparse.Namespace(sync_home=self.home,sync_action='sign-in',endpoint='http://127.0.0.1:1/v1',
            client_id='public-client',discovery_url='http://127.0.0.1:1/discovery',scope='session_sync offline_access',
            audience=None,refresh_replay_grace_seconds=0,label='Fixture',kind='local',environment_name=None)
        out,err=io.StringIO(),io.StringIO()
        with patch('csl_sync.discover',return_value={'authorization_endpoint':'http://127.0.0.1:1/authorize','token_endpoint':'http://127.0.0.1:1/token'}),patch('csl_sync.Tokens.sign_in',return_value={'signed_in':True}),patch('csl_sync.Providers') as providers:
            with redirect_stdout(out),redirect_stderr(err):command(args,None)
            providers.assert_not_called()
        self.assertIn('including any secrets',err.getvalue());self.assertFalse(json.loads(out.getvalue())['sync_started'])

    def test_real_parser_signin_preserves_explicit_replay_limits(self):
        from codex_sessions import build_parser
        for index, (flag, advertised, expected) in enumerate([
                (None, 30, 30), (0, 30, 0), (10, 30, 10), (30, 10, 10),
                (None, None, 0), (10, None, 10)]):
            with self.subTest(flag=flag, advertised=advertised):
                home=self.root/str(index)
                argv=['sync','--home',str(home),'sign-in','--endpoint','https://registry.example.test/v1',
                      '--discovery-url','https://identity.example.test/discovery','--client-id','fixture']
                if flag is not None: argv+=['--refresh-replay-grace-seconds',str(flag)]
                args=build_parser().parse_args(argv)
                discovered={'authorization_endpoint':'https://identity.example.test/authorize',
                            'token_endpoint':'https://identity.example.test/token'}
                if advertised is not None: discovered['refresh_replay_grace_seconds']=advertised
                with patch('csl_sync.discover',return_value=discovered), patch('csl_sync.Tokens.sign_in',return_value={'signed_in':True}), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    command(args,None)
                state=State(home)
                try:
                    self.assertEqual(state.get('settings')['refresh_replay_grace_seconds'],expected)
                finally: state.close()

    def test_collector_browser_fallback_progress_and_exact_timeout_retry(self):
        import shlex
        for browser_result in (False, OSError('no desktop'), True):
            with self.subTest(browser=browser_result):
                args = argparse.Namespace(sync_home=self.home, sync_action='sign-in',
                    endpoint='http://127.0.0.1:1/v1', client_id='public client',
                    discovery_url='http://127.0.0.1:1/discovery', scope='session_sync offline_access',
                    audience='registry', refresh_replay_grace_seconds=0, label='Collector fixture',
                    kind='local', environment_name=None, manual_browser=False, callback_port=8765,
                    sign_in_timeout=42)
                out, err = io.StringIO(), io.StringIO()
                url = 'http://127.0.0.1/authorize?state=fixture'
                def flow(**options):
                    self.assertTrue(options['browser'](url))
                    options['progress'](41)
                    raise SyncError('sign_in_timeout')
                browser = dict(side_effect=browser_result) if isinstance(browser_result, Exception) else dict(return_value=browser_result)
                with patch('csl_sync.discover', return_value={'authorization_endpoint':'http://127.0.0.1:1/authorize', 'token_endpoint':'http://127.0.0.1:1/token'}), patch('csl_sync.Tokens.sign_in', side_effect=flow), patch('csl_sync.webbrowser.open', **browser) as opened, redirect_stdout(out), redirect_stderr(err):
                    with self.assertRaises(SystemExit) as exit:
                        command(args, None)
                self.assertEqual(exit.exception.code, 2)
                self.assertEqual(out.getvalue(), '')
                opened.assert_called_once_with(url)
                self.assertIn('COLLECTOR sign-in URL', err.getvalue())
                self.assertIn(url, err.getvalue())
                self.assertIn('no user code is required', err.getvalue())
                self.assertIn('41s remaining', err.getvalue())
                line = next(line for line in err.getvalue().splitlines() if line.startswith('sign_in_timeout:'))
                formatted = line.split('; run ', 1)[1].removesuffix(' to try again')
                if os.name == 'nt':
                    self.assertTrue(formatted.startswith("& '"))
                    retry = [part.replace("''", "'") for part in formatted[3:-1].split("' '")]
                else:
                    retry = shlex.split(formatted)
                self.assertEqual(retry[:3], [sys.executable, '-E', str(Path(__file__).resolve().parents[1]/'csl')])
                self.assertEqual(retry[3:7], ['sync', '--home', str(self.home), 'sign-in'])
                for flag, value in (('--client-id', 'public client'), ('--label', 'Collector fixture'), ('--callback-port', '8765'), ('--sign-in-timeout', '42')):
                    self.assertEqual(retry[retry.index(flag)+1], value)
                self.assertFalse((self.home/'credentials.json').exists())

    def test_powershell_retry_quotes_spaced_paths_and_apostrophes(self):
        from csl_sync import sign_in_retry_command
        argv = [r"C:\Program Files\Python\python.exe", '-E',
                r"C:\Owner's files\csl", 'sync', '--label', "Owner's collector"]
        self.assertEqual(sign_in_retry_command(argv, windows=True),
                         "& 'C:\\Program Files\\Python\\python.exe' '-E' "
                         "'C:\\Owner''s files\\csl' 'sync' '--label' 'Owner''s collector'")

    @unittest.skipUnless(os.name == 'nt', 'PowerShell execution requires Windows')
    def test_powershell_retry_executes_with_spaced_script_path(self):
        import shutil
        import subprocess
        from csl_sync import sign_in_retry_command
        shell = shutil.which('pwsh') or shutil.which('powershell')
        self.assertIsNotNone(shell)
        script = self.home / "Owner's spaced folder" / 'retry fixture.py'
        script.parent.mkdir(parents=True)
        script.write_text('import json, sys; print(json.dumps(sys.argv[1:]))', encoding='utf-8')
        argv = [sys.executable, '-E', str(script), '--label', "Owner's collector"]
        result = subprocess.run([shell, '-NoProfile', '-NonInteractive', '-Command',
                                 sign_in_retry_command(argv, windows=True)],
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), argv[3:])

    def test_slow_browser_launcher_does_not_block_approval_wait(self):
        import threading
        from csl_sync import launch_collector_browser
        entered, release = threading.Event(), threading.Event()
        def slow_open(url):
            entered.set()
            release.wait(5)
            return True
        with patch('csl_sync.webbrowser.open', side_effect=slow_open):
            worker = launch_collector_browser('https://example.test/authorize')
            try:
                self.assertTrue(entered.wait(1))
                self.assertTrue(worker.is_alive())
                self.assertTrue(worker.daemon)
                # Control has returned while the launcher is still blocked:
                # the caller can handle callbacks/progress and expire normally.
            finally:
                release.set()
                worker.join(1)

    def test_manual_browser_url_is_private_not_logged_and_removed_after_flow(self):
        args=argparse.Namespace(sync_home=self.home,sync_action='sign-in',endpoint='http://127.0.0.1:1/v1',
            client_id='public-client',discovery_url='http://127.0.0.1:1/discovery',scope='session_sync offline_access',
            audience=None,refresh_replay_grace_seconds=30,label='Fixture',kind='environment',environment_name='fixture',
            manual_browser=True,callback_port=8765)
        out,err=io.StringIO(),io.StringIO()
        def flow(**options):
            self.assertEqual(options['callback_port'],8765)
            options['browser']('http://127.0.0.1/authorize?state=PRIVATE_STATE_SENTINEL')
            file=self.home/'authorization.json';self.assertEqual(file.stat().st_mode & 0o777,0o600)
            self.assertIn('PRIVATE_STATE_SENTINEL',file.read_text());return {'signed_in':True}
        with patch('csl_sync.discover',return_value={'authorization_endpoint':'http://127.0.0.1:1/authorize','token_endpoint':'http://127.0.0.1:1/token'}),patch('csl_sync.Tokens.sign_in',side_effect=flow):
            with redirect_stdout(out),redirect_stderr(err):command(args,None)
        self.assertFalse((self.home/'authorization.json').exists())
        self.assertNotIn('PRIVATE_STATE_SENTINEL',out.getvalue()+err.getvalue());self.assertNotIn(str(self.home),out.getvalue()+err.getvalue())


if __name__=='__main__':unittest.main()
