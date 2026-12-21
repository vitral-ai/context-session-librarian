"""R9-8: a collector removed from Devices stops cleanly and re-enrolls under a new ID."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_http import ERROR_CODES
from csl_sync_state import State, SyncError

ENDPOINT, DISCOVERY = 'https://example.test/registry', 'https://example.test/discovery'


class DeviceRemovedTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csl-device-removed-')
        self.home = Path(self.tmp.name) / 'state'
        self.state = State(self.home)
        self.state.set('settings', {'endpoint': ENDPOINT, 'discovery_url': DISCOVERY, 'client_id': 'collector',
                                    'enabled': True, 'device_code': True})
        self.old = self.state.get('device_id')

    def tearDown(self):
        self.state.close(); self.tmp.cleanup()

    def args(self, *extra):
        from codex_sessions import build_parser
        return build_parser().parse_args(['sync', '--home', str(self.home), *extra])

    def test_registry_code_is_kept_and_stops_the_watch(self):
        from csl_sync_watch import pass_error
        self.assertIn('device_removed', ERROR_CODES)
        stderr = json.dumps({'state': 'stopped', 'error': 'device_removed', 'retryable': False})
        self.assertEqual(pass_error(stderr), ('device_removed', True))

    def test_recovery_offers_one_new_installation_sign_in(self):
        from csl_sync import recovery_action, sign_in_state
        self.assertIsNone(recovery_action(self.state, self.state.get('settings'), {'state': 'ready'}))
        self.state.set('removed_device_id', self.old)
        for auth in ('ready', 'signed_out'):
            recovery = recovery_action(self.state, self.state.get('settings'), {'state': auth})
            self.assertEqual(recovery['reason'], 'device_removed')
            self.assertEqual(recovery['argv'][-1], '--new-installation')
            self.assertIn('sign-in', recovery['argv'])
            self.assertTrue(recovery['command'].endswith('--new-installation'))
        state = sign_in_state(self.home)
        self.assertEqual((state['recovery']['reason'], state['paired']), ('device_removed', False))
        # A later re-enrollment (different ID) is no longer removed.
        self.state.set('device_id', '11111111-1111-4111-8111-111111111111')
        self.assertIsNone(recovery_action(self.state, self.state.get('settings'), {'state': 'ready'}))

    def test_any_failing_command_marks_the_installation_removed(self):
        from csl_sync import command
        with patch('csl_sync.Tokens.status', return_value={'signed_in': True, 'state': 'ready'}), \
                patch('csl_sync_engine.Collector.register', side_effect=SyncError('device_removed', status=403)), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            command(self.args('register-device'), None)
        self.assertEqual(self.state.get('removed_device_id'), self.old)

    def sign_in(self, *extra, fail=False):
        from csl_sync import command
        seen = {}
        def flow(tokens, **options):
            seen['installation_id'] = options['device_id']
            options['validate']({'access_token': 'x'})
            if fail:
                raise SyncError('sign_in_timeout')
            return {'signed_in': True, 'state': 'ready'}
        def identity(state, settings, value, expected=None, *, tokens=None, device_id=None):
            seen['validated'] = device_id
            return {'account_id': 'a' * 24, 'device_id': device_id}
        with patch('csl_sync.discover', return_value={'token_endpoint': 'https://example.test/token',
                                                     'device_authorization_endpoint': 'https://example.test/device'}), \
                patch('csl_sync.Tokens.sign_in_device_code', autospec=True, side_effect=flow), \
                patch('csl_sync.sign_in_identity', side_effect=identity), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            args = self.args('sign-in', '--endpoint', ENDPOINT, '--discovery-url', DISCOVERY,
                             '--client-id', 'collector', '--device-code', *extra)
            if fail:
                with self.assertRaises(SystemExit):
                    from csl_sync import command as run
                    run(args, None)
            else:
                command(args, None)
        return seen

    def test_sign_in_of_a_removed_installation_enrolls_a_new_id(self):
        self.state.set('removed_device_id', self.old)
        seen = self.sign_in()
        new = self.state.get('device_id')
        self.assertNotEqual(new, self.old)
        self.assertEqual(seen, {'installation_id': new, 'validated': new})
        self.assertIsNone(self.state.get('removed_device_id'))
        self.assertFalse(self.state.get('registered'))

    def test_failed_new_installation_sign_in_keeps_the_way_out(self):
        self.state.set('removed_device_id', self.old)
        seen = self.sign_in(fail=True)
        self.assertNotEqual(seen['installation_id'], self.old)
        self.assertEqual((self.state.get('device_id'), self.state.get('removed_device_id')), (self.old, self.old))
        from csl_sync import recovery_action
        self.assertEqual(recovery_action(self.state, self.state.get('settings'), {'state': 'signed_out'})['reason'],
                         'device_removed')

    def test_new_installation_carries_local_writer_state_over(self):
        import os
        from unittest.mock import patch as env_patch
        from csl_sync_writer import profile_binding, read_fence, save_fence
        homes = Path(self.tmp.name) / 'providers'
        with env_patch.dict(os.environ, {'CODEX_HOME': str(homes / 'codex'), 'CLAUDE_CONFIG_DIR': str(homes / 'claude')}):
            old_binding = profile_binding(self.state)
            other_binding = dict(old_binding, profile='/elsewhere')
            writer = {'registry_id': 'ss_x', 'account_id': 'a' * 24, 'device_id': self.old, 'generation': 3,
                      'endpoint': ENDPOINT}
            cases = {'held': ('active', old_binding), 'moved': ('released', old_binding),
                     'moving': ('releasing', old_binding), 'other': ('active', other_binding)}
            for native, (status, binding) in cases.items():
                save_fence('codex', native, status, binding)
                self.state.save_session('codex', native, {'files': {}, 'view': {}, 'status': 'synced',
                                                          'writer': dict(writer, state=status)})
            self.state.set('host_binding', {'account_id': 'a' * 24, 'device_id': self.old, 'binding': None})
            self.state.set('removed_device_id', self.old)
            self.sign_in()
            new = self.state.get('device_id')
            new_binding = profile_binding(self.state)
            self.assertIsNone(self.state.get('host_binding'))
            self.assertIsNone(read_fence('codex', 'held'))
            self.assertNotIn('writer', self.state.session('codex', 'held'))
            self.assertEqual(read_fence('codex', 'moved')['binding'], new_binding)
            self.assertEqual(self.state.session('codex', 'moved')['writer']['device_id'], new)
            # Mid-move or another profile's fence: untouched, stays fenced.
            self.assertEqual(read_fence('codex', 'moving')['binding'], old_binding)
            self.assertEqual(self.state.session('codex', 'moving')['writer']['device_id'], self.old)
            self.assertEqual(read_fence('codex', 'other')['binding'], other_binding)

    def test_already_re_enrolled_profile_heals_at_watch_start(self):
        # A machine re-enrolled by an older CSL kept the old installation's state.
        import os
        from unittest.mock import patch as env_patch
        from csl_sync_writer import adopt_previous_installation, profile_binding, read_fence, save_fence
        homes = Path(self.tmp.name) / 'providers'
        with env_patch.dict(os.environ, {'CODEX_HOME': str(homes / 'codex'), 'CLAUDE_CONFIG_DIR': str(homes / 'claude')}):
            old_binding = profile_binding(self.state)
            save_fence('codex', 'held', 'active', old_binding)
            self.state.save_session('codex', 'held', {'files': {}, 'view': {}, 'status': 'error',
                'writer': {'device_id': self.old, 'endpoint': ENDPOINT, 'state': 'active', 'generation': 2}})
            self.state.save_session('codex', 'plain', {'files': {}, 'view': {}, 'status': 'synced'})
            self.state.set('host_binding', {'account_id': 'a' * 24, 'device_id': self.old, 'binding': None})
            self.state.set('device_id', '33333333-3333-4333-8333-333333333333')
            with patch('csl_sync_writer.native_lock') as lock:
                lock.return_value.__enter__.return_value = None
                lock.return_value.__exit__.return_value = False
                adopt_previous_installation(self.state)
                self.assertEqual(lock.call_count, 1)  # only the session that needed it
            self.assertIsNone(self.state.get('host_binding'))
            self.assertIsNone(read_fence('codex', 'held'))
            self.assertNotIn('writer', self.state.session('codex', 'held'))
            # A current-installation binding is kept.
            self.state.set('host_binding', {'account_id': 'a' * 24, 'device_id': self.state.get('device_id'), 'binding': None})
            adopt_previous_installation(self.state)
            self.assertIsNotNone(self.state.get('host_binding'))

    def test_removed_recovery_uses_the_device_code_on_a_browser_installation(self):
        # R9-8 (macOS): a browser-flow installation's recovery is run from a
        # terminal that cannot open a local browser; it uses the device code.
        from codex_sessions import build_parser
        from csl_sync import recovery_action
        settings = dict(self.state.get('settings'), device_code=False, manual_browser=True, callback_port=0)
        self.state.set('settings', settings)
        self.state.set('removed_device_id', self.old)
        action = recovery_action(self.state, settings, {'state': 'ok'})
        argv = action['argv']
        self.assertEqual(action['reason'], 'device_removed')
        self.assertIn('--device-code', argv)
        self.assertIn('--new-installation', argv)
        self.assertNotIn('--manual-browser', argv)
        self.assertNotIn('--callback-port', argv)
        self.assertIsNone(action['instructions'])
        start = argv.index('sync')
        parsed = build_parser().parse_args(argv[start:])
        self.assertTrue(parsed.device_code)
        # An ordinary sign-in keeps the installation's own flow.
        self.state.set('removed_device_id', None)
        self.state.set('last_error', 'sign_in_required')
        ordinary = recovery_action(self.state, settings, {'state': 'signed_out'})['argv']
        self.assertNotIn('--device-code', ordinary)
        self.assertIn('--manual-browser', ordinary)
        self.assertIn('--callback-port', ordinary)

    def test_explicit_flag_and_ordinary_sign_in(self):
        self.assertEqual(self.sign_in()['installation_id'], self.old)
        self.assertNotEqual(self.sign_in('--new-installation')['installation_id'], self.old)

    def test_watch_idles_without_restarting_until_re_enrolled(self):
        from csl_sync import command
        from csl_sync_watch import wait_while_removed
        calls, waits = [], []
        def fake_watch(args, state, hints):
            calls.append(state.get('device_id'))
            if len(calls) == 1:
                raise SyncError('device_removed')
        def fake_wait(state, removed):
            waits.append(removed(state))
            if removed(state):
                state.set('device_id', '22222222-2222-4222-8222-222222222222')  # re-enrolled meanwhile
        with patch('csl_sync.Tokens.status', return_value={'signed_in': True, 'state': 'ready'}), \
                patch('csl_sync_watch.watch', side_effect=fake_watch), \
                patch('csl_sync_watch.wait_while_removed', side_effect=fake_wait), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            command(self.args('watch'), None)
        self.assertEqual(waits, [False, True])
        self.assertEqual(calls, [self.old, '22222222-2222-4222-8222-222222222222'])
        # The wait itself polls quietly and announces the state once.
        sleeps, err = [], io.StringIO()
        flags = iter([True, True, False])
        with redirect_stderr(err):
            wait_while_removed(self.state, lambda _: next(flags), sleep=sleeps.append)
        self.assertEqual(sleeps, [30, 30])
        self.assertEqual(err.getvalue().count('device_removed'), 1)


if __name__ == '__main__':
    unittest.main()
