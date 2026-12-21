"""R9-9: on Windows the sign-in way out also starts the collector task again."""
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from csl_sync_state import State

ENDPOINT, DISCOVERY = 'https://example.test/registry', 'https://example.test/discovery'


class WindowsStartAfterSignInTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csl-start-after-sign-in-')
        self.home = Path(self.tmp.name) / 'state'
        self.state = State(self.home)
        self.state.set('settings', {'endpoint': ENDPOINT, 'discovery_url': DISCOVERY, 'client_id': 'collector',
                                    'enabled': False, 'device_code': True})

    def tearDown(self):
        self.state.close(); self.tmp.cleanup()

    def recovery(self, windows):
        import csl_sync
        with patch.object(csl_sync, 'WINDOWS', windows):
            return csl_sync.recovery_action(self.state, self.state.get('settings'), {'state': 'signed_out'})

    def test_windows_way_out_starts_the_service_and_others_are_unchanged(self):
        self.assertIn('--start-service', self.recovery(True)['argv'])
        self.assertIn('--start-service', self.recovery(True)['command'])
        self.assertNotIn('--start-service', self.recovery(False)['argv'])

    def test_the_way_out_parses(self):
        from codex_sessions import build_parser
        argv = self.recovery(True)['argv']
        args = build_parser().parse_args(argv[argv.index('sync'):])
        self.assertTrue(args.start_service)

    def test_start_runs_only_after_a_successful_windows_sign_in_with_the_flag(self):
        import csl_sync
        from codex_sessions import build_parser
        base = ['sync', '--home', str(self.home), 'sign-in', '--endpoint', ENDPOINT, '--discovery-url', DISCOVERY,
                '--client-id', 'collector']
        for windows, flag, fails, expected in ((True, True, False, 1), (False, True, False, 0),
                                               (True, False, False, 0), (True, True, True, 0)):
            args = build_parser().parse_args(base + (['--start-service'] if flag else []))
            def run(*_):
                if fails: raise SystemExit(2)
            with patch.object(csl_sync, 'WINDOWS', windows), patch.object(csl_sync, '_command', run), \
                    patch.object(csl_sync, 'start_windows_collector') as start:
                try:
                    csl_sync.command(args, None)
                except SystemExit:
                    pass
            self.assertEqual(start.call_count, expected, (windows, flag, fails))


if __name__ == '__main__':
    unittest.main()
