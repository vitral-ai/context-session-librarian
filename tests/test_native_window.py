import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from csl_bridge_claude_notify import NativeWindowError, endpoint
from csl_comms_status import diagnosis, verified_window
from csl_native_window import WindowReporter, window_departed, window_identity


class NativeWindowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = str(uuid4())

    def test_turn_owner_identity_distinguishes_pid_reuse_and_reboot(self):
        with TemporaryDirectory() as root:
            boot = Path(root) / 'boot_id'
            boot.write_text('original-boot\n')
            with (patch('csl_native_window.BOOT_ID', boot),
                  patch('csl_native_window.start_ticks', return_value='1') as ticks):
                owner = window_identity({'pid': 123, 'procStart': '1'})
                self.assertFalse(window_departed(owner))
                ticks.assert_called_once_with(123)
                ticks.return_value = '2'
                self.assertTrue(window_departed(owner))
                ticks.side_effect = FileNotFoundError
                self.assertTrue(window_departed(owner))
                ticks.reset_mock()
                boot.write_text('next-boot\n')
                self.assertTrue(window_departed(owner))
                ticks.assert_not_called()

    def test_endpoint_distinguishes_live_duplicates_from_stale_records_and_empty(self):
        with TemporaryDirectory() as root:
            sessions = Path(root) / 'sessions'
            sessions.mkdir()
            records = {123: '1', 124: '2'}
            for pid, ticks in records.items():
                (sessions / f'{pid}.json').write_text(json.dumps({
                    'pid': pid, 'sessionId': self.session, 'procStart': ticks, 'kind': 'interactive',
                }))
            with patch('csl_bridge_claude_notify.start_ticks', side_effect=records.get):
                with self.assertRaises(NativeWindowError) as error:
                    endpoint(root, self.session)
                self.assertEqual(error.exception.state, 'duplicate_session')
            with patch('csl_bridge_claude_notify.start_ticks', return_value='stale'):
                with self.assertRaises(NativeWindowError) as error:
                    endpoint(root, self.session)
                self.assertEqual(error.exception.state, 'no_live_window')
                self.assertIsNone(endpoint(root, self.session, missing_ok=True))

    async def test_report_dedupes_and_identifies_an_extra_pid_only_with_a_prior_window(self):
        async def confirm(operation, body, timeout):
            self.assertEqual((operation, timeout), ('ctl.native_window', 2))
            return dict(body, observed_at='2026-12-05T18:00:00Z')

        client = SimpleNamespace(broker='east', native_window_v1=True, request=AsyncMock(side_effect=confirm))
        recorder = WindowReporter('/fixture', self.session)
        old = {'pid': 123, 'procStart': '1'}
        new = {'pid': 124, 'procStart': '2'}
        with (patch('csl_native_window.live_session_records', return_value=[old]) as scan,
              patch('csl_native_window.window_locator', side_effect=lambda pid: {'pid': pid})):
            await recorder.report(client, False)
            scan.return_value = [old, new]
            await recorder.report(client, True)
            await recorder.report(client, True)
            scan.return_value = []
            await recorder.report(client, True)
            scan.return_value = [new]
            await recorder.report(client, True)
        states = [call.args[1] for call in client.request.await_args_list]
        self.assertEqual([entry['state'] for entry in states],
                         ['ready', 'duplicate_session', 'no_live_window', 'ready'])
        self.assertEqual(states[1]['close_pid'], 124)
        self.assertEqual(states[2]['windows'], [])
        self.assertTrue(all(entry['session'] == self.session for entry in states))

    def test_status_does_not_use_legacy_locator_for_a_different_binding(self):
        evidence = {'legacy': True, 'session': self.session, 'state': 'duplicate_session',
                    'observed_at': '2026-12-01T18:00:00Z',
                    'windows': [{'pid': 123, 'tty': '/dev/pts/4'}, {'pid': 124, 'tty': '/dev/pts/5'}],
                    'close_pid': 124}
        row = {'name': 'worker', 'cli': 'claude', 'sessions': [], 'legacy_native_window': evidence}
        self.assertIsNone(verified_window(row, 'duplicate_session', {}, {}))
        self.assertIsNone(verified_window(row, 'duplicate_session', {'session': str(uuid4())}, {}))
        picked = verified_window(row, 'duplicate_session', {'session': self.session}, {})
        self.assertEqual(picked, evidence)
        status = diagnosis(dict(row, verified_native_window=picked), {'step': 'duplicate_session'}, [])
        self.assertEqual(status[:2], ('failed', 'duplicate session'))
        self.assertIn('PID 124 (/dev/pts/5)', status[2])
        self.assertIn('Last observed at 2026-12-01T18:00:00+00:00', status[2])
        self.assertNotIn('Close the extra window at', status[2])
        self.assertEqual(diagnosis(row, {'step': 'no_live_window'}, [])[:2], ('failed', 'no live window'))
