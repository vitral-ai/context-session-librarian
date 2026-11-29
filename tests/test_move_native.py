import os
import signal
import unittest
from unittest.mock import patch

from csl_move_native import SourceProcess, codex_resume_target, source_process, stop_source


SESSION = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'


class MoveNativeTests(unittest.TestCase):
    def test_codex_resume_identifies_the_session_positional(self):
        sid = SESSION.encode('ascii')
        command = [b'codex', b'resume']
        self.assertTrue(codex_resume_target(command + [
            b'--remote', b'unix:///tmp/app.sock', b'--dangerously-bypass-approvals-and-sandbox',
            b'-c', b'approval_policy=never', b'--config=sandbox_mode=danger-full-access', sid,
        ], SESSION))
        self.assertTrue(codex_resume_target(command + [b'--', sid, b'prompt'], SESSION))
        for argv in (
            [b'codex', b'exec', b'resume', sid],
            command + [b'--model', sid, b'other-session'],
            command + [b'other-session', sid],
            command + [b'--last', sid],
            command + [b'--unknown', sid],
            command + [sid, b'--last'],
        ):
            with self.subTest(argv=argv):
                self.assertFalse(codex_resume_target(argv, SESSION))

    def test_claude_source_uses_exact_native_incarnation(self):
        with patch('csl_move_native.wake_incarnation', return_value='123:456') as native:
            self.assertEqual(source_process('claude', SESSION, claude_config='/fixture'),
                             SourceProcess(123, '456'))
        native.assert_called_once_with(SESSION, '/fixture', missing_ok=True)

    def test_cold_claude_source_has_no_process_to_stop(self):
        with patch('csl_move_native.wake_incarnation', return_value=None):
            self.assertIsNone(source_process('claude', SESSION, claude_config='/fixture'))
        self.assertIsNone(stop_source('claude', SESSION, None))

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'requires Linux pidfds')
    def test_codex_signals_only_the_exact_session_and_start_time(self):
        for start, matching, stopped in (('456', True, True), ('789', True, False), ('456', False, False)):
            with (self.subTest(start=start, matching=matching),
                  patch('csl_move_native.os.pidfd_open', return_value=44) as open_pid,
                  patch('csl_move_native.os.close') as close_fd,
                  patch('csl_move_native.start_ticks', return_value=start),
                  patch('csl_move_native.codex_resumes', return_value=matching),
                  patch('csl_move_native.signal.pidfd_send_signal') as send):
                result = stop_source('codex', SESSION, SourceProcess(123, '456'))
                open_pid.assert_called_once_with(123)
                close_fd.assert_called_once_with(44)
                if stopped:
                    send.assert_called_once_with(44, signal.SIGTERM)
                    self.assertIsNone(result)
                else:
                    send.assert_not_called()
                    self.assertEqual(result, 'source still running: close it (PID 123)')

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'requires Linux pidfds')
    def test_claude_missing_native_socket_does_not_signal_live_pid(self):
        with (patch('csl_move_native.os.pidfd_open', return_value=44),
              patch('csl_move_native.os.close'),
              patch('csl_move_native.start_ticks', return_value='456'),
              patch('csl_move_native.wake_incarnation', side_effect=FileNotFoundError),
              patch('csl_move_native.signal.pidfd_send_signal') as send):
            self.assertEqual(stop_source('claude', SESSION, SourceProcess(123, '456')),
                             'source still running: close it (PID 123)')
            send.assert_not_called()
