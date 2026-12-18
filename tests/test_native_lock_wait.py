import os
import tempfile
import threading
import unittest
from pathlib import Path

from csl_sync_state import SyncError, exclusive, exclusive_wait


class NativeLockWaitTests(unittest.TestCase):
    """T76: a Resume step waits briefly for a short-held lock instead of
    failing as busy, and still fails once the bound passes."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(dir=os.environ.get('TMPDIR')))
        os.chmod(self.root, 0o700)

    def test_waits_for_a_brief_hold(self):
        held = exclusive(self.root, 'n.lock')
        held.__enter__()
        threading.Timer(0.3, lambda: held.__exit__(None, None, None)).start()
        with exclusive_wait(self.root, 'n.lock', 2):
            pass

    def test_no_wait_and_expired_wait_stay_busy(self):
        with exclusive(self.root, 'n.lock'):
            for wait in (0, 0.2):
                with self.assertRaises(SyncError) as raised:
                    with exclusive_wait(self.root, 'n.lock', wait):
                        pass
                self.assertEqual(raised.exception.code, 'collector_busy')

    def test_busy_raised_inside_the_body_is_not_retried(self):
        calls = []
        with self.assertRaises(SyncError):
            with exclusive_wait(self.root, 'n.lock', 2):
                calls.append(1)
                raise SyncError('collector_busy')
        self.assertEqual(calls, [1])


if __name__ == '__main__':
    unittest.main()
