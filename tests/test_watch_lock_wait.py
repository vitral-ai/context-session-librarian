""".63 Cold1217 (observed live): a watcher started while the stopped watcher's
pass still held collector.lock gave up after 30 s and nothing saved."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import csl_sync_state
import csl_sync_watch
from csl_sync_state import exclusive, startup_lock


class WatchLockWaitTests(unittest.TestCase):
    def test_a_watcher_waits_out_a_pass_that_outlived_its_watcher(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            holder = exclusive(root, 'collector.lock')
            holder.__enter__()
            clock = {'t': 0.0}

            def sleep(seconds):
                clock['t'] += seconds
                if clock['t'] >= 200 and holder is not None:  # the old pass ends after 3+ min
                    holder.__exit__(None, None, None)
                    sleep.done = True
            sleep.done = False
            with patch.object(csl_sync_state.time, 'monotonic', lambda: clock['t']), \
                    patch.object(csl_sync_state.time, 'sleep', sleep):
                with startup_lock(root, 'collector.lock', csl_sync_watch.WATCH_LOCK_WAIT_SECONDS,
                                  stop=lambda: False) as fd:
                    self.assertIsNotNone(fd)
            self.assertTrue(sleep.done)

    def test_a_second_watcher_still_stops_at_once(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with exclusive(root, 'collector.lock'):
                with self.assertRaises(csl_sync_state.SyncError):
                    with startup_lock(root, 'collector.lock', csl_sync_watch.WATCH_LOCK_WAIT_SECONDS,
                                      stop=lambda: True):
                        pass


if __name__ == '__main__':
    unittest.main()
