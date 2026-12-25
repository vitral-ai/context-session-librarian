import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import csl_sync_fs
from csl_sync_fs import PassActivity, RequestYield, WatcherGone, check_work, pass_activity
from csl_sync_watchdog import GONE_UNKNOWN_TICKS, NO_PROGRESS_SECONDS, STALL_FILE, WATCHER_GONE_GRACE, Watchdog


class Clock:
    def __init__(self): self.now = 1000.0
    def __call__(self): return self.now


class WatchdogTest(unittest.TestCase):
    """.63 (coordinator, after a Cold1217 pass sat 16 min idle holding the
    collector lock): a pass ends when its watcher is gone or it makes no
    progress for 10 min, never while it progresses."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__('shutil').rmtree(self.root, ignore_errors=True))
        self.clock = Clock()
        self.activity = PassActivity(clock=self.clock)
        self.exits = []
        self.err = io.StringIO()
        self.alive = True
        self.dog = Watchdog(self.root, self.activity, {'pid': 4242, 'birth': ['x', 1]},
                            birth=lambda pid: ['x', 1] if self.alive else None,
                            clock=self.clock, exit=self.exits.append, err=self.err)
        pass_activity(self.activity)
        self.addCleanup(pass_activity, None)

    def test_a_dead_watcher_stops_the_pass_at_its_next_safe_point(self):
        self.assertFalse(self.dog.tick())
        self.alive = False
        for _ in range(GONE_UNKNOWN_TICKS):
            self.assertFalse(self.dog.tick())
        self.assertTrue(self.activity.stop)
        with self.assertRaises(WatcherGone) as caught:
            check_work(1024)
        # The pass yields as for a queued request: the next pass goes on there.
        self.assertIsInstance(caught.exception, RequestYield)
        self.assertEqual(self.exits, [])

    def test_a_dead_watcher_ends_a_pass_that_reaches_no_safe_point(self):
        self.alive = False
        for _ in range(GONE_UNKNOWN_TICKS):
            self.dog.tick()
        self.clock.now += WATCHER_GONE_GRACE - 1
        self.assertFalse(self.dog.tick())
        self.clock.now += 1
        self.assertTrue(self.dog.tick())
        self.assertEqual(self.exits, [75])
        self.assertEqual(json.loads(self.err.getvalue())['error'], 'watcher_gone')

    def test_a_slow_upload_that_moves_is_never_cut(self):
        for _ in range(30):  # 30 minutes, a slice sent every minute
            self.clock.now += 60
            csl_sync_fs.mark_activity('upload')
            self.assertFalse(self.dog.tick())
        self.assertEqual(self.exits, [])

    def test_a_stuck_pass_ends_with_one_line_naming_its_last_step(self):
        check_work(4096)  # a byte read
        self.clock.now += NO_PROGRESS_SECONDS - 1
        self.assertFalse(self.dog.tick())
        self.clock.now += 1
        self.assertTrue(self.dog.tick())
        self.assertEqual(self.exits, [75])
        line = json.loads(self.err.getvalue())
        self.assertEqual((line['error'], line['last_step'], line['retryable']), ('pass_stalled', 'read', True))
        self.assertEqual(json.loads((self.root / STALL_FILE).read_text())['error'], 'pass_stalled')

    def test_stored_parts_and_finished_conversations_are_progress(self):
        for step in ('part stored', 'conversation finished'):
            self.clock.now += NO_PROGRESS_SECONDS - 1
            csl_sync_fs.note_progress(step)
            self.assertFalse(self.dog.tick())
            self.assertEqual(self.activity.step, step)

    def test_a_failed_watcher_check_never_stops_a_pass(self):
        def broken(pid): raise OSError('no access')
        self.dog.birth = broken
        self.dog.tick()
        self.assertFalse(self.activity.stop)
        # cl-verify: process_birth answers None for a failed check too.
        answers = iter([['x', 1]] + [None] * (GONE_UNKNOWN_TICKS - 1) + [['x', 1]] + [None] * (GONE_UNKNOWN_TICKS - 1))
        self.dog.birth = lambda pid: next(answers)
        for _ in range(2 * GONE_UNKNOWN_TICKS):
            self.dog.tick()
        self.assertFalse(self.activity.stop)

    def test_a_new_process_on_the_watchers_pid_means_it_is_gone(self):
        self.dog.birth = lambda pid: ['x', 2]
        self.dog.tick()
        self.assertTrue(self.activity.stop)


if __name__ == '__main__':
    unittest.main()
