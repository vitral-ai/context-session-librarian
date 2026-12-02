"""Native Darwin ABI and cross-process watcher ownership, using private fixtures."""
import json
from contextlib import closing
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from csl_sync_state import State, exclusive
from csl_sync_watch import process_birth, watch_pid


@unittest.skipUnless(sys.platform == 'darwin', 'Requires native Darwin libproc and locks')
class DarwinWatchTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='csl-darwin-watch-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = State(self.root / 'profile')
        self.addCleanup(self.state.close)

    def test_birth_matches_native_sdk_start_time_and_boot_session(self):
        # Independent C SDK layout catches ctypes ABI/offset mistakes on the runner.
        source = self.root / 'birth.c'
        source.write_text('''#include <libproc.h>
#include <sys/proc_info.h>
#include <stdio.h>
#include <stdlib.h>
int main(int argc, char **argv) {
    struct proc_bsdinfo info;
    if (argc != 2 || proc_pidinfo(atoi(argv[1]), PROC_PIDTBSDINFO, 0,
                                &info, sizeof(info)) != sizeof(info)) return 1;
    printf("%llu %llu\\n", info.pbi_start_tvsec, info.pbi_start_tvusec);
    return 0;
}
''')
        binary = self.root / 'birth'
        subprocess.run(['cc', str(source), '-o', str(binary)], check=True, capture_output=True, timeout=30)
        exact = subprocess.check_output([str(binary), str(os.getpid())], text=True, timeout=5)
        birth = process_birth(os.getpid())
        self.assertIsNotNone(birth, 'Native process identity must be available, not skipped')
        self.assertEqual(birth[0], 'darwin')
        self.assertEqual(birth[2:], list(map(int, exact.split())))
        boot = subprocess.check_output(['/usr/sbin/sysctl', '-n', 'kern.bootsessionuuid'], text=True, timeout=5)
        self.assertEqual(birth[1], boot.strip().lower())
        self.assertEqual(process_birth(os.getpid()), birth)

    def test_cross_process_owner_requires_full_birth_and_current_private_lock(self):
        program = '''import sys
from pathlib import Path
from csl_sync_state import State, exclusive
from csl_sync_watch import watch_owner
state = State(Path(sys.argv[1]))
with exclusive(state.root), watch_owner(state):
    print('locked', flush=True)
    sys.stdin.readline()
print('unlocked', flush=True)
sys.stdin.readline()
state.close()
'''
        child = subprocess.Popen([sys.executable, '-c', program, str(self.state.root)],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 text=True)
        def cleanup():
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)
        self.addCleanup(cleanup)
        self.assertEqual(child.stdout.readline().strip(), 'locked')
        record = self.state.get('watch_owner')
        self.assertEqual(record['birth'], process_birth(child.pid))
        self.assertEqual(watch_pid(self.state), child.pid)
        for index in (1, 2, 3):
            wrong = json.loads(json.dumps(record))
            wrong['birth'][index] = ('00000000-0000-0000-0000-000000000000' if index == 1
                                     else wrong['birth'][index] + 1)
            self.state.set('watch_owner', wrong)
            self.assertIsNone(watch_pid(self.state), 'Boot, seconds and microseconds must all match')
        self.state.set('watch_owner', record)
        self.assertEqual(watch_pid(self.state), child.pid)
        child.stdin.write('\n'); child.stdin.flush()
        self.assertEqual(child.stdout.readline().strip(), 'unlocked')
        self.assertIsNone(self.state.get('watch_owner'))
        self.state.set('watch_owner', record)
        self.assertIsNotNone(process_birth(child.pid))  # Same live process, now without lock.
        self.assertIsNone(watch_pid(self.state))
        child.stdin.write('\n'); child.stdin.flush()
        child.wait(timeout=5)
        with exclusive(self.state.root):
            self.assertIsNone(process_birth(child.pid))
            self.assertIsNone(watch_pid(self.state))

    def test_inaccessible_or_partial_native_read_does_not_fall_back(self):
        with patch('ctypes.CDLL', side_effect=OSError('denied')):
            self.assertIsNone(process_birth(os.getpid()))
        with patch('ctypes.CDLL') as library:
            library.return_value.proc_pidinfo.return_value = 1
            self.assertIsNone(process_birth(os.getpid()))
            library.return_value.sysctlbyname.assert_not_called()
        self.assertIsNone(process_birth(1 << 32))

    def test_dead_zombie_is_not_a_live_incarnation(self):
        import select
        child = subprocess.Popen([sys.executable, '-c', 'input()'], stdin=subprocess.PIPE, text=True)
        def cleanup():
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)
            child.stdin.close()
        self.addCleanup(cleanup)
        # Observe native exit without waitpid/reaping, so libproc sees a zombie.
        with closing(select.kqueue()) as queue:
            event = select.kevent(child.pid, filter=select.KQ_FILTER_PROC,
                                  flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
                                  fflags=select.KQ_NOTE_EXIT)
            queue.control([event], 0, 0)
            child.stdin.write('\n'); child.stdin.flush(); child.stdin.close()
            self.assertEqual(len(queue.control(None, 1, 5)), 1)
        self.assertIsNone(process_birth(child.pid))
        child.wait(timeout=5)
        self.assertIsNone(process_birth(child.pid))
