"""Pass watchdog (.63, coordinator): a pass whose watcher is gone stops at its
next safe point (hard after WATCHER_GONE_GRACE seconds), and a pass that makes
no progress for NO_PROGRESS_SECONDS ends with one line naming its last step.
Ending here leaves the state as a killed pass does: the next pass goes on."""
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from csl_sync_fs import PassActivity, pass_activity

WATCHER_ENV = 'CSL_SYNC_PASS_WATCHER'
NO_PROGRESS_SECONDS = 600
WATCHER_GONE_GRACE = 30
POLL_SECONDS = 1.0
# cl-verify: process_birth answers None for a failed check as well as for a
# gone process; only a different birth, or None this many ticks in a row,
# counts as gone.
GONE_UNKNOWN_TICKS = 5
STALL_FILE = 'last-pass-stop.json'


def watcher_identity(pid=None):
    """The watcher's {pid, birth} for its passes' environment, or None."""
    from csl_sync_watch import process_birth
    pid = os.getpid() if pid is None else pid
    birth = process_birth(pid)
    return None if birth is None else json.dumps({'pid': pid, 'birth': birth}, separators=(',', ':'))


class Watchdog:
    def __init__(self, root, activity, watcher=None, *, birth=None, clock=time.monotonic,
                 exit=os._exit, err=None):
        self.root, self.activity, self.watcher = Path(root), activity, watcher
        self.birth, self.clock, self.exit = birth, clock, exit
        self.err = err if err is not None else sys.stderr
        self.gone_at, self.unknown = None, 0

    def watcher_alive(self):
        if self.watcher is None:
            return True
        try:
            birth = self.birth(self.watcher['pid'])
        except Exception:
            birth = None
        if birth == self.watcher['birth']:
            self.unknown = 0
            return True
        if birth is not None:
            return False  # another process holds the pid: the watcher is gone
        self.unknown += 1
        return self.unknown < GONE_UNKNOWN_TICKS

    def tick(self):
        now = self.clock()
        if self.gone_at is None and not self.watcher_alive():
            self.gone_at, self.activity.stop = now, True
        if self.gone_at is not None and now - self.gone_at >= WATCHER_GONE_GRACE:
            return self.end('watcher_gone', now)
        if now - self.activity.last >= NO_PROGRESS_SECONDS:
            return self.end('pass_stalled', now)
        return False

    def end(self, code, now):
        line = {'error': code, 'retryable': True, 'last_step': self.activity.step,
                'idle_seconds': int(now - self.activity.last)}
        # The Windows collector discards pass output: keep the last stop on disk too.
        try:
            record = dict(line, at=datetime.now(timezone.utc).isoformat(timespec='seconds'))
            (self.root / STALL_FILE).write_text(json.dumps(record, separators=(',', ':')) + '\n')
        except OSError:
            pass
        try:
            print(json.dumps(line, separators=(',', ':')), file=self.err, flush=True)
        except (OSError, ValueError):
            pass
        self.exit(75)
        return True


def start(root, environ=None):
    """Started by a pass under the watcher; returns the Watchdog (tests)."""
    from csl_sync_watch import process_birth
    environ = os.environ if environ is None else environ
    watcher = None
    try:
        value = json.loads(environ.get(WATCHER_ENV, ''))
        if isinstance(value, dict) and type(value.get('pid')) is int and value.get('birth') is not None:
            watcher = value
    except ValueError:
        pass
    activity = PassActivity()
    pass_activity(activity)
    dog = Watchdog(root, activity, watcher, birth=process_birth)

    def loop():
        while not dog.tick():
            time.sleep(POLL_SECONDS)

    threading.Thread(target=loop, name='csl-pass-watchdog', daemon=True).start()
    return dog
