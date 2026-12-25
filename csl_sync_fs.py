"""Private file and snapshot operations shared by the native collector."""
import os
import stat
import time
from contextlib import contextmanager
from contextvars import ContextVar

_work = ContextVar('collector_work', default=None)
_observational_reads = ContextVar('collector_observational_reads', default=False)
_gate = ContextVar('collector_yield_gate', default=None)


@contextmanager
def observational_reads():
    """Keep observational reads of special files from waiting for a writer."""
    token = _observational_reads.set(True)
    try:
        yield
    finally:
        _observational_reads.reset(token)


class PassYield(Exception):
    """Normal cooperative yield, never a provider or credential failure."""


class WorkBudget:
    def __init__(self, seconds, size, *, clock=time.monotonic):
        self.clock, self.deadline = clock, clock() + seconds
        self.remaining, self.used = size, 0

    def check(self, size=0):
        if self.clock() >= self.deadline or size > self.remaining:
            raise PassYield()
        self.remaining -= size
        self.used += size


class RequestYield(PassYield):
    """A move, release or readback is queued for the watcher: the pass gives
    way between units of work and the next pass goes on where it stopped."""


class WatcherGone(RequestYield):
    """.63 watchdog: the watcher that started this pass is gone. The pass
    stops at its next safe point; the next pass goes on where it stopped."""


class PassActivity:
    """.63 watchdog (coordinator): when the pass last made progress (a byte
    read or sent, a part stored, a conversation finished) and which step."""

    def __init__(self, clock=time.monotonic):
        self.clock, self.last, self.step, self.stop = clock, clock(), 'start', False

    def mark(self, step):
        self.last, self.step = self.clock(), step


# One per pass process; read by the watchdog thread (not a context variable).
_activity = None


def pass_activity(activity):
    global _activity
    _activity = activity


def mark_activity(step):
    activity = _activity
    if activity is not None:
        activity.mark(step)


# A probe answers URGENT for a queued writer action (not a workspace push).
URGENT = 'urgent'


class YieldGate:
    """Gives way to a queued request, but only once this pass has made
    progress (a conversation handled or a part uploaded), so repeated requests
    can delay a pass but never keep it from finishing."""

    def __init__(self, probe, *, clock=time.monotonic, every=0.2, early=None):
        self.probe, self.clock, self.every = probe, clock, every
        self.progressed, self.next_probe = False, 0.0
        # .63 (Cold1217): reading a 690 MB conversation before its first part
        # kept a waiting Resume out for minutes. With `early` seconds set, a
        # pass that has made no progress for that long also gives way; the
        # engine allows that only when the previous pass did not give way
        # early, so requests still cannot keep a pass from finishing.
        self.early, self.started, self.gave_way_early = early, None, False
        self.was_eligible = False

    def arm(self):
        """The early window starts with the pass's first conversation, so an
        early yield always has a conversation to go on from."""
        if self.started is None:
            self.started = self.clock()

    def check(self):
        now = self.clock()
        if self.started is None and not self.progressed:
            return  # not yet at a conversation: nothing to go on from
        eligible = self.progressed or (self.early is not None and now - self.started >= self.early)
        if eligible and not self.was_eligible:
            self.next_probe = 0.0  # it may give way now: ask at once
        self.was_eligible = eligible
        if now < self.next_probe:
            return
        self.next_probe = now + self.every
        try:
            waiting = self.probe()
        except OSError:
            waiting = False
        if not waiting:
            return
        # .63 (Cold1217 R1): a writer action (Resume, move, release) gives
        # way at once: it is rare and asked by a person, and the next pass
        # goes on from the stopped conversation. It never counts as an
        # early way-giving, so pushes still alternate.
        if waiting == URGENT and (self.progressed or self.early is not None):
            # cl-verify: without progress this counts like an early yield, so
            # the next pass (early None) gives way only after progress and a
            # Resume asked again and again cannot stop the save it waits on.
            self.gave_way_early = not self.progressed
            raise RequestYield()
        if not eligible:
            return
        self.gave_way_early = not self.progressed
        raise RequestYield()


@contextmanager
def yield_gate(gate):
    token = _gate.set(gate)
    try: yield
    finally: _gate.reset(token)


def arm_early_yield():
    gate = _gate.get()
    if gate is not None and hasattr(gate, 'arm'):
        gate.arm()


def note_progress(step='part stored'):
    mark_activity(step)
    gate = _gate.get()
    if gate is not None:
        gate.progressed = True


def check_yield():
    activity = _activity
    if activity is not None and activity.stop:
        raise WatcherGone()
    gate = _gate.get()
    if gate is not None:
        gate.check()


def check_read():
    """For whole-file reads: a byte read is progress for the watchdog."""
    mark_activity('read')
    check_yield()


def check_work(size=0, *, available=0):
    if size:
        mark_activity('read')
    check_yield()
    budget = _work.get()
    if budget is not None:
        if available > budget.remaining: raise PassYield()
        budget.check(size)


@contextmanager
def work_budget(budget):
    token = _work.set(budget)
    try: yield
    finally: _work.reset(token)


class _BudgetStream:
    def __init__(self, stream): self.stream = stream
    def __getattr__(self, name): return getattr(self.stream, name)
    def __enter__(self): return self
    def __exit__(self, *args): return self.stream.__exit__(*args)
    def _limit(self, size):
        maximum = _work.get().remaining + 1
        return maximum if size < 0 else min(size, maximum)
    def read(self, size=-1):
        check_work()
        data = self.stream.read(self._limit(size))
        check_work(len(data))
        return data
    def readline(self, size=-1):
        check_work()
        data = self.stream.readline(self._limit(size))
        check_work(len(data))
        return data

WINDOWS = os.name == 'nt'

if WINDOWS:
    from csl_sync_windows import change_time, durable_replace, extended_path, is_private, open_lock, open_read, replace
else:
    import fcntl
    from os import replace
    durable_replace = replace

    def extended_path(path):
        return path

    def open_read(path):
        return os.open(path, os.O_RDONLY | os.O_NOFOLLOW)

    def change_time(_path, info):
        return info.st_ctime_ns

    def open_lock(path):
        return os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)


_ordinary_open_read = open_read


def open_read(path):
    if not _observational_reads.get():
        return _ordinary_open_read(path)
    before = os.lstat(path)
    if not stat.S_ISREG(before.st_mode) or reparse(path):
        raise OSError('unsafe observational file')
    fd = (_ordinary_open_read(path) if WINDOWS else
          os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW))
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or
                (before.st_dev, before.st_ino) != (info.st_dev, info.st_ino)):
            raise OSError('observational file changed')
        return fd
    except BaseException:
        os.close(fd)
        raise


def open_stream(path):
    stream = os.fdopen(open_read(path), 'rb')
    return _BudgetStream(stream) if _work.get() is not None else stream


def reparse(path):
    try:
        return bool(path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT) if WINDOWS else path.is_symlink()
    except FileNotFoundError:
        return False


def make_private_directory(path):
    if not reparse(path):
        # CPython applies a restricted DACL to mode 0700 on Windows (3.13+).
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        info = path.stat()
        if not stat.S_ISDIR(info.st_mode):
            return False
        if WINDOWS:
            return is_private(path)
        if info.st_uid == os.getuid():
            path.chmod(0o700)
            return True
    return False


def private_file(path, info):
    if not stat.S_ISREG(info.st_mode):
        return False
    if WINDOWS:
        return info.st_nlink == 1 and not reparse(path) and is_private(path)
    return info.st_uid == os.getuid() and not info.st_mode & 0o077


def protect_fd(fd):
    if not WINDOWS:
        os.fchmod(fd, 0o600)


def protect_path(path):
    if WINDOWS:
        if not private_file(path, path.stat()):
            raise OSError('unsafe state file')
    else:
        path.chmod(0o600)


def flush_directory(path):
    if not WINDOWS:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def try_lock(fd):
    if not WINDOWS:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


# .54 (Cold1217): a collector or Host without a console starts its children
# hidden on Windows; otherwise each one opens a Windows Terminal window on the
# person's desktop and loses its stdin pipe (0x800700E8). 0 elsewhere.
import subprocess as _subprocess
NO_WINDOW = getattr(_subprocess, 'CREATE_NO_WINDOW', 0)
