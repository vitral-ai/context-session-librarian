"""Foreground pass supervisor. Native crashes never run inside the supervisor."""
from csl_sync_fs import NO_WINDOW
from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path, PureWindowsPath
import re
import signal
import sqlite3
import subprocess
import sys
import time

from csl_sync_fs import WINDOWS, try_lock
from csl_sync_state import SyncError, exclusive, now, startup_lock

LOCK_ENV = 'CSL_SYNC_PASS_LOCK_FD'
WATCH_TERMINAL_EXIT = 78
FIRST_PASS_ENV = 'CSL_SYNC_WATCH_FIRST_PASS'
AUTH_ERRORS = {'sign_in_required', 'credential_revoked', 'session_revoked', 'refresh_outcome_unknown', 'device_removed'}
REMOVED_POLL_SECONDS = 30



# .63 Cold1217 (observed live): a watcher started while the stopped
# watcher's pass still held collector.lock waited 30 s, exited (code 2), and
# nothing saved until the next start. It now waits as long as such a pass
# can take; another watcher still makes it stop at once.
WATCH_LOCK_WAIT_SECONDS = 600

def darwin_process_birth(pid):
    """Read the public libproc ABI, retaining the kernel's full start timeval."""
    import ctypes

    class BSDInfo(ctypes.Structure):
        # sys/proc_info.h: struct proc_bsdinfo (PROC_PIDTBSDINFO).
        _fields_ = [(name, ctypes.c_uint32) for name in (
            'flags', 'status', 'xstatus', 'pid', 'ppid', 'uid', 'gid',
            'ruid', 'rgid', 'svuid', 'svgid', 'reserved')]
        _fields_ += [('comm', ctypes.c_char * 16), ('name', ctypes.c_char * 32)]
        _fields_ += [(name, ctypes.c_uint32) for name in (
            'nfiles', 'pgid', 'pjobc', 'tdev', 'tpgid')]
        _fields_ += [('nice', ctypes.c_int32), ('start_sec', ctypes.c_uint64),
                     ('start_usec', ctypes.c_uint64)]

    if pid > 0x7fffffff:
        return None
    libproc = ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)
    libproc.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
                                    ctypes.c_void_p, ctypes.c_int]
    libproc.proc_pidinfo.restype = ctypes.c_int
    info = BSDInfo()
    if libproc.proc_pidinfo(pid, 3, 0, ctypes.byref(info), ctypes.sizeof(info)) != ctypes.sizeof(info):
        return None
    # SZOMB and PROC_FLAG_INEXIT; never attribute an exited process.
    if (info.pid != pid or info.status == 5 or info.flags & 4 or
            not info.start_sec or info.start_usec >= 1_000_000):
        return None
    libc = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True)
    libc.sysctlbyname.argtypes = [ctypes.c_char_p, ctypes.c_void_p,
                                 ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
    libc.sysctlbyname.restype = ctypes.c_int
    boot = ctypes.create_string_buffer(37)
    size = ctypes.c_size_t(ctypes.sizeof(boot))
    if (libc.sysctlbyname(b'kern.bootsessionuuid', boot, ctypes.byref(size), None, 0) != 0 or
            size.value != 37 or boot.raw[-1:] != b'\0'):
        return None
    boot_id = boot.value.decode('ascii').lower()
    if not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', boot_id):
        return None
    return ['darwin', boot_id, info.start_sec, info.start_usec]


def process_birth(pid):
    """Exact OS process incarnation, or None; never fall back to kill(pid, 0)."""
    if type(pid) is not int or pid <= 0: return None
    try:
        if sys.platform.startswith('linux'):
            fields = Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
            if fields[0] in ('Z', 'X'): return None
            boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
            return ['linux', boot, fields[19]]
        if sys.platform == 'darwin':
            return darwin_process_birth(pid)
        if WINDOWS:
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.WinDLL('kernel32', use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
            kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = kernel.OpenProcess(0x1000, False, pid)  # QUERY_LIMITED_INFORMATION
            if not handle: return None
            try:
                created, exited, system, user = (wintypes.FILETIME() for _ in range(4))
                code = wintypes.DWORD()
                if (not kernel.GetExitCodeProcess(handle, ctypes.byref(code)) or code.value != 259 or
                        not kernel.GetProcessTimes(handle, ctypes.byref(created), ctypes.byref(exited),
                                                   ctypes.byref(system), ctypes.byref(user))):
                    return None
                return ['windows', (created.dwHighDateTime << 32) | created.dwLowDateTime]
            finally:
                kernel.CloseHandle(handle)
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    return None


@contextmanager
def watch_owner(state):
    """Publish and clear before the enclosing installation lock is released."""
    record = {'pid': os.getpid(), 'birth': process_birth(os.getpid())}
    state.set('watch_owner', record)
    try:
        yield
    finally:
        state.set('watch_owner', None)


def watch_identity(state):
    """Return one verified owner observation; never join PID and birth reads."""
    record = state.get('watch_owner')
    if not isinstance(record, dict) or not record.get('birth'): return None
    pid = record.get('pid')
    if process_birth(pid) != record['birth']: return None
    try:
        with exclusive(state.root): return None
    except SyncError as error:
        if error.code != 'collector_busy': raise
    # Do not combine an earlier lock observation with a replacement owner.
    if state.get('watch_owner') != record or process_birth(pid) != record['birth']: return None
    return record


def watch_pid(state):
    record = watch_identity(state)
    return record['pid'] if record else None


def history_notification(provider, filename):
    parts = PureWindowsPath(filename.casefold()).parts
    if not parts:
        return False
    if provider == 'codex':
        return parts[0] in ('sessions', 'archived_sessions') and parts[-1].endswith(('.jsonl', '.jsonl.zst'))
    if provider == 'claude':
        return len(parts) == 3 and parts[0] == 'projects' and parts[-1].endswith('.jsonl')
    if provider == 'antigravity':
        return len(parts) == 2 and parts[0] == 'conversations' and parts[-1].endswith(('.db', '.db-wal'))
    return False


@contextmanager
def pass_lock(root):
    """Reuse only the exact open-file lock inherited from our supervisor."""
    inherited = os.environ.pop(LOCK_ENV, None)
    if inherited is None:
        with exclusive(root) as fd: yield fd
        return
    fd = None
    try:
        fd = int(inherited)
        if WINDOWS:
            import msvcrt
            fd = msvcrt.open_osfhandle(fd, os.O_RDWR | os.O_BINARY)
        actual, expected = os.fstat(fd), (root / 'collector.lock').stat()
        if not os.path.samestat(actual, expected) or actual.st_uid != expected.st_uid:
            raise ValueError()
        if not WINDOWS:
            try_lock(fd)
    except (OSError, ValueError):
        # On Windows a failed conversion leaves no CRT descriptor to close.
        raise SyncError('invalid_pass_lock') from None
    try:
        yield fd
    finally:
        os.close(fd)


def run_pass(args, fd, first=False):
    command = [sys.executable, str(Path(__file__).with_name('codex_sessions.py')), 'sync', '--home',
               str(args.sync_home), 'run', '--days', str(args.days)]
    command.extend(['--budget-seconds', str(getattr(args, 'budget_seconds', 30)),
                    '--budget-bytes', str(getattr(args, 'budget_bytes', 256*1024*1024))])
    if args.all: command.append('--all')
    for provider in args.providers or []: command.extend(['--provider', provider])
    env = dict(os.environ)
    env[FIRST_PASS_ENV] = '1' if first else '0'
    from csl_sync_watchdog import WATCHER_ENV, watcher_identity
    identity = watcher_identity()
    if identity is not None:
        env[WATCHER_ENV] = identity
    options = {}
    if WINDOWS:
        import msvcrt
        command[1] = str(Path(__file__).resolve().with_name('csl_sync.py'))
        handle = msvcrt.get_osfhandle(fd)
        env[LOCK_ENV] = str(handle)
        options['startupinfo'] = subprocess.STARTUPINFO(lpAttributeList={'handle_list': [handle]})
        os.set_handle_inheritable(handle, True)
    else:
        env[LOCK_ENV] = str(fd)
        options.update(pass_fds=(fd,), start_new_session=True)
    try:
        process = subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                   errors='replace', **options, creationflags=NO_WINDOW)
    finally:
        if WINDOWS:
            os.set_handle_inheritable(handle, False)
    try:
        stdout, stderr = process.communicate()
        return process.returncode, stdout, stderr, process.pid
    finally:
        if process.poll() is None:
            process.terminate()
            try: process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill(); process.communicate()


def pass_error(stderr):
    for line in reversed(stderr.splitlines()):
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if not isinstance(value, dict):
            continue
        code = value.get('error')
        if isinstance(code, str) and re.fullmatch(r'[a-z0-9_]{1,64}', code):
            # A pass that found the lock briefly busy (another csl command, a
            # writer stage) stopped only itself: retry it, never stop the watch.
            terminal = code != 'collector_busy' and (
                code in AUTH_ERRORS or (value.get('state') == 'stopped' and value.get('retryable') is False))
            return code, terminal
    return None, False


def wait_while_removed(state, removed, sleep=time.sleep):
    """Idle, holding no lock, while this installation stays removed from the
    account. A new-installation sign-in changes the ID and ends the wait."""
    announced = False
    while removed(state):
        if not announced:
            print(json.dumps({'state': 'device_removed', 'retry_in_seconds': REMOVED_POLL_SECONDS}),
                  file=sys.stderr, flush=True)
            announced = True
        sleep(REMOVED_POLL_SECONDS)


def send_stop_notice(args, code):
    if code == 'invalid_stop_notice_config' or not getattr(args, 'notice_from', None):
        return
    body = f'CSL collector on {args.notice_machine} stopped ({code}); sign the collector in again.'
    command = [str(args.notice_csl.expanduser().absolute()), 'send', '--again',
               '--from', args.notice_from, '--to', 'comms-orchestrator', '--text', body]
    try:
        outcome = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL, timeout=20, check=False, creationflags=NO_WINDOW)
        if outcome.returncode:
            raise OSError('not confirmed')
    except (OSError, subprocess.TimeoutExpired):
        print(json.dumps({'state': 'notice_unconfirmed'}), file=sys.stderr, flush=True)


WATCH_ERROR_REPEATS = 3
SAFE_MESSAGE = re.compile(r"[A-Za-z0-9 _,.'()=-]{1,120}")


def watch_error_message(error):
    """The error text without file names: OSError keeps only its system text
    and codes; other text is kept only when it cannot hold a path."""
    if isinstance(error, OSError):
        parts = [error.strerror or '', 'errno=' + str(error.errno) if error.errno is not None else '',
                 'winerror=' + str(getattr(error, 'winerror', None)) if getattr(error, 'winerror', None) else '']
        text = ' '.join(part for part in parts if part)
    else:
        text = str(error)
    return text if SAFE_MESSAGE.fullmatch(text or '') else None


def record_watch_error(state, error):
    """Record an error that escaped a watch round and how often it repeated in
    a row, so status reports a fault that retrying does not clear."""
    return record_watch_fault(state, 'watch_' + type(error).__name__.lower()[:58], watch_error_message(error))


def record_watch_fault(state, detail, message):
    """Count a fault that repeats round after round: an escaped error or a
    failed pass (a lock that stays busy). Status shows it after a few."""
    record = {'error': detail, 'message': message, 'repeats': 1, 'since': None}
    try:
        previous = state.get('watch_error')
        if isinstance(previous, dict) and previous.get('error') == detail and previous.get('message') == record['message']:
            record.update(repeats=int(previous.get('repeats', 0)) + 1, since=previous.get('since'))
        record['since'] = record['since'] or now()
        state.set('watch_error', record)
        state.set('last_error', detail)
    except (OSError, ValueError, sqlite3.Error):
        pass
    return record


def watch(args, state, hints):
    """Keep one installation lock while each independent interpreter runs a pass."""
    backoff = 1
    from csl_sync_mutation import serve
    previous = signal.getsignal(signal.SIGTERM)
    def terminate(*_): raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, terminate)
    notifications = nullcontext()
    if WINDOWS:
        from csl_sync_windows import DirectoryChanges
        providers = args.providers or ('codex', 'claude', 'antigravity')
        roots = {}
        for name in providers:
            roots.setdefault(hints.module.provider_home(name), []).append(name)
        notifications = DirectoryChanges(roots, lambda root, filename:
                                         any(history_notification(p, filename) for p in roots[root]))
    try:
        with startup_lock(state.root, 'collector.lock', WATCH_LOCK_WAIT_SECONDS,
                          stop=lambda: watch_identity(state) is not None) as fd, \
                watch_owner(state), notifications as changes:
            state.set('lock_action', 'watch')
            first = True
            while True:
                try:
                    serve(state, fd)
                    started = time.monotonic()
                    try:
                        code, stdout, stderr, pid = run_pass(args, fd, first)
                    except OSError:
                        code, stdout, stderr, pid = 127, '', '', None
                    first = False
                    yielded = False
                    detail, terminal = pass_error(stderr)
                    # Child diagnostics are intentionally not echoed: native crashes
                    # may emit paths. Only validated CLI summaries and safe codes pass.
                    for line in stdout.splitlines():
                        try:
                            value = json.loads(line)
                            if isinstance(value, dict) and 'synced' in value and 'pending' in value:
                                yielded = yielded or value.get('yielded') is True
                                print(json.dumps(value, separators=(',', ':')), flush=True)
                        except ValueError: pass
                    if code:
                        number = -code if code < 0 else None
                        if terminal and number is None:
                            raise SyncError(detail)
                        event = {'state': 'pass_crashed' if number else 'pass_failed', 'pid': pid,
                                 'exit_code': 128 + number if number else code,
                                 'signal_number': number, 'signal': signal.Signals(number).name if number else None,
                                 'error': detail, 'retry_in_seconds': backoff}
                        record_watch_fault(state, detail or ('pass_signal_' + str(number) if number else 'pass_failed'), None)
                        print(json.dumps(event), file=sys.stderr, flush=True)
                        # A failed pass must not make mutation requests wait behind
                        # the entire crash backoff. No worker overlaps a pass.
                        remaining = backoff
                        while remaining > 0:
                            serve(state, fd)
                            delay = min(1, remaining)
                            time.sleep(delay)
                            remaining -= delay
                        backoff = min(backoff * 2, 60)
                        continue
                    backoff = 1
                    hints.load_hints(args.providers or ('codex', 'claude'))
                    # A whole round finished: a fault that kept escaping has cleared.
                    if state.get('watch_error') is not None: state.set('watch_error', None)
                    if yielded and serve(state, fd):
                        # The pass gave way to a queued request and it was
                        # served: go on with the pass at once, not after the
                        # interval. A request that could not be served falls
                        # back to the interval, so the loop never runs hot.
                        continue
                    deadline = started + args.interval
                    while True:
                        if serve(state, fd):
                            # Refresh discovery after a staged import, then resume
                            # the ordinary pass loop with the same watcher identity.
                            break
                        remaining = deadline - time.monotonic()
                        if remaining <= 0: break
                        if changes is not None:
                            if changes.wait(min(1, remaining)):
                                break
                        else:
                            time.sleep(min(1, remaining))
                        if hints.changed() is True: break
                except (OSError, ValueError, KeyError, sqlite3.Error) as error:
                    # A transient file or database error between passes (a file
                    # renamed mid-listing, a busy state database) must not stop
                    # the service: record its type and retry after the backoff.
                    record = record_watch_error(state, error)
                    print(json.dumps({'state': 'watch_error', **record, 'retry_in_seconds': backoff}),
                          file=sys.stderr, flush=True)
                    # Like a failed pass, keep serving mutation requests (a move's
                    # stage) during the backoff instead of making them wait.
                    remaining = backoff
                    while remaining > 0:
                        try: serve(state, fd)
                        except (OSError, ValueError, KeyError, sqlite3.Error): pass
                        delay = min(1, remaining)
                        time.sleep(delay)
                        remaining -= delay
                    backoff = min(backoff * 2, 60)
    finally:
        signal.signal(signal.SIGTERM, previous)
