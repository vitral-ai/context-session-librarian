"""Validate source process identity before stopping it after a confirmed move."""
from dataclasses import dataclass
import os
from pathlib import Path
import signal

from csl_bridge_claude_notify import start_ticks, wake_incarnation
from csl_bridge_store import BridgeError, identifier


@dataclass(frozen=True)
class SourceProcess:
    pid: int
    start: str


def codex_resumes(pid, session):
    process = Path('/proc', str(pid))
    if process.stat().st_uid != os.getuid() or (process / 'comm').read_text().strip() != 'codex':
        return False
    args = (process / 'cmdline').read_bytes().split(b'\0')
    return b'resume' in args and session.encode('ascii') in args[args.index(b'resume') + 1:]


def source_process(provider, session, *, claude_config=None):
    session = identifier(session)
    if provider == 'claude':
        current = wake_incarnation(session, claude_config, missing_ok=True)
        if current is None:
            return None
        pid, start = current.split(':', 1)
        return SourceProcess(int(pid), start)
    if provider != 'codex':
        raise BridgeError('Unsupported native move provider')
    matches = []
    for process in Path('/proc').iterdir():
        if not process.name.isdecimal():
            continue
        pid = int(process.name)
        try:
            if process.stat(follow_symlinks=False).st_uid != os.getuid() or (process / 'comm').read_text().strip() != 'codex':
                continue
            start = start_ticks(pid)
            if codex_resumes(pid, session) and start_ticks(pid) == start:
                matches.append(SourceProcess(pid, start))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    if len(matches) > 1:
        raise BridgeError('Multiple Codex resume processes match the source session')
    return matches[0] if matches else None


def stop_source(provider, session, source, *, claude_config=None):
    """Signal through a pidfd so a reused PID cannot select another process."""
    session = identifier(session)
    if provider not in ('claude', 'codex'):
        raise BridgeError('Unsupported native move provider')
    if source is None:
        return None
    if not isinstance(source, SourceProcess) or source.pid <= 0 or not source.start.isdecimal():
        raise BridgeError('Invalid captured source identity')
    warning = f'source still running: close it (PID {source.pid})'
    if not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        return warning
    try:
        fd = os.pidfd_open(source.pid)
    except ProcessLookupError:
        return None
    except OSError:
        return warning
    try:
        try:
            if start_ticks(source.pid) != source.start:
                return warning
        except FileNotFoundError:
            return None
        if provider == 'codex' and not codex_resumes(source.pid, session):
            return warning
        if provider == 'claude' and wake_incarnation(session, claude_config) != f'{source.pid}:{source.start}':
            return warning
        signal.pidfd_send_signal(fd, signal.SIGTERM)
    except ProcessLookupError:
        return None
    except (BridgeError, OSError):
        return warning
    finally:
        os.close(fd)
    return None
