"""Validate source process identity before stopping it after a confirmed move."""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import signal
import stat

from csl_bridge_claude_notify import start_ticks, wake_incarnation
from csl_bridge_store import BridgeError, identifier


@dataclass(frozen=True)
class SourceProcess:
    pid: int
    start: str


def owned_codex(process):
    return process.stat(follow_symlinks=False).st_uid == os.getuid() and (process / 'comm').read_text().strip() == 'codex'


def codex_resumes(pid, session):
    process = Path('/proc', str(pid))
    if not owned_codex(process):
        return False
    args = (process / 'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    return codex_resume_target(args, session)


def codex_resume_target(args, session):
    """Prove the session positional for the supported resume command shape."""
    if args[1:2] != [b'resume']:
        return False
    values = {b'-c', b'--config', b'--remote', b'--remote-auth-token-env',
              b'-m', b'--model', b'-p', b'--profile', b'-s', b'--sandbox',
              b'-a', b'--ask-for-approval', b'-C', b'--cd', b'--add-dir',
              b'--enable', b'--disable', b'--local-provider'}
    switches = {b'--dangerously-bypass-approvals-and-sandbox', b'--dangerously-bypass-hook-trust',
                b'--strict-config', b'--all', b'--include-non-interactive',
                b'--no-alt-screen', b'--oss', b'--approve-for-me', b'--search'}
    expected = session.encode('ascii')
    tokens = iter(args[2:])
    for token in tokens:
        if token == b'--':
            return next(tokens, None) == expected
        if not token.startswith(b'-'):
            # Later positionals are a prompt. Refuse unknown/last options even
            # when supplied after the UUID, since they may change its meaning.
            return token == expected and not any(arg.startswith(b'-') for arg in tokens)
        option, equals, value = token.partition(b'=')
        if option in values:
            value = value if equals else next(tokens, b'')
            if not value or value.startswith(b'-'):
                return False
        elif token not in switches:
            return False
    return False


def codex_may_resume(args, session):
    expected = session.encode('ascii')
    if any(expected in token.lower() for token in args[1:]):
        return True
    if b'resume' not in args[1:]:
        return False
    # An abbreviated/name/picker resume, or an argument form the exact matcher
    # does not understand, cannot prove the requested source is closed.
    for token in args[1:]:
        if re.fullmatch(rb'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', token):
            if codex_resume_target(args, token.decode('ascii')):
                return False
    return True


def native_rollout_descriptor(fd, info, expected):
    descriptor = os.open(fd, os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        current = os.fstat(stream.fileno())
        if (info.st_dev, info.st_ino) != (current.st_dev, current.st_ino):
            return False
        try:
            record = json.loads(stream.readline(65536))
            return record.get('type') == 'session_meta' and record['payload']['id'] == expected
        except (ValueError, AttributeError, KeyError, TypeError):
            return False


def rollout_confirms_other_session(process, session, identity, codex_home):
    # Native resume retains an append descriptor. Compare the inode, and also
    # the pathname in case a writer still holds a replaced or unlinked rollout.
    other_writer = False
    for fd in (process / 'fd').iterdir():
        try:
            target = Path(os.readlink(fd).removesuffix(' (deleted)'))
            info = fd.stat()
        except FileNotFoundError:
            continue  # closed while we inspected it
        if ((info.st_dev, info.st_ino) == identity
                or target.name.endswith(f'{session}.jsonl')):
            return False
        match = re.fullmatch(r'rollout-.*([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\.jsonl', target.name)
        if (match and stat.S_ISREG(info.st_mode) and
                any(target.is_relative_to(codex_home / name) for name in ('sessions', 'archived_sessions'))):
            try:
                fields = (process / 'fdinfo' / fd.name).read_text().splitlines()
                current = fd.stat()
            except FileNotFoundError:
                continue
            if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
                continue
            flags = next((int(line.split(':', 1)[1], 8) for line in fields if line.startswith('flags:')), 0)
            if (flags & os.O_ACCMODE) in (os.O_WRONLY, os.O_RDWR):
                try:
                    other_writer |= native_rollout_descriptor(fd, info, match[1])
                except FileNotFoundError:
                    continue
    return other_writer


def codex_source_may_be_open(session, rollout=None, *, proc=Path('/proc')):
    session = identifier(session)
    identity = None
    codex_home = None
    if rollout:
        rollout = Path(rollout)
        if rollout.is_absolute() and rollout.name.endswith(f'{session}.jsonl'):
            try:
                info = rollout.lstat()
                if stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid():
                    identity = (info.st_dev, info.st_ino)
                    codex_home = next((parent.parent for parent in rollout.parents
                                       if parent.name in ('sessions', 'archived_sessions')), None)
            except OSError:
                pass  # no positive file identity, keep the conservative scan
    expected = session.encode('ascii')
    for process in proc.iterdir():
        if not process.name.isdecimal():
            continue
        try:
            if owned_codex(process):
                args = (process / 'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
                if any(expected in token.lower() for token in args[1:]):
                    return True
                if codex_may_resume(args, session):
                    if (identity is None or codex_home is None or
                            not rollout_confirms_other_session(process, session, identity, codex_home)):
                        return True
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            try:
                if process.stat(follow_symlinks=False).st_uid == os.getuid():
                    return True
            except FileNotFoundError:
                pass
    return False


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
            if not owned_codex(process):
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
