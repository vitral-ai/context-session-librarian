"""Verified Claude window locators and native-window reporting."""

import logging
import os
from pathlib import Path
import re

from csl_bridge_claude_notify import live_session_records, start_ticks
from csl_bridge_store import BridgeError

LOG = logging.getLogger(__name__)
TTY = re.compile(r'/dev/(?:pts/[0-9]{1,8}|tty[0-9]{1,4})\Z')
PROBLEMS = {'duplicate_session', 'no_live_window'}
BOOT_ID = Path('/proc/sys/kernel/random/boot_id')


def window_identity(record):
    return f'{BOOT_ID.read_text(encoding="ascii").strip()}:{record["pid"]}:{record["procStart"]}'


def window_departed(identity):
    boot, pid, ticks = identity.split(':', 2)
    if BOOT_ID.read_text(encoding='ascii').strip() != boot:
        return True
    try:
        return start_ticks(int(pid)) != ticks
    except (FileNotFoundError, ProcessLookupError):
        return True


def window_locator(pid):
    result = {'pid': pid}
    try:
        tty = os.readlink(Path('/proc', str(pid), 'fd/0'))
    except OSError:
        return result
    if TTY.fullmatch(tty):
        result['tty'] = tty
    return result


def locator_text(window):
    if not isinstance(window, dict) or type(window.get('pid')) is not int or window['pid'] < 1:
        return None
    tty = window.get('tty')
    suffix = f' ({tty})' if isinstance(tty, str) and TTY.fullmatch(tty) else ''
    return f'PID {window["pid"]}{suffix}'


def parent_window(records):
    candidates = {record['pid'] for record in records}
    pid = os.getppid()
    for _ in range(32):
        if pid in candidates:
            return pid
        if pid <= 1:
            break
        try:
            pid = int(Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            break
    return None


class WindowReporter:
    def __init__(self, profile, session):
        self.profile = profile
        self.session = session
        self.previous_ready = None
        self.observed = None
        self.confirmed = None

    def snapshot(self, waiting):
        records = live_session_records(self.profile, self.session)
        identities = {(record['pid'], record['procStart']) for record in records}
        if len(records) == 1:
            state = 'ready'
            self.previous_ready = next(iter(identities))
        elif records:
            state = 'duplicate_session'
        elif waiting or self.observed in PROBLEMS:
            state = 'no_live_window'
        else:
            self.previous_ready = None
            return None
        result = {'session': self.session, 'state': state,
                  'windows': [window_locator(record['pid']) for record in records[:16]]}
        if state == 'duplicate_session' and len(records) == 2 and self.previous_ready in identities:
            (other,) = identities - {self.previous_ready}
            result['close_pid'] = other[0]
        if state == 'no_live_window':
            self.previous_ready = None
        if state != self.observed and state in PROBLEMS:
            LOG.warning('Claude wake held for session %s (%s)', self.session, state)
        self.observed = state
        return result

    async def report(self, client, waiting):
        import asyncio

        result = await asyncio.to_thread(self.snapshot, waiting)
        if result is None or getattr(client, 'native_window_v1', False) is not True:
            return
        confirmed = (client.broker, result)
        if self.confirmed == confirmed:
            return
        reply = await client.request('ctl.native_window', result, timeout=2)
        if (not isinstance(reply, dict) or any(reply.get(key) != value for key, value in result.items())
                or reply.get('close_pid') != result.get('close_pid')):
            raise BridgeError('Control did not confirm the exact native-window observation')
        self.confirmed = confirmed
