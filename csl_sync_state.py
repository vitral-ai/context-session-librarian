"""Private collector state. No transcript text is stored in its journal."""
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import uuid
import hashlib

from csl_sync_fs import (durable_replace, extended_path, flush_directory, make_private_directory, open_lock, open_read,
                         private_file, protect_fd, protect_path, reparse, replace, try_lock)


class SyncError(Exception):
    def __init__(self, code, *, status=None, retryable=False, retry_after=None):
        self.code, self.status = code, status
        self.retryable, self.retry_after = retryable, retry_after
        super().__init__(code)  # Never include paths, HTTP bodies or credentials.


def now():
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')


def display_id(value):
    value = str(value)
    return value if len(value) <= 128 and not any(c in value for c in '/\\\r\n\t') else 'id-' + hashlib.sha256(value.encode()).hexdigest()[:16]


def private_directory(path):
    path = extended_path(Path(path).expanduser().absolute())
    try:
        safe = make_private_directory(path)
    except OSError:
        safe = False
    if not safe:
        raise SyncError('unsafe_state_directory')
    return path


def private_json(path, data, *, durable=False):
    path = extended_path(Path(path))
    directory = private_directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix='.write-', dir=directory)
    try:
        protect_fd(fd)
        with os.fdopen(fd, 'w') as output:
            json.dump(data, output, separators=(',', ':'))
            output.flush()
            os.fsync(output.fileno())
        (durable_replace if durable else replace)(temporary, path)
        flush_directory(directory)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def read_private_json(path):
    try:
        fd = open_read(path)
    except FileNotFoundError:
        return None
    except OSError:
        raise SyncError('unsafe_credentials_file') from None
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not private_file(path, info):
            raise SyncError('unsafe_credentials_file')
        raw = stream.read(1024 * 1024 + 1)
    try:
        if len(raw) > 1024 * 1024:
            raise ValueError()
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError()
        return value
    except (ValueError, UnicodeError):
        raise SyncError('invalid_credentials_file') from None


@contextmanager
def exclusive_wait(root, name, wait):
    """exclusive() for a short-held lock: wait up to `wait` seconds for a
    holder to finish instead of failing as busy. A busy error raised inside
    the locked body is not a lock wait."""
    import time
    deadline = time.monotonic() + wait
    while True:
        acquired = False
        try:
            with exclusive(root, name):
                acquired = True
                yield
            return
        except SyncError as error:
            if acquired or error.code != 'collector_busy' or time.monotonic() > deadline: raise
        time.sleep(0.01)


@contextmanager
def exclusive(root, name='collector.lock'):
    root = private_directory(root)
    try:
        fd = open_lock(root / name)
    except BlockingIOError:
        raise SyncError('collector_busy') from None
    except OSError:
        raise SyncError('unsafe_lock_file') from None
    try:
        info = os.fstat(fd)
        named = (root / name).lstat()
        if (not private_file(root / name, info) or reparse(root / name) or
                (info.st_dev, info.st_ino) != (named.st_dev, named.st_ino)):
            raise SyncError('unsafe_lock_file')
        try:
            try_lock(fd)
        except BlockingIOError:
            raise SyncError('collector_busy') from None
        # The name can be replaced while acquiring the descriptor's lock.
        # Admit effects only while it still names that same private inode.
        named = (root / name).lstat()
        if (not private_file(root / name, os.fstat(fd)) or reparse(root / name) or
                (info.st_dev, info.st_ino) != (named.st_dev, named.st_ino)):
            raise SyncError('unsafe_lock_file')
        yield fd
    finally:
        os.close(fd)


@contextmanager
def startup_lock(root, name, seconds, *, stop=None):
    """Wait only for initial lock admission, never replay the protected operation."""
    deadline = time.monotonic() + seconds
    with ExitStack() as stack:
        while True:
            try:
                fd = stack.enter_context(exclusive(root, name))
                break
            except SyncError as error:
                if error.code != 'collector_busy' or (stop and stop()):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(0.25, remaining))
                if time.monotonic() >= deadline:
                    raise
        yield fd


class State:
    def __init__(self, root):
        self.root = private_directory(root)
        path = self.root / 'state.sqlite'
        if reparse(path):
            raise SyncError('unsafe_state_file')
        self.db = sqlite3.connect(path)
        protect_path(path)
        self.db.executescript('''
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sessions (
                provider TEXT NOT NULL, native_id TEXT NOT NULL, data TEXT NOT NULL,
                PRIMARY KEY(provider,native_id));
            CREATE TABLE IF NOT EXISTS selections (
                provider TEXT NOT NULL, native_id TEXT NOT NULL, included INTEGER NOT NULL,
                PRIMARY KEY(provider,native_id));
        ''')
        if self.get('device_id') is None:
            self.set('device_id', str(uuid.uuid4()))

    def close(self):
        self.db.close()

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM config WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def set(self, key, value):
        with self.db:
            self.db.execute('INSERT INTO config VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                            (key, json.dumps(value, separators=(',', ':'))))

    def session(self, provider, native_id):
        row = self.db.execute('SELECT data FROM sessions WHERE provider=? AND native_id=?',
                              (provider, native_id)).fetchone()
        return json.loads(row[0]) if row else {'files': {}, 'view': {}, 'status': 'pending'}

    def has_session(self, provider, native_id):
        return self.db.execute('SELECT 1 FROM sessions WHERE provider=? AND native_id=?',
                               (provider, native_id)).fetchone() is not None

    def save_session(self, provider, native_id, value):
        with self.db:
            self.db.execute('INSERT INTO sessions VALUES(?,?,?) ON CONFLICT(provider,native_id) DO UPDATE SET data=excluded.data',
                            (provider, native_id, json.dumps(value, separators=(',', ':'))))

    def selection(self, provider, native_id):
        row = self.db.execute('SELECT included FROM selections WHERE provider=? AND native_id=?',
                              (provider, native_id)).fetchone()
        return bool(row[0]) if row else None

    def select(self, provider, native_id, included):
        with self.db:
            self.db.execute('INSERT INTO selections VALUES(?,?,?) ON CONFLICT(provider,native_id) DO UPDATE SET included=excluded.included',
                            (provider, native_id, int(included)))

    def tracked(self):
        return set(self.db.execute('SELECT provider,native_id FROM sessions'))

    def reset_checkpoints(self):
        # Fresh authorization can select a different account/registry; preserve opt-outs.
        with self.db:
            rows = list(self.db.execute('SELECT provider,native_id,data FROM sessions'))
            for provider, native_id, raw in rows:
                previous = json.loads(raw)
                data = {'files': {}, 'view': {}, 'status': 'pending'}
                # Authorization changes must never erase a pending/released writer fence.
                if 'writer' in previous: data['writer'] = previous['writer']
                # A conversation released in a move keeps the snapshot its release
                # proof names: a return compares it, and nothing re-uploads it (R8-4).
                if (previous.get('writer') or {}).get('state') == 'released' and previous.get('snapshot_id'):
                    data['snapshot_id'] = previous['snapshot_id']
                self.db.execute('UPDATE sessions SET data=? WHERE provider=? AND native_id=?',
                                (json.dumps(data), provider, native_id))

    def status(self):
        rows = []
        selected = self.get('selected_sessions')
        for provider, native_id, raw in self.db.execute('SELECT provider,native_id,data FROM sessions ORDER BY provider,native_id'):
            item = json.loads(raw)
            writer = item.get('writer') if isinstance(item.get('writer'), dict) else {}
            # R8-5: a conversation this device released in a move is not an
            # error here; it continues on the other machine.
            moved = writer.get('state') == 'released'
            rows.append({'provider': provider, 'native_id': display_id(native_id),
                         'status': 'moved' if moved else item.get('status'),
                         **({'moved_to': writer.get('moved_to')} if moved else {}),
                         'synced_bytes': sum(f.get('offset', 0) for f in item.get('files', {}).values()),
                         'planned_bytes': sum(f.get('length', 0) for f in item.get('files', {}).values()),
                         'last_synced_at': item.get('last_synced_at'), 'last_error': None if moved else item.get('last_error'),
                         'included': self.selection(provider, native_id),
                         'selected': (self.selection(provider, native_id) if self.selection(provider, native_id) is not None else
                                      selected is None or [provider, native_id] in selected)})
        return {'device_id': self.get('device_id'), 'last_error': self.get('last_error'),
                'last_pass_at': self.get('last_pass_at'), 'sessions': rows}
