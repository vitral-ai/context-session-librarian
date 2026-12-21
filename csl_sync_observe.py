"""Observe a committed collector snapshot without opening its SQLite files for write."""
import os
from pathlib import Path
import sqlite3
import stat
import struct
import time

from csl_sync_fs import extended_path, open_read, private_file, reparse, observational_reads
from csl_sync_state import State, SyncError

LIMIT = 64 * 1024 * 1024
# R8-6: the live watcher writes its database during passes. A read that sees a
# write in progress is retried briefly instead of answering 'unverified'.
# Worst case: 0.1 + 0.2 + 0.4 + 0.8 + 1.6 = 3.1 s of waiting.
OPEN_ATTEMPTS = 6
OPEN_BACKOFF_SECONDS = 0.1


@observational_reads()
def _read(path, *, optional=False):
    try:
        with os.fdopen(open_read(path), 'rb') as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode) or not private_file(path, info) or info.st_size > LIMIT:
                raise SyncError('observation_unverified', retryable=True)
            value = source.read(LIMIT + 1)
            after = os.fstat(source.fileno())
            stamp = lambda v: (v.st_dev, v.st_ino, v.st_size, v.st_mtime_ns, v.st_ctime_ns)
            if stamp(info) != stamp(after) or len(value) > LIMIT:
                raise SyncError('observation_unverified', retryable=True)
            return value, stamp(info)
    except FileNotFoundError:
        if optional:
            return None, None
        raise SyncError('observation_unverified', retryable=True) from None


def _checksum(data, order, seed=(0, 0)):
    first, second = seed
    for a, b in struct.iter_unpack(order + 'II', data):
        first = (first + a + second) & 0xffffffff
        second = (second + b + first) & 0xffffffff
    return first, second


def committed_image(database, wal):
    """Validate WAL checksums and apply only its last committed transaction in RAM."""
    if len(database) < 100 or database[:16] != b'SQLite format 3\x00':
        raise ValueError()
    page = int.from_bytes(database[16:18], 'big')
    page = 65536 if page == 1 else page
    if page < 512 or page > 65536 or page & (page - 1) or len(database) % page:
        raise ValueError()
    if not wal:
        return database
    if len(wal) < 32:
        raise ValueError()
    magic, version, wal_page = struct.unpack('>III', wal[:12])
    if magic not in (0x377f0682, 0x377f0683) or version != 3007000 or wal_page != page:
        raise ValueError()
    order = '<' if magic == 0x377f0682 else '>'
    checksum = _checksum(wal[:24], order)
    if checksum != struct.unpack('>II', wal[24:32]):
        raise ValueError()
    frames = []
    committed = None
    stride = page + 24
    if (len(wal) - 32) % stride:
        raise ValueError()
    for offset in range(32, len(wal), stride):
        header, data = wal[offset:offset + 24], wal[offset + 24:offset + stride]
        number, size = struct.unpack('>II', header[:8])
        # SQLite reuses a checkpointed WAL without truncating its old tail.
        # Salt mismatch terminates the current cycle, just as for SQLite's
        # reader. Never inspect or apply stale frames beyond that boundary.
        if header[8:16] != wal[16:24]:
            break
        if not number or number * page > LIMIT or size * page > LIMIT:
            raise ValueError()
        checksum = _checksum(header[:8] + data, order, checksum)
        if checksum != struct.unpack('>II', header[16:24]):
            raise ValueError()
        frames.append((number, data))
        if size:
            committed = len(frames), size
    if committed is None:
        return database
    count, size = committed
    image = bytearray(database[:size * page])
    image.extend(b'\x00' * (size * page - len(image)))
    for number, data in frames[:count]:
        if number <= size:
            image[(number - 1) * page:number * page] = data
    # The copied image is a standalone in-memory database, not a WAL reader.
    image[18:20] = b'\x01\x01'
    return bytes(image)


def consistent_image(path):
    """The last committed database image, read while nothing changed it.

    A checkpoint/reset/append concurrent with copying invalidates that read: it
    is retried a bounded number of times, never replaced by a stale view.
    """
    wal_path = Path(str(path) + '-wal')
    delay = OPEN_BACKOFF_SECONDS
    for attempt in range(OPEN_ATTEMPTS):
        try:
            database, stamp = _read(path)
            wal, wal_stamp = _read(wal_path, optional=True)
            image = committed_image(database, wal)
            if _read(path)[1] == stamp and _read(wal_path, optional=True)[1] == wal_stamp:
                return image
        except (ValueError, SyncError):
            # A torn frame or a file changing under the read looks the same as
            # damage until the writer finishes; the last attempt reports it.
            if attempt == OPEN_ATTEMPTS - 1:
                raise
        if attempt < OPEN_ATTEMPTS - 1:
            time.sleep(delay)
            delay *= 2
    # Every read was whole but the files kept changing: the watcher is in a
    # pass (R8-6 long pass). Busy, so the caller asks again later.
    raise SyncError('collector_busy', retryable=True)


class ObservedState(State):
    """Same read methods as State; no schema, permission, file or checkpoint writes."""
    def __init__(self, root):
        self.root = extended_path(Path(root).expanduser().absolute())
        self.db = None
        try:
            info = self.root.stat()
            from csl_sync_fs import WINDOWS
            if reparse(self.root) or not stat.S_ISDIR(info.st_mode):
                raise ValueError()
            if WINDOWS:
                from csl_sync_fs import is_private
                if not is_private(self.root): raise ValueError()
            elif info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise ValueError()
            image = consistent_image(self.root / 'state.sqlite')
            self.db = sqlite3.connect(':memory:')
            image = bytearray(image)
            image[18:20] = b'\x01\x01'
            self.db.deserialize(bytes(image))
            self.db.execute('PRAGMA query_only=ON')
            if not self.get('device_id'):
                raise ValueError()
        except (ValueError, OSError, sqlite3.Error, SyncError) as error:
            if self.db is not None: self.db.close()
            if isinstance(error, SyncError) and error.code == 'collector_busy':
                raise
            raise SyncError('observation_unverified', retryable=True) from None

    def set(self, *args, **kwargs):
        raise SyncError('observation_unverified', retryable=True)

    save_session = select = reset_checkpoints = set


class ObservedTokens:
    """Existing unexpired credential only; never lock, refresh or revoke locally."""
    def __init__(self, root):
        self.root = root

    @observational_reads()
    def access_token(self, force_refresh=False):
        import time
        from csl_sync_state import read_private_json
        value = read_private_json(self.root / 'credentials.json')
        if (force_refresh or not value or value.get('refresh_state') != 'ready' or
                type(value.get('expires_at')) not in (int, float) or value['expires_at'] <= time.time() + 30 or
                not isinstance(value.get('access_token'), str) or not value['access_token']):
            raise SyncError('observation_unverified', retryable=True)
        return value['access_token']

    def revoke_locally(self):
        raise SyncError('observation_unverified', retryable=True)


def missing_lock(root, lock):
    """Prove absence without following a dangling/redirected ancestor."""
    from csl_sync_fs import reparse
    for path in (root, lock.parent, lock):
        try:
            info = path.lstat()
        except FileNotFoundError:
            if path == root: raise
            return True
        if (reparse(path) or (path != lock and not stat.S_ISDIR(info.st_mode)) or
                (path == lock and not stat.S_ISREG(info.st_mode))):
            raise SyncError('observation_unverified', retryable=True)
    return False


def _directory_identity(info):
    return info.st_dev, info.st_ino


def _check_directory(path, expected):
    current = path.lstat()
    if (reparse(path) or not stat.S_ISDIR(current.st_mode) or
            _directory_identity(current) != _directory_identity(expected)):
        raise SyncError('observation_unverified', retryable=True)


def existing_lock(path, *, native_root=None):
    """Acquire only an existing private native lock; never create or chmod it."""
    from contextlib import contextmanager
    from csl_sync_fs import WINDOWS, try_lock

    @contextmanager
    def locked():
        fd = None
        directories = []
        windows_directories = []
        parents = []
        try:
            # Retain the original namespace observation across admission. A
            # later regular directory is no more authoritative than a symlink.
            try:
                initial = ({p: p.lstat() for p in (native_root, path.parent, path)}
                           if native_root is not None else {})
            except FileNotFoundError:
                raise SyncError('observation_unverified', retryable=True) from None
            if native_root is not None and missing_lock(native_root, path):
                raise SyncError('observation_unverified', retryable=True)
            if native_root is not None:
                if path.parent != native_root / '.csl-writers':
                    raise SyncError('observation_unverified', retryable=True)
                for directory in (native_root, path.parent):
                    before_directory = initial[directory]
                    _check_directory(directory, before_directory)
                    if WINDOWS:
                        from csl_sync_windows import hold_observed_directory
                        handle = hold_observed_directory(directory)
                        windows_directories.append(handle)
                    else:
                        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK
                        handle = (os.open(directory, flags) if not directories else
                                  os.open(directory.name, flags, dir_fd=directories[-1]))
                        directories.append(handle)
                        if _directory_identity(os.fstat(handle)) != _directory_identity(before_directory):
                            raise SyncError('observation_unverified', retryable=True)
                    _check_directory(directory, before_directory)
                    parents.append((directory, before_directory))
            before = (os.stat(path.name, dir_fd=directories[-1], follow_symlinks=False)
                      if directories else path.lstat())
            if not stat.S_ISREG(before.st_mode) or reparse(path):
                raise OSError()
            if initial and _directory_identity(before) != _directory_identity(initial[path]):
                raise SyncError('observation_unverified', retryable=True)
            if WINDOWS:
                from csl_sync_windows import open_lock
                fd = open_lock(path, create=False)
            else:
                flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
                fd = (os.open(path.name, flags, dir_fd=directories[-1]) if directories else os.open(path, flags))
            info = os.fstat(fd)
            if (not private_file(path, info) or
                    (before.st_dev, before.st_ino) != (info.st_dev, info.st_ino)):
                raise OSError()
            try_lock(fd)
            for directory, expected in parents:
                _check_directory(directory, expected)
            def check_leaf():
                current = (os.stat(path.name, dir_fd=directories[-1], follow_symlinks=False)
                           if directories else path.lstat())
                if (not private_file(path, current) or reparse(path) or
                        _directory_identity(current) != _directory_identity(info)):
                    raise SyncError('observation_unverified', retryable=True)
            if native_root is not None: check_leaf()
            yield
            if native_root is not None: check_leaf()
            for directory, expected in parents:
                _check_directory(directory, expected)
        finally:
            if fd is not None:
                os.close(fd)
            for handle in reversed(directories):
                os.close(handle)
            if windows_directories:
                from csl_sync_windows import close_handle
                for handle in reversed(windows_directories):
                    close_handle(handle)
    return locked()


def watcher(state):
    """Verify existing owner + held installation lock without creating a lock."""
    from csl_sync_watch import process_birth
    record = state.get('watch_owner')
    if not isinstance(record, dict) or set(record) != {'pid', 'birth'} or not record['birth']:
        raise SyncError('observation_unverified', retryable=True)
    if process_birth(record['pid']) != record['birth']:
        raise SyncError('observation_unverified', retryable=True)
    try:
        with existing_lock(state.root / 'collector.lock'):
            raise SyncError('observation_unverified', retryable=True)
    except BlockingIOError:
        pass
    if process_birth(record['pid']) != record['birth']:
        raise SyncError('observation_unverified', retryable=True)
    return record


def current_watcher(root, expected):
    from contextlib import closing
    with closing(ObservedState(root)) as state:
        if watcher(state) != expected:
            raise SyncError('observation_unverified', retryable=True)
