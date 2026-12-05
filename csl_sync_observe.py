"""Observe a committed collector snapshot without opening its SQLite files for write."""
import os
from pathlib import Path
import sqlite3
import stat
import struct

from csl_sync_fs import extended_path, open_read, private_file, reparse
from csl_sync_state import State, SyncError

LIMIT = 64 * 1024 * 1024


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
        if not number or number * page > LIMIT or size * page > LIMIT or header[8:16] != wal[16:24]:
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
            path = self.root / 'state.sqlite'
            database, stamp = _read(path)
            wal, wal_stamp = _read(Path(str(path) + '-wal'), optional=True)
            image = committed_image(database, wal)
            # A checkpoint/reset/append concurrent with copying invalidates the
            # observation. Never silently substitute a stale immutable DB view.
            if _read(path)[1] != stamp or _read(Path(str(path) + '-wal'), optional=True)[1] != wal_stamp:
                raise ValueError()
            self.db = sqlite3.connect(':memory:')
            image = bytearray(image)
            image[18:20] = b'\x01\x01'
            self.db.deserialize(bytes(image))
            self.db.execute('PRAGMA query_only=ON')
            if not self.get('device_id'):
                raise ValueError()
        except (ValueError, OSError, sqlite3.Error, SyncError):
            if self.db is not None: self.db.close()
            raise SyncError('observation_unverified', retryable=True) from None

    def set(self, *args, **kwargs):
        raise SyncError('observation_unverified', retryable=True)

    save_session = select = reset_checkpoints = set
