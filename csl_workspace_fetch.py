"""Restore objects only into the fixed private Host request directory."""
import hashlib
import os
from pathlib import Path
import tempfile

from csl_canonical import strict_json
from csl_sync_fs import durable_replace, flush_directory, open_read, private_file, protect_fd
from csl_sync_state import SyncError, private_json, read_private_json
from csl_workspace_spool import (MAX_MANIFEST, MAX_OBJECT, MAX_OBJECTS, MAX_SPOOL,
                                 canonical_uuid, private_directory, sha)
from csl_workspace_upload import workspace_path, UPLOAD_BATCH


def manifest_objects(raw, manifest_id):
    try:
        if len(raw) > MAX_MANIFEST or hashlib.sha256(raw).hexdigest() != manifest_id:
            raise ValueError()
        value = strict_json(raw)
        objects = value['objects']
        if (value['format'] != 'vitral-workspace/1' or
                type(value['logical_bytes']) is not int or value['logical_bytes'] < 0 or
                not isinstance(objects, list) or len(objects) > MAX_OBJECTS or
                any(not sha(item) for item in objects) or len(set(objects)) != len(objects) or
                not isinstance(value.get('excluded', []), list) or
                any(not isinstance(item, str) for item in value.get('excluded', []))):
            raise ValueError()
        return objects
    except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
        raise SyncError('manifest_mismatch') from None


class Destination:
    def __init__(self, home, native_id, request_id):
        self.home = Path(home)
        if (not self.home.is_absolute() or self.home.resolve() != self.home or
                not canonical_uuid(native_id) or not canonical_uuid(request_id)):
            raise SyncError('invalid_workspace_destination')
        self.root = self.home / 'workspace-fetch' / native_id / request_id
        self.check()

    def check(self, *, objects=False):
        try:
            current = self.home
            private_directory(current)
            for part in self.root.relative_to(self.home).parts:
                current = current / part
                private_directory(current)
            if objects:
                private_directory(self.root / 'objects')
        except (OSError, SyncError):
            raise SyncError('invalid_workspace_destination') from None

    def existing(self, name, expected, limit):
        if (name != 'manifest.json' and
                not (name.startswith('objects/') and sha(name[8:]))):
            raise SyncError('invalid_workspace_destination')
        self.check(objects=name.startswith('objects/'))
        try:
            fd = open_read(self.root / name)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not private_file(self.root / name, info) or info.st_nlink != 1 or info.st_size > limit:
                raise SyncError('invalid_workspace_destination')
            raw = stream.read(limit + 1)
            after = os.fstat(stream.fileno())
        self.check(objects=name.startswith('objects/'))
        if ((info.st_size, info.st_mtime_ns, info.st_ctime_ns) !=
                (after.st_size, after.st_mtime_ns, after.st_ctime_ns) or
                len(raw) != info.st_size or hashlib.sha256(raw).hexdigest() != expected):
            raise SyncError('manifest_mismatch')
        return raw

    def publish(self, name, raw, expected, limit):
        if (name != 'manifest.json' and
                not (name.startswith('objects/') and sha(name[8:]))):
            raise SyncError('invalid_workspace_destination')
        if len(raw) > limit or hashlib.sha256(raw).hexdigest() != expected:
            raise SyncError('manifest_mismatch')
        if self.existing(name, expected, limit) is not None:
            return
        fd, temporary = tempfile.mkstemp(prefix='.fetch-', dir=(self.root / name).parent)
        try:
            protect_fd(fd)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            self.check(objects=name.startswith('objects/'))
            durable_replace(temporary, self.root / name)
            flush_directory((self.root / name).parent)
        finally:
            try: os.unlink(temporary)
            except FileNotFoundError: pass


def fetch_batch(registry, session_id, destination, objects, cursor, total):
    """At most four bounded GETs; the durable caller saves cursor and byte sum."""
    if (type(cursor) is not int or not 0 <= cursor <= len(objects) or
            type(total) is not int or not 0 <= total <= MAX_SPOOL):
        raise SyncError('workspace_request_conflict')
    base = workspace_path(session_id)
    for identifier in objects[cursor:cursor + UPLOAD_BATCH]:
        if not sha(identifier):
            raise SyncError('manifest_mismatch')
        raw = destination.existing('objects/' + identifier, identifier, MAX_OBJECT)
        if raw is None:
            with tempfile.TemporaryFile() as sink:
                registry.download(base + '/objects/' + identifier, sink, MAX_OBJECT)
                sink.seek(0)
                raw = sink.read(MAX_OBJECT + 1)
            if not raw:
                raise SyncError('manifest_mismatch')
            if total + len(raw) > MAX_SPOOL:
                raise SyncError('workspace_spool_limit')
            destination.publish('objects/' + identifier, raw, identifier, MAX_OBJECT)
        if not raw:
            raise SyncError('manifest_mismatch')
        total += len(raw)
        if total > MAX_SPOOL:
            raise SyncError('workspace_spool_limit')
        cursor += 1
    return cursor, total


def advance(registry, destination, binding, journal, load_manifest, *, readback=False):
    """Resume one bounded restore step under the watcher and native locks.

    load_manifest must return exact retained bytes and their committed generation,
    never metadata derived from the current head. The caller verifies the frozen
    account and endpoint before invoking this function, including for readback.
    """
    previous = read_private_json(journal)
    if previous is None:
        if readback:
            raise SyncError('workspace_outcome_unknown', retryable=True)
        destination.check()
        if any(destination.root.iterdir()):
            raise SyncError('invalid_workspace_destination')
        previous = dict(binding=binding, phase='reserved', cursor=0, total=0)
        private_json(journal, previous, durable=True)
    if (set(previous) != {'binding', 'phase', 'cursor', 'total'} or
            previous['binding'] != binding or
            previous['phase'] not in ('reserved', 'fetching', 'complete') or
            type(previous['cursor']) is not int or previous['cursor'] < 0 or
            type(previous['total']) is not int or not 0 <= previous['total'] <= MAX_SPOOL):
        raise SyncError('workspace_request_conflict')
    if previous['phase'] == 'complete':
        return fetch_receipt(binding)
    if readback:
        raise SyncError('workspace_pending', retryable=True)

    raw = destination.existing('manifest.json', binding['manifest_id'], MAX_MANIFEST)
    if raw is None:
        raw, generation = load_manifest()
        if type(generation) is not int or generation != binding['source_generation']:
            raise SyncError('manifest_mismatch')
        objects = manifest_objects(raw, binding['manifest_id'])
        # Record the generation check before exposing any manifest or object.
        previous['phase'] = 'fetching'
        previous['total'] = len(raw)
        private_json(journal, previous, durable=True)
        destination.publish('manifest.json', raw, binding['manifest_id'], MAX_MANIFEST)
    else:
        if previous['phase'] != 'fetching':
            raise SyncError('workspace_request_conflict')
        objects = manifest_objects(raw, binding['manifest_id'])
    object_dir = destination.root / 'objects'
    try:
        object_dir.mkdir(mode=0o700)
        from csl_sync_fs import make_private_directory
        if not make_private_directory(object_dir):
            raise SyncError('invalid_workspace_destination')
        flush_directory(destination.root)
    except FileExistsError:
        pass
    destination.check(objects=True)
    address = binding if 'provider' in binding else binding['session_id']
    cursor, total = fetch_batch(registry, address, destination, objects,
                                previous['cursor'], previous['total'])
    previous.update(cursor=cursor, total=total,
                    phase='complete' if cursor == len(objects) else 'fetching')
    private_json(journal, previous, durable=True)
    if previous['phase'] != 'complete':
        raise SyncError('workspace_pending', retryable=True)
    return fetch_receipt(binding)


def fetch_receipt(binding):
    return dict(request_id=binding['request_id'], request_sha256=binding['request_sha256'],
                manifest_id=binding['manifest_id'], result='fetched')


def retained(binding, load_manifest):
    """Check current retention without destination or historical journal access."""
    try:
        raw, generation = load_manifest()
    except SyncError as error:
        if error.status == 404 and error.code == 'not_found':
            raise SyncError('manifest_mismatch') from None
        raise
    if type(generation) is not int or generation != binding['source_generation']:
        raise SyncError('manifest_mismatch')
    manifest_objects(raw, binding['manifest_id'])
    return dict(request_id=binding['request_id'], request_sha256=binding['request_sha256'],
                manifest_id=binding['manifest_id'], result='retained')
