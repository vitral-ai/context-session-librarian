"""Bounded Host-owned workspace spool; no credentials or caller-selected URLs."""
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import uuid

from csl_canonical import strict_json
from csl_sync_fs import WINDOWS, open_read, private_file, reparse
from csl_sync_state import SyncError

MAX_OBJECT = 8 * 1024**2
MAX_MANIFEST = 8 * 1024**2
MAX_PUBLISH = 32 * 1024**2
MAX_OBJECTS = 200_000
MAX_SPOOL = 20 * 1024**3
REQUIRED = {'v', 'request_id', 'provider', 'native_id', 'host_id', 'keeper_id',
            'manifest_id', 'parent', 'objects', 'spooled', 'created_at', 'digest'}
OPTIONAL = {'device_id', 'generation', 'pin'}


def sha(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def canonical_uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def request_digest(value):
    # Shared with Host publishDigest. Timestamps describe spool creation, not
    # operation identity; absence of an optional field differs from JSON null.
    fields = {k: v for k, v in value.items() if k not in ('digest', 'created_at')}
    raw = json.dumps(fields, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                     allow_nan=False).encode('ascii')
    return hashlib.sha256(raw).hexdigest()


def validate_publish(value):
    try:
        if (not isinstance(value, dict) or not REQUIRED <= set(value) <= REQUIRED | OPTIONAL or
                type(value['v']) is not int or value['v'] != 1 or
                value['provider'] not in ('codex', 'claude') or
                not all(canonical_uuid(value[k]) for k in ('request_id', 'native_id')) or
                not isinstance(value['host_id'], str) or
                re.fullmatch('host-[0-9a-f]{16}', value['host_id']) is None or
                not isinstance(value['keeper_id'], str) or
                not value['keeper_id'].startswith('live-') or
                not canonical_uuid(value['keeper_id'][5:]) or
                not sha(value['manifest_id']) or not sha(value['digest']) or
                not (value['parent'] == 'none' or sha(value['parent']))):
            raise ValueError()
        for key in ('objects', 'spooled'):
            items = value[key]
            if (not isinstance(items, list) or len(items) > MAX_OBJECTS or
                    any(not sha(v) for v in items) or len(set(items)) != len(items)):
                raise ValueError()
        if not set(value['spooled']) <= set(value['objects']):
            raise ValueError()
        if ('device_id' in value) != ('generation' in value):
            raise ValueError()
        if 'device_id' in value and (not canonical_uuid(value['device_id']) or
                type(value['generation']) is not int or not 0 <= value['generation'] < 2**63):
            raise ValueError()
        if 'pin' in value and value['pin'] not in (None, 'move'):
            raise ValueError()
        if (not isinstance(value['created_at'], str) or not value['created_at'].endswith('Z') or
                len(value['created_at']) > 40):
            raise ValueError()
        datetime.fromisoformat(value['created_at'].replace('Z', '+00:00'))
        if request_digest(value) != value['digest']:
            raise ValueError()
        return value
    except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
        raise SyncError('invalid_workspace_spool') from None


def private_directory(path):
    info = path.lstat()
    if reparse(path) or not stat.S_ISDIR(info.st_mode):
        raise SyncError('invalid_workspace_spool')
    if WINDOWS:
        from csl_sync_fs import is_private
        if not is_private(path):
            raise SyncError('invalid_workspace_spool')
    elif info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise SyncError('invalid_workspace_spool')


class Spool:
    """Read only the fixed installed Host subtree and hash the opened bytes.

    Large object verification is lazy: an upload batch reads only its selected
    objects. The caller must bind this metadata to its durable operation before
    effects and retain the same request across unfinished batches.
    """
    def __init__(self, host_home, provider, native_id, request_id):
        if provider not in ('codex', 'claude') or not all(map(canonical_uuid, (native_id, request_id))):
            raise SyncError('invalid_workspace_spool')
        home = Path(host_home)
        if not home.is_absolute() or home.resolve() != home:
            raise SyncError('invalid_workspace_spool')
        self.root = home / 'workspace-spool' / native_id / request_id
        self.home = home
        try:
            self.check_directories()
            self.publish_bytes = self.read('publish.json', MAX_PUBLISH)
            self.publish = validate_publish(strict_json(self.publish_bytes))
            if any(self.publish[k] != v for k, v in
                   (('provider', provider), ('native_id', native_id), ('request_id', request_id))):
                raise SyncError('invalid_workspace_spool')
            self.manifest = self.read('manifest.json', MAX_MANIFEST,
                                      expected=self.publish['manifest_id'])
            manifest = strict_json(self.manifest)
            if (not isinstance(manifest, dict) or
                    manifest.get('format') != 'vitral-workspace/1' or
                    type(manifest.get('logical_bytes')) is not int or
                    manifest['logical_bytes'] < 0 or
                    not isinstance(manifest.get('excluded', []), list) or
                    any(not isinstance(item, str) for item in manifest.get('excluded', [])) or
                    not isinstance(manifest.get('objects'), list) or
                    len(manifest['objects']) != len(self.publish['objects']) or
                    any(not sha(item) for item in manifest['objects']) or
                    set(manifest['objects']) != set(self.publish['objects'])):
                raise SyncError('invalid_workspace_spool')
            self.logical_bytes = manifest['logical_bytes']
        except (OSError, ValueError, UnicodeError, RecursionError):
            raise SyncError('invalid_workspace_spool') from None

    def check_directories(self, *, objects=False):
        current = self.home
        private_directory(current)
        for component in self.root.relative_to(self.home).parts:
            current = current / component
            private_directory(current)
        if objects:
            private_directory(self.root / 'objects')

    def read(self, name, limit, *, expected=None):
        self.check_directories(objects=name.startswith('objects/'))
        path = self.root / name
        with os.fdopen(open_read(path), 'rb') as source:
            info = os.fstat(source.fileno())
            if not private_file(path, info) or info.st_nlink != 1 or info.st_size > limit:
                raise SyncError('invalid_workspace_spool')
            data = source.read(limit + 1)
            after = os.fstat(source.fileno())
            if (len(data) > limit or len(data) != info.st_size or
                    (info.st_size, info.st_mtime_ns, info.st_ctime_ns) !=
                    (after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
                raise SyncError('invalid_workspace_spool')
        self.check_directories(objects=name.startswith('objects/'))
        if expected is not None and hashlib.sha256(data).hexdigest() != expected:
            raise SyncError('invalid_workspace_spool')
        return data

    def object(self, identifier):
        if not sha(identifier) or identifier not in self.publish['spooled']:
            raise SyncError('workspace_objects_missing')
        try:
            data = self.read('objects/' + identifier, MAX_OBJECT, expected=identifier)
            if not data:
                raise SyncError('invalid_workspace_spool')
            return data
        except OSError:
            raise SyncError('invalid_workspace_spool') from None

    def inventory_bytes(self):
        """Bound the ready spool without reading all packs into memory.

        Each actual upload still opens, bounds and hashes its own bytes. This
        scan does not turn metadata into an authorization to upload other data.
        """
        total = len(self.manifest) + len(self.publish_bytes)
        self.check_directories(objects=True)
        try:
            for identifier in self.publish['spooled']:
                path = self.root / 'objects' / identifier
                info = path.lstat()
                if (reparse(path) or not private_file(path, info) or
                        info.st_nlink != 1 or not 1 <= info.st_size <= MAX_OBJECT):
                    raise SyncError('invalid_workspace_spool')
                total += info.st_size
                if total > MAX_SPOOL:
                    raise SyncError('workspace_spool_limit')
            self.check_directories(objects=True)
            if total > MAX_SPOOL:
                raise SyncError('workspace_spool_limit')
            return total
        except OSError:
            raise SyncError('invalid_workspace_spool') from None
