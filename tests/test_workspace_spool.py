import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from csl_sync_state import SyncError
from csl_workspace_spool import Spool, request_digest
from csl_workspace import check_spool, validate_push
from csl_workspace_upload import upload_batch


NATIVE = '019a0000-0000-7000-8000-000000000001'
REQUEST = '11111111-2222-4333-8444-555555555555'


class WorkspaceSpoolTests(unittest.TestCase):
    def test_host_digest_vector(self):
        # Frozen by Host TestSpoolRequestDigestVector at 02cc509b.
        value = dict(v=1, request_id=REQUEST, provider='codex', native_id=NATIVE,
                     host_id='host-abc', keeper_id='live-1', generation=3,
                     manifest_id='a' * 64, parent='none', objects=['b' * 64],
                     spooled=['b' * 64])
        self.assertEqual(request_digest(value),
                         'dd76d363e9622d74580ffdb15a22d90223b46cb9102cd850220bdd629e7d7cd8')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name).resolve()
        self.root = self.home / 'workspace-spool' / NATIVE / REQUEST
        (self.root / 'objects').mkdir(parents=True, mode=0o700)
        for p in (self.home, self.home / 'workspace-spool', self.root.parent, self.root):
            p.chmod(0o700)
        self.data = b'synthetic workspace bytes'
        self.identifier = hashlib.sha256(self.data).hexdigest()
        self.manifest = json.dumps(dict(format='vitral-workspace/1',
            objects=[self.identifier], logical_bytes=len(self.data), excluded=[])).encode()
        self.value = dict(v=1, request_id=REQUEST, provider='codex', native_id=NATIVE,
                          host_id='host-0123456789abcdef', keeper_id='live-' + NATIVE,
                          manifest_id=hashlib.sha256(self.manifest).hexdigest(), parent='none',
                          objects=[self.identifier], spooled=[self.identifier],
                          created_at='2026-12-03T02:00:00Z')
        self.write('manifest.json', self.manifest)
        self.write('objects/' + self.identifier, self.data)
        self.ready()

    def write(self, name, data):
        path = self.root / name
        path.write_bytes(data)
        path.chmod(0o600)

    def ready(self):
        self.value['digest'] = request_digest(self.value)
        self.write('publish.json', json.dumps(self.value).encode())

    def spool(self):
        return Spool(self.home, 'codex', NATIVE, REQUEST)

    def test_read_exact_opened_pack(self):
        spool = self.spool()
        self.assertEqual(spool.inventory_bytes(),
                         len(self.manifest) + len(spool.publish_bytes) + len(self.data))
        self.assertEqual(spool.object(self.identifier), self.data)
        self.write('objects/' + self.identifier, b'x' * len(self.data))
        with self.assertRaises(SyncError):
            spool.object(self.identifier)

    def test_reference_envelope_binds_exact_ready_spool(self):
        request = dict(schema_version=1, expected_watch_pid=42,
                       expected_watch_birth=['linux', 123, 456], provider='codex',
                       native_id=NATIVE, request_id=REQUEST,
                       request_sha256=self.value['digest'], action='publish')
        check_spool(validate_push(request), self.spool())
        for extra in ({'path': str(self.root)}, {'authorization': 'synthetic'},
                      {'expected_watch_pid': True}, {'expected_watch_birth': [True]},
                      {'request_sha256': 'not-a-digest'}, {'action': 'acquire'}):
            with self.subTest(extra=extra), self.assertRaises(SyncError):
                validate_push({**request, **extra})
        for field, value in (('request_sha256', 'f' * 64), ('native_id', REQUEST)):
            with self.subTest(field=field), self.assertRaises(SyncError) as error:
                check_spool(validate_push({**request, field: value}), self.spool())
            self.assertEqual(error.exception.code, 'workspace_request_conflict')

    def test_changed_manifest_and_duplicate_request_keys_refuse(self):
        self.write('manifest.json', b'{}')
        with self.assertRaises(SyncError):
            self.spool()
        self.write('manifest.json', self.manifest)
        raw = json.dumps(self.value)
        self.write('publish.json', (raw[:-1] + ',"v":1}').encode())
        with self.assertRaises(SyncError):
            self.spool()

    def test_metadata_and_pack_bounds(self):
        with patch('csl_workspace_spool.MAX_PUBLISH', 16):
            with self.assertRaises(SyncError):
                self.spool()
        spool = self.spool()
        with patch('csl_workspace_spool.MAX_OBJECT', len(self.data) - 1):
            with self.assertRaises(SyncError):
                spool.object(self.identifier)
        with patch('csl_workspace_spool.MAX_SPOOL', len(self.manifest)):
            with self.assertRaises(SyncError) as error:
                spool.inventory_bytes()
            self.assertEqual(error.exception.code, 'workspace_spool_limit')

    def test_manifest_references_must_equal_publish_commitment(self):
        for ids in ([], [self.identifier, self.identifier], ['d' * 64]):
            manifest = json.dumps(dict(format='vitral-workspace/1', objects=ids,
                                       logical_bytes=0, excluded=[])).encode()
            self.value['manifest_id'] = hashlib.sha256(manifest).hexdigest()
            self.write('manifest.json', manifest)
            self.ready()
            with self.assertRaises(SyncError):
                self.spool()

    def test_lost_object_ack_rechecks_without_advancing_cursor(self):
        class Registry:
            def __init__(inner):
                inner.stored = set()
                inner.puts = 0

            def call(inner, method, path, *, body=None, binary=None, headers=None):
                self.assertEqual(headers, {'X-Vitral-Session-Writer': '3'})
                if method == 'POST':
                    return {'missing': [v for v in body['ids'] if v not in inner.stored]}
                self.assertEqual(binary, self.data)
                inner.stored.add(path.rsplit('/', 1)[1])
                inner.puts += 1
                raise SyncError('registry_unavailable', retryable=True)

        registry = Registry()
        spool = self.spool()
        headers = {'X-Vitral-Session-Writer': '3'}
        with self.assertRaises(SyncError):
            upload_batch(registry, 'ss_synthetic', spool, 0, headers)
        self.assertEqual(upload_batch(registry, 'ss_synthetic', spool, 0, headers), 1)
        self.assertEqual(registry.puts, 1)

    def test_a_slow_upload_stops_after_its_slice_but_always_stores_one_object(self):
        # .54: the collector's one slot is free between slices; a slow link
        # still makes durable progress, one whole object per call at least.
        import csl_workspace_upload as upload
        ids = [c * 64 for c in 'abc']
        class Spool:
            publish = {'objects': ids, 'spooled': ids}
            def object(inner, identifier): return b'x'
        clock = [0.0]
        class Registry:
            def __init__(inner): inner.puts = []; inner.stored = set()
            def call(inner, method, path, **kwargs):
                clock[0] += 11  # every call takes longer than a slice on this link
                if method == 'POST':
                    return {'missing': [i for i in ids if i not in inner.stored]}
                identifier = path.rsplit('/', 1)[1]
                inner.puts.append(identifier); inner.stored.add(identifier)
                return {'id': identifier, 'stored': True}
        registry = Registry()
        with patch.object(upload.time, 'monotonic', lambda: clock[0]):
            cursors = [upload_batch(registry, 'ss_synthetic', Spool(), 0, {}) for _ in range(3)]
        self.assertEqual(registry.puts, ids)          # one object per slice, none sent twice
        self.assertEqual(cursors, [0, 0, 3])          # the last slice finds nothing else missing
        fast, clock[0] = Registry(), 0.0
        with patch.object(upload.time, 'monotonic', lambda: 0.0):
            self.assertEqual(upload_batch(fast, 'ss_synthetic', Spool(), 0, {}), 3)
        self.assertEqual(fast.puts, ids)              # a fast link sends the whole batch at once

    def test_missing_response_cannot_request_uncommitted_pack(self):
        class Registry:
            def call(inner, method, path, **kwargs):
                self.assertEqual(method, 'POST')
                return {'missing': ['e' * 64]}
        with self.assertRaises(SyncError) as error:
            upload_batch(Registry(), 'ss_synthetic', self.spool(), 0, {})
        self.assertEqual(error.exception.code, 'invalid_server_response')

    def test_upload_ack_must_bind_object_and_typed_storage_result(self):
        identifier = self.identifier
        class Registry:
            response = None
            def call(inner, method, path, **kwargs):
                if method == 'POST':
                    return {'missing': [identifier], 'server_time': '2026-12-03T03:30:00Z'}
                return dict(inner.response, server_time='2026-12-03T03:30:00Z')
        registry = Registry()
        spool = self.spool()
        for reply in ({}, {'id': 'f' * 64, 'stored': True},
                      {'id': identifier, 'stored': 1},
                      {'id': identifier, 'stored': True, 'extra': 'unexpected'}):
            registry.response = reply
            with self.subTest(reply=reply), self.assertRaises(SyncError):
                upload_batch(registry, 'ss_synthetic', spool, 0, {})
        for newly_stored in (False, True):
            registry.response = {'id': identifier, 'stored': newly_stored}
            self.assertEqual(upload_batch(registry, 'ss_synthetic', spool, 0, {}), 1)

    def test_other_session_and_extra_spooled_object_refuse(self):
        self.value['native_id'] = REQUEST
        self.ready()
        with self.assertRaises(SyncError):
            self.spool()
        self.value['native_id'] = NATIVE
        self.value['spooled'].append('c' * 64)
        self.ready()
        with self.assertRaises(SyncError):
            self.spool()

    @unittest.skipIf(os.name == 'nt', 'Windows reparse fixture runs in native suite')
    def test_symlinked_object_and_directory_refuse(self):
        path = self.root / 'objects' / self.identifier
        path.unlink()
        target = self.home / 'outside'
        target.write_bytes(self.data)
        target.chmod(0o600)
        path.symlink_to(target)
        with self.assertRaises((SyncError, OSError)):
            self.spool().object(self.identifier)
        path.unlink()
        (self.root / 'objects').rmdir()
        (self.root / 'objects').symlink_to(self.home, target_is_directory=True)
        with self.assertRaises(SyncError):
            self.spool().object(self.identifier)
