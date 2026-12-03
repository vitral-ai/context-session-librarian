import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from csl_sync_state import SyncError
from csl_workspace_fetch import Destination, advance, fetch_batch, manifest_objects


class WorkspaceFetchTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name).resolve()
        self.root = self.home / 'workspace-fetch' / '019a0000-0000-7000-8000-000000000001' / '11111111-2222-4333-8444-555555555555'
        (self.root / 'objects').mkdir(parents=True, mode=0o700)
        for path in (self.home, self.root.parent.parent, self.root.parent, self.root):
            path.chmod(0o700)
        self.destination = Destination(self.home, self.root.parent.name, self.root.name)
        self.raw = b'synthetic restored workspace'
        self.sha = hashlib.sha256(self.raw).hexdigest()

    def test_retry_reuses_only_hash_verified_file(self):
        raw = self.raw
        calls = []
        class Registry:
            def download(self, path, sink, limit):
                calls.append(path)
                sink.write(raw)
        registry = Registry()
        cursor, total = fetch_batch(registry, 'ss_fixture', self.destination, [self.sha], 0, 0)
        self.assertEqual((cursor, total), (1, len(raw)))
        self.assertEqual((self.root / 'objects' / self.sha).read_bytes(), raw)
        # Crash before cursor publication: verify the existing bytes, no GET.
        self.assertEqual(fetch_batch(registry, 'ss_fixture', self.destination, [self.sha], 0, 0),
                         (1, len(raw)))
        self.assertEqual(len(calls), 1)
        (self.root / 'objects' / self.sha).write_bytes(b'changed')
        with self.assertRaises(SyncError):
            fetch_batch(registry, 'ss_fixture', self.destination, [self.sha], 0, 0)

    def test_wrong_download_never_becomes_object(self):
        class Registry:
            def download(self, path, sink, limit):
                sink.write(b'wrong bytes')
        with self.assertRaises(SyncError):
            fetch_batch(Registry(), 'ss_fixture', self.destination, [self.sha], 0, 0)
        self.assertFalse((self.root / 'objects' / self.sha).exists())

    def test_empty_download_never_becomes_object_even_with_matching_hash(self):
        identifier = hashlib.sha256(b'').hexdigest()
        class Registry:
            def download(self, path, sink, limit):
                pass
        with self.assertRaises(SyncError):
            fetch_batch(Registry(), 'ss_fixture', self.destination, [identifier], 0, 0)
        self.assertFalse((self.root / 'objects' / identifier).exists())

    def test_manifest_hash_and_object_inventory_are_both_required(self):
        value = dict(format='vitral-workspace/1', objects=[self.sha], logical_bytes=30, excluded=[])
        raw = json.dumps(value).encode()
        self.assertEqual(manifest_objects(raw, hashlib.sha256(raw).hexdigest()), [self.sha])
        for wrong in (dict(value, objects=[self.sha, self.sha]),
                      dict(value, objects=['../escape']), dict(value, logical_bytes=True)):
            raw = json.dumps(wrong).encode()
            with self.assertRaises(SyncError):
                manifest_objects(raw, hashlib.sha256(raw).hexdigest())

    def test_no_caller_path_or_missing_private_destination(self):
        with self.assertRaises(SyncError):
            Destination(self.home, '../escape', self.root.name)
        with self.assertRaises(SyncError):
            self.destination.publish('../outside', self.raw, self.sha, 1024)
        self.assertFalse((self.root.parent / 'outside').exists())

    def test_durable_fetch_reuses_verified_bytes_after_lost_object_reply(self):
        (self.root / 'objects').rmdir()
        manifest = json.dumps(dict(format='vitral-workspace/1', objects=[self.sha],
                                   logical_bytes=len(self.raw), excluded=[])).encode()
        binding = dict(account_id='fixture', endpoint='https://issuer.invalid',
                       session_id='ss_fixture', request_id=self.root.name,
                       request_sha256='a' * 64, manifest_id=hashlib.sha256(manifest).hexdigest(),
                       source_generation=3)
        journal = self.home / 'fetch-intent.json'
        raw = self.raw
        calls = []
        class Registry:
            def download(self, path, sink, limit):
                calls.append(path)
                if len(calls) == 1:
                    raise SyncError('network_error', retryable=True)
                sink.write(raw)
        registry = Registry()
        with self.assertRaises(SyncError):
            advance(registry, self.destination, binding, journal, lambda: (manifest, 3))
        before = sorted(p.name for p in self.root.iterdir())
        with self.assertRaises(SyncError):
            advance(registry, self.destination, binding, journal, None, readback=True)
        self.assertEqual(before, sorted(p.name for p in self.root.iterdir()))
        receipt = advance(registry, self.destination, binding, journal, None)
        self.assertEqual(receipt['result'], 'fetched')
        self.assertEqual(advance(registry, self.destination, binding, journal, None,
                                 readback=True), receipt)
        self.assertEqual(len(calls), 2)
        with self.assertRaises(SyncError):
            advance(registry, self.destination, dict(binding, source_generation=4), journal,
                    None, readback=True)

    def test_wrong_retained_generation_and_nonempty_destination_refuse(self):
        (self.root / 'objects').rmdir()
        manifest = json.dumps(dict(format='vitral-workspace/1', objects=[],
                                   logical_bytes=0, excluded=[])).encode()
        binding = dict(session_id='ss_fixture', request_id=self.root.name,
                       request_sha256='a' * 64, manifest_id=hashlib.sha256(manifest).hexdigest(),
                       source_generation=3)
        with self.assertRaises(SyncError):
            advance(None, self.destination, binding, self.home / 'intent.json',
                    lambda: (manifest, 4))
        self.assertEqual(list(self.root.iterdir()), [])
        (self.root / 'foreign').write_bytes(b'owned by Host')
        with self.assertRaises(SyncError):
            advance(None, self.destination, binding, self.home / 'other-intent.json',
                    lambda: (manifest, 3))
