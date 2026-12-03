import unittest
import tempfile
from pathlib import Path
from types import SimpleNamespace

from csl_sync_state import SyncError
from csl_workspace import validate_fetch
from csl_workspace_spool import request_digest
from csl_workspace_receipt import validate, lookup, host_response
from csl_workspace_publish import advance
from csl_sync_state import read_private_json
from csl_workspace_worker import check_profile


class WorkspaceReceiptTests(unittest.TestCase):
    def setUp(self):
        self.binding = dict(request_id='11111111-2222-4333-8444-555555555555',
            request_sha256='a' * 64, session_id='ss_fixture', device_id='device_fixture',
            generation=0, parent='none', manifest_id='b' * 64, pin=False)
        self.receipt = dict(self.binding, result='committed', committed_at='2026-12-03T02:00:00Z')
        self.binding['host_sha256'] = 'c' * 64

    def test_every_receipt_field_matches_frozen_intent(self):
        self.assertEqual(validate(self.receipt, self.binding), self.receipt)
        for field in self.receipt:
            with self.subTest(field=field), self.assertRaises(SyncError):
                validate(dict(self.receipt, **{field: 'different'}), self.binding)
        for changes in ({'generation': False}, {'result': 'pending'},
                        {'committed_at': '2026-12-03T02:00:00'}, {'extra': 1}):
            with self.subTest(changes=changes), self.assertRaises(SyncError):
                validate(dict(self.receipt, **changes), self.binding)

    def test_documented_ambient_metadata_does_not_change_durable_receipt(self):
        ambient = dict(self.receipt, server_time='2026-12-03T03:30:00Z')
        self.assertEqual(validate(ambient, self.binding), self.receipt)
        self.assertNotIn('server_time', validate(ambient, self.binding))
        self.assertIn('server_time', ambient)  # Caller input is not mutated.
        for change in ({'unexpected': 'extra'}, {'generation': 1}, {'pin': 0}):
            with self.subTest(change=change), self.assertRaises(SyncError):
                validate(dict(ambient, **change), self.binding)

    def test_exact_readback_never_uses_head_or_republishes(self):
        calls = []
        receipt = self.receipt
        class Registry:
            def call(self, method, path):
                calls.append((method, path))
                return receipt
        found = lookup(Registry(), self.binding)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0], ('GET', '/sessions/ss_fixture/workspace/requests/' +
            self.binding['request_id'] + '?request_sha256=' + 'a' * 64))
        answer = host_response(found, self.binding)
        self.assertEqual(answer['digest'], 'c' * 64)
        self.assertEqual(answer['manifest_id'], 'b' * 64)
        self.assertNotIn('device_id', answer)

    def test_absent_and_unavailable_lookup_are_distinct(self):
        class Registry:
            status = 404
            def call(self, *args):
                raise SyncError('http_error', status=self.status, retryable=self.status == 503)
        registry = Registry()
        self.assertIsNone(lookup(registry, self.binding))
        registry.status = 503
        with self.assertRaises(SyncError) as error:
            lookup(registry, self.binding)
        self.assertTrue(error.exception.retryable)

    def test_fetch_commitment_excludes_only_watcher_incarnation(self):
        value = dict(v=1, request_id=self.binding['request_id'], provider='codex',
            native_id='019a0000-0000-7000-8000-000000000001', manifest_id='b' * 64,
            source_generation=3)
        request = {key: item for key, item in value.items() if key != 'v'}
        request.update(schema_version=1, expected_watch_pid=123, expected_watch_birth=['linux', 10],
                       action='fetch', request_sha256=request_digest(value))
        self.assertEqual(validate_fetch(request), request)
        self.assertEqual(validate_fetch(dict(request, expected_watch_pid=124)),
                         dict(request, expected_watch_pid=124))
        for changes in ({'source_generation': 4}, {'source_generation': True},
                        {'manifest_id': 'c' * 64}, {'into_dir': '/tmp/arbitrary'}):
            with self.subTest(changes=changes), self.assertRaises(SyncError):
                validate_fetch(dict(request, **changes))

    def test_lost_commit_ack_recovers_without_new_pin_or_upload(self):
        binding = self.binding
        committed = self.receipt
        class Registry:
            receipt = None
            calls = []
            def call(self, method, path, **kwargs):
                self.calls.append((method, path, kwargs))
                if method == 'GET':
                    if self.receipt is None:
                        raise SyncError('not_found', status=404)
                    return self.receipt
                if path.endswith('/manifests'):
                    self.receipt = committed
                    raise SyncError('network_error', retryable=True)
                raise AssertionError('unexpected upload on exact retry')
        spool = SimpleNamespace(publish=dict(request_id=binding['request_id'],
            digest=binding['host_sha256'], manifest_id=binding['manifest_id'],
            parent=binding['parent'], objects=[], spooled=[]),
            manifest=b'synthetic manifest', inventory_bytes=lambda: 0)
        registry = Registry()
        with tempfile.TemporaryDirectory() as directory:
            journal = Path(directory) / 'intent.json'
            with self.assertRaises(SyncError):
                advance(registry, spool, binding, journal)
            self.assertEqual(read_private_json(journal)['phase'], 'committing')
            reply = advance(registry, spool, binding, journal, readback=True)
            self.assertEqual(reply['result'], 'committed')
            self.assertEqual(len([x for x in registry.calls if x[0] == 'POST']), 1)
            post = next(x for x in registry.calls if x[0] == 'POST')
            self.assertNotIn('X-Vitral-Session-Writer', post[2]['headers'])
            self.assertEqual(post[2]['headers']['X-Vitral-Workspace-Request-SHA256'], 'a' * 64)
            self.assertEqual(post[2]['key'], binding['request_id'])
            # A completed request stays the same receipt after mutable head moves.
            before = len(registry.calls)
            self.assertEqual(advance(registry, spool, binding, journal), reply)
            self.assertEqual(len(registry.calls), before)
            with self.assertRaises(SyncError):
                advance(registry, spool, dict(binding, device_id='new-device'), journal)

    def test_pending_profile_cannot_change_account_device_or_endpoint(self):
        binding = dict(account_id='this-account', device_id='this-device', endpoint='https://registry.test/v1')
        check_profile(binding, **binding)
        for key in binding:
            with self.subTest(key=key), self.assertRaises(SyncError):
                check_profile(binding, **dict(binding, **{key:'other'}))
