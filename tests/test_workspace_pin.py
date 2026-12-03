"""A current-head retention request must not commit or settle another pin."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from csl_sync_state import SyncError, read_private_json
from csl_workspace_commitment import operation_digest, publish_action
from csl_workspace_worker import local_binding
from csl_workspace_publish import advance
from csl_workspace_receipt import validate


class WorkspacePinTests(unittest.TestCase):
    def setUp(self):
        self.publish = dict(provider='codex', native_id='019a0000-0000-7000-8000-000000000001',
            request_id='11111111-2222-4333-8444-555555555555', digest='a'*64,
            parent='b'*64, manifest_id='b'*64, pin='move', objects=['c'*64], spooled=[])

    def test_exact_shape_selects_pin_and_authenticated_pin_digest(self):
        self.assertEqual(publish_action(self.publish), 'pin')
        for change in ({'parent':'none'}, {'pin':None}, {'spooled':['c'*64]}):
            self.assertEqual(publish_action(dict(self.publish, **change)), 'commit')
        state = Mock(); state.get.return_value = 'device_fixture'
        state.session.return_value = {}
        registry = Mock(endpoint='https://fixture.invalid')
        registry.call.return_value = dict(state='saved', registry_session_id='ss_fixture')
        with patch('csl_sync_writer.write_headers', return_value={'X-Vitral-Session-Writer':'3'}):
            binding = local_binding(state, registry, self.publish, 'owner-fixture')
        self.assertEqual(binding['action'], 'pin')
        self.assertEqual(binding['request_sha256'], operation_digest('pin', binding))
        self.assertNotEqual(binding['request_sha256'], operation_digest('commit', binding))

    def test_pin_lost_ack_recovers_exact_receipt_without_commit_or_objects(self):
        binding = dict(account_id='owner-fixture', session_id='ss_fixture', device_id='device_fixture',
            generation=3, action='pin', parent='b'*64, manifest_id='b'*64, pin=True,
            request_id=self.publish['request_id'], host_sha256=self.publish['digest'])
        binding['request_sha256'] = operation_digest('pin', binding)
        receipt = {key:binding[key] for key in ('request_id','request_sha256','session_id',
            'device_id','generation','parent','manifest_id','pin')}
        receipt.update(result='pinned', committed_at='2026-12-03T02:00:00Z')
        calls = []
        class Registry:
            saved = None
            def call(self, method, path, **kwargs):
                calls.append((method, path, kwargs))
                if method == 'GET':
                    if self.saved is None: raise SyncError('workspace_request_unknown', status=404)
                    return self.saved
                self.saved = receipt
                self.assert_pin(method, path, kwargs)
                raise SyncError('network_error', retryable=True)
            def assert_pin(self, method, path, kwargs):
                if (method != 'POST' or not path.endswith('/pin') or
                        kwargs.get('body') != {'manifest_id':'b'*64} or 'binary' in kwargs):
                    raise AssertionError('unexpected commit/object request')
        spool = SimpleNamespace(publish=self.publish, manifest=b'fixture', inventory_bytes=lambda:0)
        with TemporaryDirectory() as root, patch('csl_workspace_publish.upload_batch',
                side_effect=AssertionError('pin must not upload')):
            journal = Path(root)/'intent.json'; registry = Registry()
            with self.assertRaises(SyncError): advance(registry, spool, binding, journal)
            self.assertEqual(read_private_json(journal)['binding']['action'], 'pin')
            answer = advance(registry, spool, binding, journal, readback=True)
            self.assertEqual(answer['result'], 'committed')
            self.assertEqual(answer['generation'],3)
            self.assertIs(answer['pin'],True)
            from csl_workspace_response import validate as host_validate
            request = dict(request_id=binding['request_id'], request_sha256=self.publish['digest'])
            self.assertEqual(host_validate(request, answer), answer)
            with self.assertRaises(SyncError):
                host_validate(request,dict(answer,pin=False))
            self.assertEqual(answer['digest'],self.publish['digest'])
            self.assertEqual(len([call for call in calls if call[0]=='POST']),1)
            post = next(call for call in calls if call[0]=='POST')
            self.assertEqual(post[2]['headers']['X-Vitral-Workspace-Request-SHA256'],
                             operation_digest('pin', binding))
            self.assertEqual(post[2]['key'],binding['request_id'])
            before=len(calls)
            self.assertEqual(advance(registry, spool, binding, journal),answer)
            self.assertEqual(len(calls),before)
        with self.assertRaises(SyncError): validate(dict(receipt,result='committed'),binding)
        with self.assertRaises(SyncError): validate(receipt,dict(binding,action='commit'))
