import unittest

from csl_sync_state import SyncError
from csl_workspace_response import failure, validate


class WorkspaceResponseTests(unittest.TestCase):
    def test_unknown_error_preserves_request_without_relaying_details(self):
        request = dict(request_id='fixture', request_sha256='a' * 64)
        receipt = failure(request, SyncError('arbitrary_server_detail'))
        self.assertEqual(receipt, dict(request_id='fixture', digest='a' * 64,
                                       error='unresolved', retryable=True))
        self.assertEqual(failure(request, SyncError('writer_fenced'))['retryable'], False)
        self.assertEqual(failure(request, SyncError('writer_watch_changed'))['error'],
                         'collector_not_running')

    def test_worker_receipt_never_exposes_extra_fields_or_wrong_request(self):
        request = dict(request_id='fixture', request_sha256='a' * 64,
                       manifest_id='b' * 64)
        receipt = dict(request_id='fixture', request_sha256='a' * 64,
                       manifest_id='b' * 64, result='fetched')
        self.assertEqual(validate(request, receipt), receipt)
        for bad in (dict(receipt, token='must never leave worker'),
                    dict(receipt, request_id='different'),
                    dict(receipt, request_sha256='c' * 64),
                    dict(receipt, manifest_id='d' * 64)):
            with self.assertRaises(SyncError):
                validate(request, bad)

    def test_publish_success_requires_closed_typed_receipt(self):
        request = dict(request_id='fixture', request_sha256='a' * 64)
        receipt = dict(request_id='fixture', digest='a' * 64,
                       manifest_id='b' * 64, result='committed', generation=0,
                       committed_at='2026-12-03T02:00:00Z')
        self.assertEqual(validate(request, receipt), receipt)
        for bad in (dict(receipt, generation=True),
                    dict(receipt, committed_at='2026-12-03'),
                    dict(receipt, result='fetched')):
            with self.assertRaises(SyncError):
                validate(request, bad)

    def test_fetch_success_and_all_errors_preserve_host_decoder_identity(self):
        from csl_workspace_fetch import fetch_receipt
        request = dict(request_id='fixture', request_sha256='a'*64, manifest_id='b'*64)
        for reply in (fetch_receipt(request), failure(request, SyncError('manifest_mismatch')),
                      failure(request, SyncError('registry_unavailable', retryable=True))):
            with self.subTest(reply=reply):
                self.assertEqual(reply['request_id'], request['request_id'])
                self.assertEqual(reply['request_sha256'], request['request_sha256'])
                self.assertEqual(reply['manifest_id'], request['manifest_id'])
                self.assertNotIn('digest', reply)
                self.assertEqual(validate(request, reply), reply)
        bad = failure(request, SyncError('manifest_mismatch'))
        del bad['manifest_id']
        with self.assertRaises(SyncError): validate(request, bad)

    def test_stale_parent_has_validated_head_or_remains_unresolved(self):
        request = dict(request_id='fixture', request_sha256='a'*64)
        for head in ('b'*64, 'none', None, '', 'private server text', ['b'*64]):
            error = SyncError('workspace_head_moved')
            error.workspace_head = head
            answer = failure(request, error)
            if head in ('b'*64, 'none'):
                self.assertEqual(answer['head'], head)
                self.assertEqual(answer['error'], 'workspace_head_moved')
                self.assertFalse(answer['retryable'])
            else:
                self.assertNotIn('head', answer)
                self.assertEqual(answer['error'], 'unresolved')
                self.assertTrue(answer['retryable'])
            self.assertEqual(validate(request, answer), answer)
        for bad in (dict(answer, head='secret'), dict(answer, error='arbitrary'),
                    dict(answer, retryable=1), dict(answer, digest='d'*64)):
            with self.assertRaises(SyncError): validate(request, bad)
