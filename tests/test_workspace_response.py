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
        receipt = dict(request_id='fixture', digest='a' * 64,
                       manifest_id='b' * 64, result='fetched')
        self.assertEqual(validate(request, receipt), receipt)
        for bad in (dict(receipt, token='must never leave worker'),
                    dict(receipt, request_id='different'),
                    dict(receipt, digest='c' * 64),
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
