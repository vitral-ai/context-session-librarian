import unittest

from csl_sync_state import SyncError
from csl_workspace_commitment import operation_digest


class WorkspaceCommitmentTests(unittest.TestCase):
    def setUp(self):
        self.binding = dict(account_id='owner-fixture', session_id='ss_' + '1' * 64,
            device_id='00000000-0000-4000-8000-000000000001', generation=0,
            request_id='00000000-0000-4000-8000-000000000002', parent='none', pin=True,
            manifest_id='f55405330e9a88fb900c4ba51fb179dffc71a103af9e620ac71bc8a4dcb7f9d8')

    def test_shared_backend_provisional_g0_vector(self):
        self.assertEqual(operation_digest('commit', self.binding),
            '962030f5230ce582f1b7d6778e162d942ee9d8ce00694a0ee13a6713e26a6166')

    def test_every_authority_and_content_field_changes_commitment(self):
        expected = operation_digest('commit', self.binding)
        for field, value in dict(account_id='another-owner', session_id='ss_other',
                device_id='00000000-0000-4000-8000-000000000003', generation=1,
                request_id='00000000-0000-4000-8000-000000000004', parent='a' * 64,
                pin=False, manifest_id='b' * 64).items():
            with self.subTest(field=field):
                self.assertNotEqual(operation_digest('commit',
                    dict(self.binding, **{field: value})), expected)
        # Host-only inventory and timestamp do not enter the server tuple.
        self.assertEqual(operation_digest('commit', dict(self.binding,
            host_digest='c' * 64, created_at='2026-12-03T03:00:00Z')), expected)

    def test_pin_requires_exact_head_and_move_retention(self):
        for changes in ({}, {'parent': 'a' * 64},
                        {'parent': self.binding['manifest_id'], 'pin': False}):
            with self.subTest(changes=changes), self.assertRaises(SyncError):
                operation_digest('pin', dict(self.binding, **changes))
        binding = dict(self.binding, parent=self.binding['manifest_id'])
        self.assertNotEqual(operation_digest('pin', binding),
                            operation_digest('commit', binding))

    def test_missing_identity_and_noncanonical_generation_refuse(self):
        for changes in ({'session_id': None}, {'account_id': ''}, {'generation': True},
                        {'generation': -1}, {'generation': '0'}):
            with self.subTest(changes=changes), self.assertRaises(SyncError):
                operation_digest('commit', dict(self.binding, **changes))
