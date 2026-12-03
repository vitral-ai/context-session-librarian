"""Bounded busy retries on fixed, idempotent writer routes; synthetic HTTP only."""
import io
import json
import unittest
import urllib.error
from email.message import Message
from types import SimpleNamespace
from unittest.mock import patch

from csl_sync_http import HTTP, Registry, retry_after_seconds
from csl_sync_state import SyncError


class WriterBusyTests(unittest.TestCase):
    def setUp(self):
        self.clock = 0.0
        self.refreshes = 0
        self.waits, self.requests = [], []
        self.time = patch('csl_sync_http.time.monotonic', side_effect=lambda: self.clock)
        self.time.start(); self.addCleanup(self.time.stop)
        self.jitter = patch('csl_sync_http.random.uniform', return_value=0.25)
        self.jitter.start(); self.addCleanup(self.jitter.stop)
        self.http = HTTP(sleep=self.sleep)
        self.registry = Registry('https://fixture.example/v1',
                                 SimpleNamespace(access_token=lambda: 'synthetic'), http=self.http)

    def sleep(self, duration):
        self.waits.append(duration)
        self.clock += duration

    def serve(self, failures, *, code='account_busy', status=429, after=None, applied=False):
        def open_request(request, **options):
            self.requests.append((request.full_url, request.data, dict(request.header_items())))
            self.assertLessEqual(options['timeout'], 15)
            if len(self.requests) <= failures:
                headers = Message()
                if after is not None: headers['Retry-After'] = after
                raise urllib.error.HTTPError(request.full_url, status, 'fixture', headers,
                    io.BytesIO(json.dumps({'error': {'code': code}}).encode()))
            response = io.BytesIO(b'{"state":"released"}')
            return response
        self.http.opener.open = open_request

    def test_fixed_writer_routes_retry_same_body_and_key(self):
        for route in ('release', 'acquire', 'handoff/release', 'handoff/acquire'):
            with self.subTest(route=route):
                self.requests.clear(); self.waits.clear(); self.clock = 0
                self.serve(2, after='2')
                body = dict(request_id='fixed-id', expected_snapshot_id='snap', generation=3)
                result = self.registry.call('POST', '/sessions/ss_fixture/writer/' + route,
                                            body=body, key='fixed-id')
                self.assertEqual(result['state'], 'released')
                self.assertEqual(self.requests, [self.requests[0]] * 3)
                self.assertEqual(self.waits, [2.25, 2.25])

    def test_release_without_key_retries_and_exhaustion_is_clear_and_bounded(self):
        self.serve(100)
        with self.assertRaises(SyncError) as caught:
            self.registry.call('POST', '/sessions/ss_fixture/writer/release',
                               body={'generation': 0, 'expected_snapshot_id': 'same'})
        self.assertEqual(caught.exception.code, 'account_busy')
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(len(self.requests), 8)
        self.assertEqual(self.requests, [self.requests[0]] * 8)
        self.assertLessEqual(self.clock, 45)

    def test_retry_after_beyond_budget_returns_without_early_retry(self):
        self.serve(100, after='60')
        with self.assertRaises(SyncError) as caught:
            self.registry.call('POST', '/sessions/ss_fixture/writer/release', body={})
        self.assertEqual(caught.exception.retry_after, 60)
        self.assertEqual(len(self.requests), 1)
        self.assertFalse(self.waits)

    def test_request_execution_time_counts_against_budget(self):
        self.serve(100, after='10')
        original = self.http.opener.open
        def slow(*args, **kwargs):
            self.clock += 15
            return original(*args, **kwargs)
        self.http.opener.open = slow
        with self.assertRaisesRegex(SyncError, 'account_busy'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/release', body={})
        self.assertEqual(len(self.requests), 2)
        self.assertLessEqual(self.clock, 45)

    def test_non_busy_errors_and_non_writer_posts_do_not_enter_busy_loop(self):
        for path, code, status in (
            ('/sessions/ss_fixture/writer/release', 'revision_conflict', 409),
            ('/sessions/ss_fixture/writer/release', 'account_busy', 503),
            ('/sessions/ss_fixture/workspace/manifests', 'account_busy', 429)):
            with self.subTest(path=path, status=status):
                self.requests.clear(); self.waits.clear()
                self.serve(100, code=code, status=status)
                with self.assertRaises(SyncError): self.registry.call('POST', path, body={})
                self.assertEqual(len(self.requests), 1)
                self.assertFalse(self.waits)

    def sequence(self, replies, *, refresh_seconds=0):
        self.registry.tokens = SimpleNamespace(access_token=lambda **kw: self.token(kw, refresh_seconds))
        def open_request(request, **options):
            self.requests.append((request.full_url, request.data, dict(request.header_items())))
            status, code, after = replies[min(len(self.requests)-1, len(replies)-1)]
            if status == 200:
                return io.BytesIO(b'{"state":"released"}')
            headers = Message()
            headers['Retry-After'] = str(after)
            raise urllib.error.HTTPError(request.full_url, status, 'fixture', headers,
                io.BytesIO(json.dumps({'error': {'code': code}}).encode()))
        self.http.opener.open = open_request

    def token(self, options, refresh_seconds):
        if options.get('force_refresh'):
            self.refreshes += 1
            self.clock += refresh_seconds
        return 'synthetic'

    def test_mixed_generic_and_busy_share_eight_attempts(self):
        self.sequence([(503, 'unavailable', 1)]*2 + [(429, 'account_busy', 1)]*8)
        with self.assertRaisesRegex(SyncError, 'account_busy'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/acquire', body={}, key='same')
        self.assertEqual(len(self.requests), 8)
        self.assertEqual(self.requests, [self.requests[0]]*8)

    def test_refresh_and_busy_share_attempt_and_time_budget(self):
        self.sequence([(429, 'account_busy', 5)]*4 + [(401, 'unauthenticated', 0)] +
                      [(429, 'account_busy', 5)]*8)
        with self.assertRaisesRegex(SyncError, 'account_busy'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/acquire', body={}, key='same')
        self.assertEqual(len(self.requests), 8)
        self.assertLessEqual(self.clock, 45)
        self.assertEqual(self.requests, [self.requests[0]]*8)

    def test_refresh_elapsed_time_does_not_reset_deadline(self):
        self.sequence([(429, 'account_busy', 10), (401, 'unauthenticated', 0),
                       (429, 'account_busy', 10)], refresh_seconds=30)
        with self.assertRaisesRegex(SyncError, 'account_busy'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/acquire', body={}, key='same')
        self.assertEqual(len(self.requests), 3)
        self.assertLessEqual(self.clock, 45)

    def test_credential_rotation_can_finish_after_admission_window_without_retry(self):
        self.sequence([(429, 'account_busy', 44), (401, 'unauthenticated', 0),
                       (200, '', 0)], refresh_seconds=5)
        with self.assertRaisesRegex(SyncError, 'unauthenticated'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/acquire', body={}, key='same')
        self.assertEqual(self.clock, 49.25)
        self.assertEqual(self.refreshes, 1)
        self.assertEqual(len(self.requests), 2)  # no late third submission

    def test_last_submission_401_never_refreshes(self):
        self.sequence([(429, 'account_busy', 1)]*7 + [(401, 'unauthenticated', 0)],
                      refresh_seconds=5)
        with self.assertRaisesRegex(SyncError, 'unauthenticated'):
            self.registry.call('POST', '/sessions/ss_fixture/writer/acquire', body={}, key='same')
        self.assertEqual(len(self.requests), 8)
        self.assertEqual(self.refreshes, 0)

    def test_explicit_writer_preflight_read_uses_busy_policy(self):
        self.serve(4, after='1')
        self.registry.call('GET', '/sessions/ss_fixture', writer_busy=True)
        self.assertEqual(len(self.requests), 5)
        self.assertEqual(self.requests, [self.requests[0]]*5)

    def test_http_date_and_invalid_retry_after(self):
        with patch('csl_sync_http.time.time', return_value=0):
            self.assertEqual(retry_after_seconds('Thu, 01 Jan 1970 00:00:05 GMT'), 5)
        for value in (None, 'NaN', '-5', 'not a date'):
            self.assertIsNone(retry_after_seconds(value))


if __name__ == '__main__':
    unittest.main()
