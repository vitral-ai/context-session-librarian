"""Synthetic transport boundaries for rotating refresh; no real credentials."""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import urllib.request
import urllib.error

from csl_sync_auth import Tokens
from csl_sync_http import HTTP, NoRedirect, RequestNotSent, _HTTPHandler, _HTTPSHandler
from csl_sync_state import SyncError, private_json, read_private_json


class RefreshTransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csl-refresh-transport-')
        self.root = Path(self.tmp.name) / 'state'
        self.original = {'access_token': 'expired-fixture', 'refresh_token': 'rotating-fixture',
                         'expires_at': 0, 'refresh_state': 'ready', 'session_id': 'fixture'}
        self.http = HTTP()
        self.http.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect(), _HTTPHandler(), _HTTPSHandler())
        self.tokens = Tokens(self.root, {'client_id': 'fixture',
            'token_endpoint': 'https://fixture.invalid/token'}, http=self.http)
        private_json(self.tokens.path, self.original)
        self.original_bytes = self.tokens.path.read_bytes()

    def tearDown(self):
        self.tmp.cleanup()

    def assert_preserved(self):
        with self.assertRaises(RequestNotSent) as raised:
            self.tokens.access_token()
        self.assertTrue(raised.exception.retryable)
        self.assertEqual(self.tokens.path.read_bytes(), self.original_bytes)
        self.assertEqual(read_private_json(self.tokens.path), self.original)

    def test_dns_and_connect_failure_preserve_ready_over_long_outage(self):
        for failure in (socket.gaierror(-2, 'fixture DNS'), ConnectionRefusedError(),
                        TimeoutError(), OSError('fixture connect')):
            with self.subTest(failure=type(failure).__name__):
                with patch('socket.create_connection', side_effect=failure) as connect:
                    # Watcher passes can retry beyond the issuer's replay grace.
                    self.tokens.clock = lambda: 1000
                    self.assert_preserved()
                    self.tokens.clock = lambda: 2000
                    self.assert_preserved()
                    self.assertEqual(connect.call_count, 2)

    def test_tls_handshake_failure_before_http_preserves_ready(self):
        fake = Mock(spec=socket.socket)
        with patch('socket.create_connection', return_value=fake), \
             patch.object(ssl.SSLContext, 'wrap_socket', side_effect=ssl.SSLError('fixture handshake')):
            self.assert_preserved()
        fake.sendall.assert_not_called()

    def test_real_tcp_refusal_preserves_ready(self):
        # Reserve a loopback port without listening: connect must be refused.
        with socket.socket() as reserved:
            reserved.bind(('127.0.0.1', 0))
            self.tokens.config['token_endpoint'] = 'http://127.0.0.1:%s/token' % reserved.getsockname()[1]
            self.assert_preserved()

    def test_unmarked_transport_exception_is_not_guessed_safe(self):
        with patch.object(self.http.opener, 'open', side_effect=urllib.error.URLError(
                socket.gaierror(-2, 'not enough evidence of where it happened'))):
            with self.assertRaisesRegex(SyncError, 'refresh_outcome_unknown'):
                self.tokens.access_token()
        self.assertEqual(read_private_json(self.tokens.path)['refresh_state'], 'inflight')

    def test_any_sendall_failure_is_ambiguous_even_if_it_reports_zero(self):
        self.tokens.config['token_endpoint'] = 'http://127.0.0.1:12345/token'
        fake = Mock(spec=socket.socket)
        fake.sendall.side_effect = ConnectionResetError('fixture write')
        with patch('socket.create_connection', return_value=fake):
            with self.assertRaisesRegex(SyncError, 'refresh_outcome_unknown'):
                self.tokens.access_token()
        self.assertTrue(fake.sendall.called)
        self.assertEqual(read_private_json(self.tokens.path)['refresh_state'], 'inflight')

    def test_actual_response_loss_after_received_refresh_stays_inflight(self):
        received = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def do_POST(self):
                received.append(self.rfile.read(int(self.headers['Content-Length'])))
                self.close_connection = True  # Issuer may have rotated; no response.
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=.01), daemon=True)
        thread.start()
        self.tokens.config['token_endpoint'] = 'http://127.0.0.1:%s/token' % server.server_port
        try:
            for _ in range(2):
                with self.assertRaisesRegex(SyncError, 'refresh_outcome_unknown'):
                    self.tokens.access_token()
            self.assertEqual(len(received), 1)
            self.assertEqual(read_private_json(self.tokens.path)['refresh_state'], 'inflight')
        finally:
            server.shutdown(); server.server_close(); thread.join(2)

    def test_pre_send_failure_on_replay_never_restores_ready(self):
        self.tokens.config['refresh_replay_grace_seconds'] = 30
        ambiguous = SyncError('registry_unavailable', retryable=True)
        with patch.object(self.tokens, '_exchange', side_effect=[ambiguous, RequestNotSent()]):
            with self.assertRaisesRegex(SyncError, 'refresh_pending') as raised:
                self.tokens.access_token()
        self.assertTrue(raised.exception.retryable)
        value = read_private_json(self.tokens.path)
        self.assertEqual(value['refresh_state'], 'inflight')
        self.assertTrue(value['replay_attempted'])

    def test_prior_inflight_is_not_cleared_by_pre_send_failure(self):
        self.tokens.config['refresh_replay_grace_seconds'] = 30
        private_json(self.tokens.path, {**self.original, 'refresh_state': 'inflight',
            'refresh_started_at': self.tokens.clock(), 'replay_attempted': False})
        with patch.object(self.tokens, '_exchange', side_effect=RequestNotSent()):
            with self.assertRaisesRegex(SyncError, 'refresh_pending'):
                self.tokens.access_token()
        self.assertEqual(read_private_json(self.tokens.path)['refresh_state'], 'inflight')

    def test_recovery_rotates_once_and_issuer_revocation_still_erases(self):
        with patch('socket.create_connection', side_effect=ConnectionRefusedError()):
            self.assert_preserved()
        response = {'token_type': 'Bearer', 'access_token': 'new-fixture',
                    'refresh_token': 'new-refresh', 'expires_in': 600}
        with patch.object(self.tokens, '_exchange', return_value=response) as exchange:
            self.assertEqual(self.tokens.access_token(), 'new-fixture')
            self.assertEqual(self.tokens.access_token(), 'new-fixture')
            self.assertEqual(exchange.call_count, 1)
        with patch.object(self.tokens, '_exchange', side_effect=SyncError('invalid_grant', status=400)):
            with self.assertRaisesRegex(SyncError, 'credential_revoked'):
                self.tokens.access_token(force_refresh=True)
        self.assertEqual(read_private_json(self.tokens.path), {'refresh_state': 'revoked'})


if __name__ == '__main__':
    unittest.main()
