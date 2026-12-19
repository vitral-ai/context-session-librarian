"""T111: `csl sync status` taken while a token refresh is running must still
report the machine paired; only a refresh left unfinished needs sign-in."""
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from csl_sync import status_snapshot
from csl_sync_auth import Tokens
from csl_sync_state import State, private_json


class StatusDuringRefreshTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = State(Path(self.temp.name) / 'profile')
        self.addCleanup(self.state.close)
        self.settings = dict(kind='local', enabled=True, endpoint='https://registry.example/v1', client_id='collector',
                             discovery_url='https://identity.example/.well-known',
                             token_endpoint='https://identity.example/native-auth/v1/token')
        self.state.set('settings', self.settings)
        self.state.set('registered', True)
        private_json(self.state.root / 'credentials.json', dict(
            access_token='SYNTHETIC', refresh_token='SYNTHETIC', refresh_state='ready', expires_at=time.time() + 5))

    def test_status_during_a_held_refresh_stays_paired(self):
        started, release, outcome = threading.Event(), threading.Event(), {}

        def exchange(tokens, fields, **_):
            started.set()
            self.assertTrue(release.wait(10))
            return dict(token_type='Bearer', access_token='NEXT', refresh_token='NEXT', expires_in=3600)

        tokens = Tokens(self.state.root, self.settings)
        with patch.object(Tokens, '_exchange', exchange):
            worker = threading.Thread(target=lambda: outcome.update(token=tokens.access_token()))
            worker.start()
            self.assertTrue(started.wait(10))
            try:
                during = status_snapshot(self.state)
            finally:
                release.set()
                worker.join(10)
        self.assertEqual(outcome, {'token': 'NEXT'})
        self.assertTrue(during['paired'])
        self.assertNotIn('recovery', during)
        self.assertEqual(during['authentication']['state'], 'refreshing')
        after = status_snapshot(self.state)
        self.assertTrue(after['paired'])
        self.assertEqual(after['authentication']['state'], 'ready')

    def test_a_sign_in_holding_the_lock_after_a_dead_refresh_still_needs_sign_in(self):
        # Sign-in holds oauth.lock while the browser waits; the dead refresh's
        # inflight state must still ask to sign in, not show paired.
        from csl_sync_state import exclusive
        private_json(self.state.root / 'credentials.json', dict(
            access_token='SYNTHETIC', refresh_token='SYNTHETIC', refresh_state='inflight',
            refresh_started_at=time.time() - 600, expires_at=time.time() - 300))
        with exclusive(self.state.root, 'oauth.lock'):
            result = status_snapshot(self.state)
        self.assertFalse(result['paired'])
        self.assertEqual(result['recovery']['reason'], 'refresh_outcome_unknown')

    def test_an_unfinished_refresh_still_needs_sign_in(self):
        private_json(self.state.root / 'credentials.json', dict(
            access_token='SYNTHETIC', refresh_token='SYNTHETIC', refresh_state='inflight',
            refresh_started_at=time.time() - 600, expires_at=time.time() - 300))
        result = status_snapshot(self.state)
        self.assertFalse(result['paired'])
        self.assertEqual(result['recovery']['reason'], 'refresh_outcome_unknown')


if __name__ == '__main__':
    unittest.main()
