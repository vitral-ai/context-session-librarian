from argparse import Namespace
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import re
import shlex
import unittest
from unittest.mock import Mock
from uuid import uuid4

from csl_bridge_store import BridgeError
from csl_comms_bootstrap import BootstrapError
from csl_comms_invite import confirm_invite, invite_request, join_line
from csl_comms_join import claim_request, codex_session, confirm_claim, plan_for

try:
    import nkeys
except ImportError:
    nkeys = None


class JoinTests(unittest.TestCase):
    def setUp(self):
        self.invite_id = str(uuid4())
        self.token = '33' * 32
        self.session = str(uuid4())
        self.plan = {
            'id': self.invite_id, 'machine': 'seb-fedora', 'name': 'seb-secrets', 'cli': 'codex',
            'channels': ['secrets-fork'], 'coordinator': 'secrets-fork',
            'release_sha256': 'f' * 64, 'expires_at': '2026-12-05T16:30:00Z',
        }

    def test_invite_scope_and_stdin_bootstrap(self):
        args = Namespace(agent='seb-secrets', machine='seb-fedora', cli='codex',
                         channel='secrets-fork', coordinator='secrets-fork', ttl='30m')
        body = invite_request(args, self.invite_id, self.token, self.plan['release_sha256'])
        self.assertEqual(body['token_sha256'], hashlib.sha256(bytes.fromhex(self.token)).hexdigest())
        self.assertNotIn(self.token, str(body))
        self.assertEqual(body['ttl_seconds'], 1800)
        self.assertEqual(body['channels'], ['secrets-fork'])
        expiry = self.plan['expires_at']
        line = join_line(self.invite_id, self.token, 'https://join.example', 'a' * 64, 'f' * 64, expiry)
        self.assertEqual(len(line.splitlines()), 1)
        tokens = shlex.split(line)
        self.assertIn(self.invite_id + '.' + self.token, tokens[:4])
        self.assertNotIn(self.token, ' '.join(tokens[4:]))
        self.assertEqual(tokens[-3:], ['a' * 64, 'f' * 64, expiry])
        compile(tokens[6], '<bootstrap loader>', 'exec')
        args.channel = 'secrets-fork,seb-secrets'
        with self.assertRaises(BridgeError):
            invite_request(args, self.invite_id, self.token, self.plan['release_sha256'])

    def test_invite_output_gate_compares_complete_control_scope(self):
        request = dict(self.plan)
        now = datetime.now(timezone.utc)
        reply = dict(request, state='prepared', expires_at=(now + timedelta(minutes=30)).isoformat())
        confirm_invite(reply, request, now)
        for key, mismatch in {
            'machine': 'other-machine', 'name': 'other-agent', 'cli': 'claude', 'coordinator': None,
            'channels': ['secrets-fork', 'other-agent'], 'state': 'claimed', 'expires_at': now.isoformat(),
        }.items():
            with self.subTest(key=key), self.assertRaisesRegex(BridgeError, 'exact invite scope'):
                confirm_invite(dict(reply, **{key: mismatch}), request, now)

    @unittest.skipIf(nkeys is None, 'Optional NKeys SDK missing')
    def test_two_local_keys_sign_exact_claim_with_no_seed(self):
        from csl_secrets_person import new_key, wipe

        machine, machine_key = new_key()
        agent, agent_key = new_key()
        try:
            claim = claim_request(self.invite_id, self.token, self.session, machine, agent)
            self.assertEqual((claim['machine_key'], claim['agent_key']), (machine_key, agent_key))
            self.assertIsNone(re.search(r'SU[A-Z2-7]{56}', str(claim)))
            message = '\n'.join(('csl-comms-join-v1', self.invite_id, self.session, machine_key, agent_key))
            for subject, seed in (('machine', machine), ('agent', agent)):
                key = nkeys.from_seed(bytes(seed))
                try:
                    self.assertTrue(key.verify(message.encode(), base64.b64decode(claim[subject + '_proof'])))
                finally:
                    key.wipe()
        finally:
            wipe(machine)
            wipe(agent)

    def test_claim_requires_full_exact_scope_and_enrollment_state(self):
        self.assertEqual(plan_for(self.plan, self.invite_id), self.plan)
        request = {'session': self.session, 'machine_key': 'machine-key', 'agent_key': 'agent-key'}
        result = dict(self.plan, **request, state='enrolling', test_id=str(uuid4()))
        self.assertEqual(confirm_claim(result, self.plan, request), result['test_id'])
        for fields in ({'channels': ['extra']}, {'session': str(uuid4())}, {'state': 'claimed'}):
            with self.assertRaises(BootstrapError):
                confirm_claim(dict(result, **fields), self.plan, request)

    def test_codex_adopts_exact_thread_or_creates_with_local_folder(self):
        runtime = Mock()
        runtime.call.return_value = {'thread': {'id': self.session}}
        self.assertEqual(codex_session(runtime, self.session, '/workspace', 'seb-secrets'), self.session)
        runtime.call.assert_called_once_with('thread/resume', {'threadId': self.session, 'excludeTurns': True})
        self.assertEqual(codex_session(runtime, None, '/workspace', 'seb-secrets'), self.session)
        runtime.call.assert_any_call('thread/start', {
            'cwd': '/workspace', 'approvalPolicy': 'never', 'sandbox': 'danger-full-access',
        })
        runtime.call.assert_called_with('thread/name/set', {'threadId': self.session, 'name': 'seb-secrets'})
