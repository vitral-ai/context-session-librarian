"""`csl agents onboard --file` and multi-name `offboard` (slice 5 item 7)."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import uuid

from codex_sessions import main
import csl_nats_enrollment as enrollment

T1, T2, T3 = (str(uuid.uuid4()) for _ in range(3))


class TeamTests(unittest.TestCase):
    def run_cli(self, argv, replies):
        sent = []

        def one(args, request):
            sent.append(request)
            reply = replies.get(request['name'], {'state': 'onboarded'})
            print(json.dumps(reply))
            if reply.get('state') == 'failed':
                raise enrollment.BridgeError('Enrollment failed at ' + reply['step'])
            return 0

        out = io.StringIO()
        with mock.patch.object(enrollment, 'execute_one', one), redirect_stdout(out):
            try:
                main(['agents', *argv])
                status = 0
            except SystemExit as exit_:
                status = exit_.code
        return status, out.getvalue().splitlines(), sent

    def team_file(self, team):
        handle = tempfile.NamedTemporaryFile('w', suffix='.json', delete=False)
        json.dump(team, handle)
        handle.close()
        self.addCleanup(Path(handle.name).unlink)
        return handle.name

    def test_onboard_file_one_line_per_agent_with_overrides(self):
        path = self.team_file({'coordinator': 'lead', 'machine': 'threadripper', 'cli': 'claude', 'agents': [
            {'name': 'w1', 'session': T1}, {'name': 'w2', 'thread': T2, 'cli': 'codex', 'pairs': ['w1']}]})
        status, lines, sent = self.run_cli(['onboard', '--file', path, '--owner-creds', '/o', '--nats-config', '/c'],
                                           {})
        self.assertEqual(status, 0)
        self.assertEqual(lines, ['onboard   w1  onboarded', 'onboard   w2  onboarded'])
        self.assertEqual(sent[0], {'action': 'onboard', 'name': 'w1', 'machine': 'threadripper', 'thread': T1,
                                   'cli': 'claude', 'coordinator': 'lead', 'pairs': []})
        self.assertEqual((sent[1]['cli'], sent[1]['pairs']), ('codex', ['w1']))

    def test_failure_is_reported_and_others_continue(self):
        path = self.team_file({'coordinator': 'lead', 'machine': 'threadripper', 'cli': 'claude', 'agents': [
            {'name': 'w1', 'thread': T1}, {'name': 'w2', 'thread': T2}, {'name': 'w3', 'thread': T3}]})
        status, lines, sent = self.run_cli(['onboard', '--file', path, '--owner-creds', '/o', '--nats-config', '/c'],
                                           {'w2': {'state': 'failed', 'step': 'credential_install'}})
        self.assertIn('1 of 3 failed', str(status))
        self.assertEqual(lines[1], 'failed    w2  Enrollment failed at credential_install')
        self.assertEqual(len(sent), 3)

    def test_mesh_after_success(self):
        path = self.team_file({'coordinator': 'lead', 'machine': 'threadripper', 'cli': 'claude', 'mesh': True,
                               'agents': [{'name': 'w1', 'thread': T1}, {'name': 'w2', 'thread': T2}]})
        with mock.patch('csl_agents_ops.pairs_command') as pairs:
            status, _, _ = self.run_cli(['onboard', '--file', path, '--owner-creds', '/o', '--nats-config', '/c'], {})
        self.assertEqual(status, 0)
        self.assertEqual(pairs.call_args.args[0].mesh, 'w1,w2')

    def test_unconfirmed_counts_as_failure(self):
        path = self.team_file({'coordinator': 'lead', 'machine': 'threadripper', 'cli': 'claude', 'mesh': True,
                               'agents': [{'name': 'w1', 'thread': T1}, {'name': 'w2', 'thread': T2}]})

        def one(args, request):
            print('not json' if request['name'] == 'w2' else json.dumps({'state': 'onboarded'}))
            return 0

        out = io.StringIO()
        with mock.patch.object(enrollment, 'execute_one', one), mock.patch('csl_agents_ops.pairs_command') as pairs, \
                redirect_stdout(out):
            with self.assertRaisesRegex(SystemExit, '1 of 2 failed'):
                main(['agents', 'onboard', '--file', path, '--owner-creds', '/o', '--nats-config', '/c'])
        self.assertIn('w2  unconfirmed', out.getvalue())
        pairs.assert_not_called()

    def test_team_file_role_reaches_the_request(self):
        path = self.team_file({'coordinator': 'comms-orchestrator', 'machine': 'threadripper', 'cli': 'claude', 'agents': [
            {'name': 'lead', 'session': T1, 'role': 'orchestrator'},
            {'name': 'w1', 'session': T2, 'coordinator': 'lead'}]})
        status, _, sent = self.run_cli(['onboard', '--file', path, '--delegate-creds', '/d', '--nats-config', '/c'], {})
        self.assertEqual(status, 0)
        self.assertEqual(sent[0]['role'], 'orchestrator')
        self.assertNotIn('role', sent[1])
        self.assertEqual(sent[1]['coordinator'], 'lead')
        bad = self.team_file({'coordinator': 'x', 'machine': 'm', 'cli': 'claude',
                              'agents': [{'name': 'w1', 'session': T1, 'role': 'boss'}]})
        self.assertNotEqual(self.run_cli(['onboard', '--file', bad, '--delegate-creds', '/d', '--nats-config', '/c'], {})[0], 0)

    def test_bad_team_file(self):
        path = self.team_file({'agents': [{'name': 'w1', 'thread': T1, 'extra': 1}]})
        status, _, sent = self.run_cli(['onboard', '--file', path], {})
        self.assertIn('Each agent takes', str(status))
        self.assertEqual(sent, [])

    def test_duplicate_names_refused(self):
        path = self.team_file({'coordinator': 'lead', 'machine': 'm1', 'cli': 'claude',
                               'agents': [{'name': 'w1', 'thread': T1}, {'name': 'w1', 'thread': T2}]})
        status, _, sent = self.run_cli(['onboard', '--file', path], {})
        self.assertIn('twice', str(status))
        self.assertEqual(sent, [])

    def test_single_onboard_still_requires_fields(self):
        status, _, _ = self.run_cli(['onboard', 'w1', '--cli', 'claude'], {})
        self.assertIn('--machine', str(status))

    def test_offboard_many(self):
        status, lines, sent = self.run_cli(['offboard', 'w1', 'w2', 'w1', '--owner-creds', '/o', '--nats-config', '/c'],
                                           {})
        self.assertEqual(status, 0)
        self.assertEqual(sent, [{'action': 'offboard', 'name': 'w1'}, {'action': 'offboard', 'name': 'w2'}])
        self.assertEqual(len(lines), 2)


if __name__ == '__main__':
    unittest.main()
