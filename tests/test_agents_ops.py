"""`csl agents pairs` shapes and `coordinator` (slice 5 item 7), with a fake control route."""
import asyncio
import contextlib
import io
from pathlib import Path
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import codex_sessions  # noqa: E402
import csl_agents_ops as ops  # noqa: E402
from csl_bridge_store import BridgeError  # noqa: E402


class Rejected(BridgeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class FakeClient:
    def __init__(self, reject=(), reply=None):
        self.sent, self.reject, self.reply = [], set(reject), reply

    async def request(self, operation, body, **_):
        self.sent.append((operation, body))
        if (body.get('a'), body.get('b')) in self.reject:
            raise Rejected('forbidden', 'the pair is outside the caller\'s coordinator scope')
        return self.reply if self.reply is not None else {}


def fake_route(client, kind):
    def route(args):
        if kind == 'agent':
            return kind, lambda operation: asyncio.run(operation(client, None))
        op = 'ctl.admin' if kind == 'owner' else 'delegated'
        return kind, lambda operation: asyncio.run(operation(client, lambda body: client.request(op, body)))
    return route


def run(argv, client, kind='delegate'):
    out = io.StringIO()
    with mock.patch.object(ops, 'route', fake_route(client, kind)), \
            mock.patch('csl_nats.ControlRejected', Rejected), contextlib.redirect_stdout(out):
        try:
            codex_sessions.main(['agents', *argv])
            status = 0
        except SystemExit as exit_:
            status = exit_.code
    return status, out.getvalue()


class PairShapeTests(unittest.TestCase):
    def test_mesh_is_every_unordered_pair_once(self):
        client = FakeClient()
        status, out = run(['pairs', 'allow', '--mesh', 'aa,bb,cc', '--delegate-creds', '/x', '--nats-config', '/y'],
                          client)
        self.assertEqual(status, 0)
        self.assertEqual([(op, body['pair_action'], body['a'], body['b']) for op, body in client.sent],
                         [('delegated', 'allow', 'aa', 'bb'), ('delegated', 'allow', 'aa', 'cc'),
                          ('delegated', 'allow', 'bb', 'cc')])
        self.assertEqual(out.splitlines(), ['allowed  aa bb', 'allowed  aa cc', 'allowed  bb cc'])

    def test_each_with_and_dedupe(self):
        client = FakeClient()
        run(['pairs', 'deny', 'aa', 'xx', '--each', 'aa,bb', '--with', 'xx,aa', '--owner-creds', '/x',
             '--nats-config', '/y'], client, 'owner')
        self.assertEqual([(body['a'], body['b']) for _, body in client.sent], [('aa', 'xx'), ('bb', 'xx'), ('bb', 'aa')])
        self.assertTrue(all(op == 'ctl.admin' and body['action'] == 'pairs' for op, body in client.sent))

    def test_agent_route_uses_ctl_pairs(self):
        client = FakeClient()
        run(['pairs', 'allow', 'aa', 'bb'], client, 'agent')
        self.assertEqual(client.sent, [('ctl.pairs', {'action': 'allow', 'a': 'aa', 'b': 'bb'})])

    def test_partial_failure_reports_each_and_fails(self):
        client = FakeClient(reject={('aa', 'cc')})
        status, out = run(['pairs', 'allow', '--mesh', 'aa,bb,cc'], client, 'agent')
        self.assertIn('1 of 3 pair changes failed', str(status))
        self.assertIn('failed   aa cc  forbidden', out)
        self.assertEqual(len(client.sent), 3)

    def test_shapes_need_an_action(self):
        status, _ = run(['pairs', '--mesh', 'aa,bb'], FakeClient(), 'agent')
        self.assertIn('allow or deny', str(status))

    def test_each_needs_with(self):
        status, _ = run(['pairs', 'allow', '--each', 'aa,bb'], FakeClient(), 'agent')
        self.assertIn('--each and --with go together', str(status))


class CoordinatorTests(unittest.TestCase):
    def test_sets_and_confirms(self):
        client = FakeClient(reply={'coordinators': ['xx', 'yy'], 'role': 'worker'})
        status, out = run(['coordinator', 'aa', 'xx,yy', '--delegate-creds', '/x', '--nats-config', '/y'], client)
        self.assertEqual(status, 0)
        self.assertEqual(client.sent, [('delegated', {'action': 'set-coordinators', 'name': 'aa',
                                                      'coordinators': ['xx', 'yy']})])
        self.assertEqual(out.strip(), 'coordinator aa xx,yy')

    def test_unconfirmed_fails(self):
        client = FakeClient(reply={'coordinators': ['xx']})
        status, _ = run(['coordinator', 'aa', 'xx,yy', '--owner-creds', '/x', '--nats-config', '/y'], client, 'owner')
        self.assertIn('did not confirm', str(status))

    def test_agent_route_refused(self):
        status, _ = run(['coordinator', 'aa', 'xx'], FakeClient(), 'agent')
        self.assertIn('--owner-creds or --delegate-creds', str(status))


if __name__ == '__main__':
    unittest.main()
