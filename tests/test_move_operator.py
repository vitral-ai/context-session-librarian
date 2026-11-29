from contextlib import redirect_stderr, redirect_stdout
from importlib.util import find_spec
from io import StringIO
import json
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from csl_move_operator import execute
from csl_bridge_store import BridgeError
from csl_move_host import discard_target, endpoint
from csl_move_native import SourceProcess, codex_may_resume, codex_resume_target, codex_source_may_be_open
from csl_move_package import package_path
from csl_move_source import transcript_identity
from csl_move_target import preflight_target, stage_target
from csl_nats_machine import read_private, write_private


OPERATION = '1ecb0e3c-3b14-4cc8-97ef-bf6b6bfa0bbf'
SOURCE = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'
TARGET = '65763018-9fda-4c41-a27e-841a64bde823'


@unittest.skipUnless(find_spec('nats'), 'nats-py is required for the direct operator')
class MoveOperatorTests(unittest.TestCase):
    def test_source_ssh_helper_independently_verifies_audit_and_pinned_transcript(self):
        with TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX) as connector:
            root = Path(directory)
            connector.bind(str(root / 'connector.sock'))
            config = root / 'adapter.json'
            write_private(config, json.dumps({'connector_home': str(root), 'agents': {
                'worker': {'session': SOURCE},
            }}))
            write_private(root / 'endpoint.json', json.dumps({
                'machine': 'laptop', 'adapter_config': str(config), 'launcher': '/fixture/csl',
            }))
            actor = 'comms-orchestrator for owner'
            audit = 'retain-secret-findings by ' + actor
            stamp = (1, 2, 3, 4, 5)
            transcript = transcript_identity(stamp)
            plan = {'name': 'worker', 'thread': SOURCE, 'provider': 'codex', 'from_machine': 'laptop',
                    'machine': 'threadripper', 'retain_secret_findings': True, 'retention_actor': actor,
                    'retention_audit': audit, 'transcript': transcript}
            proof = {'id': OPERATION, 'state': 'recorded', 'actor': actor, 'audit': audit, 'name': 'worker',
                     'thread': SOURCE, 'from_machine': 'laptop', 'machine': 'threadripper',
                     'transcript': transcript}
            request = {'action': 'export', 'name': 'worker', 'plan': plan}
            with (patch('csl_move_host.local_call', return_value={}) as authority,
                  patch('csl_move_host.source_stamp', return_value=stamp) as actual_stamp,
                  patch('csl_move_host.export_source', return_value={'state': 'exported'}) as exporter):
                with self.assertRaisesRegex(BridgeError, 'authority'):
                    endpoint(root, OPERATION, request)
                exporter.assert_not_called()
                authority.assert_called_with(root, {'local_op': '_move_retention', 'agent': 'worker',
                                                    'session': SOURCE, 'operation': OPERATION})
                authority.return_value = dict(proof, id=TARGET)
                with self.assertRaisesRegex(BridgeError, 'authority'):
                    endpoint(root, OPERATION, request)
                authority.return_value = proof
                actual_stamp.return_value = (1, 2, 3, 4, 6)
                with self.assertRaisesRegex(BridgeError, 'exact source transcript'):
                    endpoint(root, OPERATION, request)
                exporter.assert_not_called()
                actual_stamp.return_value = stamp
                self.assertEqual(endpoint(root, OPERATION, request), {'state': 'exported'})
                authority.return_value = {}
                with self.assertRaisesRegex(BridgeError, 'authority'):
                    endpoint(root, OPERATION, request)
                exporter.assert_called_once()
                self.assertEqual(exporter.call_args.kwargs['retention_transcript'], transcript)

    def test_ambiguous_process_is_checked_for_the_exact_rollout_descriptor(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            process = root / 'proc' / '123'
            (process / 'fd').mkdir(parents=True)
            (process / 'fdinfo').mkdir()
            (process / 'comm').write_text('codex\n')
            arguments = process / 'cmdline'
            arguments.write_bytes(b'codex\0resume\0--all\0')
            native = root / 'codex-home' / 'sessions' / '2026' / '11' / '29'
            native.mkdir(parents=True)
            rollout = native / f'rollout-{SOURCE}.jsonl'
            rollout.touch()
            unrelated = native / f'rollout-{TARGET}.jsonl'
            unrelated.touch()
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            (process / 'fd' / '3').symlink_to(unrelated)
            (process / 'fdinfo' / '3').write_text('flags:\t0100000\n')
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            (process / 'fdinfo' / '3').write_text('flags:\t0100001\n')
            self.assertTrue(codex_source_may_be_open(SOURCE, proc=process.parent))
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            metadata = json.dumps({'type': 'session_meta', 'payload': {'id': TARGET}}) + '\n'
            unrelated.write_text(metadata)
            self.assertFalse(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            outside = root / unrelated.name
            outside.write_text(metadata)
            (process / 'fd' / '3').unlink()
            (process / 'fd' / '3').symlink_to(outside)
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            (process / 'fd' / '3').unlink()
            (process / 'fd' / '3').symlink_to(unrelated)
            (process / 'fd' / '4').symlink_to(rollout)
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))
            (process / 'fd' / '4').unlink()
            arguments.write_bytes(b'codex\0-c\0profile=dev\0resume\0' + SOURCE.encode() + b'\0')
            self.assertTrue(codex_source_may_be_open(SOURCE, rollout, proc=process.parent))

    def test_unloaded_source_check_refuses_unknown_resume_forms_without_signalling(self):
        sid = SOURCE.encode('ascii')
        mixed = [b'codex', b'-c', b'profile=dev', b'resume', sid]
        self.assertFalse(codex_resume_target(mixed, SOURCE))
        self.assertTrue(codex_may_resume(mixed, SOURCE))
        self.assertTrue(codex_may_resume([b'codex', b'resume', b'--last'], SOURCE))
        self.assertFalse(codex_may_resume([b'codex', b'resume', TARGET.encode('ascii')], SOURCE))

    def test_codex_preflight_uses_the_stable_shared_server_socket_alias(self):
        with TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX) as server:
            root = Path(directory)
            actual, alias = root / 'actual.sock', root / 'shared.sock'
            server.bind(str(actual))
            alias.symlink_to(actual)
            login = root / 'login-fixture'
            login.touch()
            with patch('csl_move_target.shutil.which', return_value='/fixture-cli'):
                preflight_target('codex', root, login, alias)
                with self.assertRaisesRegex(BridgeError, 'shared app server'):
                    preflight_target('codex', root, login, login)

    def test_laptop_to_threadripper_retry_keeps_source_paused_until_exact_receipt(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            settings = root / 'operator.json'
            settings.touch(mode=0o600)
            settings.write_text(json.dumps({'local_root': directory, 'ssh_alias': 'threadripper',
                                            'remote_helper': '/configured/csl_move_package.py'}))
            args = SimpleNamespace(nats_config='nats.json', owner_creds='owner.creds', delegate_creds=None,
                                   id=OPERATION, name='worker', to='threadripper', move_config=settings,
                                   now_if_idle=True, confirm_target_closed=False)
            calls = []
            bodies = []

            def local(path, operation, request):
                self.assertEqual((path, operation), (root, OPERATION))
                action = request['action']
                calls.append(action)
                return {'lookup': {'machine': 'laptop', 'thread': SOURCE, 'provider': 'codex'},
                        'export': {'state': 'exported'}, 'verify': {'state': 'ready'},
                        'finish': {'state': 'finished'}}[action]

            def remote(alias, helper, operation, request):
                self.assertEqual((alias, helper, operation),
                                 ('threadripper', '/configured/csl_move_package.py', OPERATION))
                calls.append(request['action'])
                return {'state': 'ready', 'thread': TARGET}

            async def rebind(config, credentials, body):
                self.assertEqual((config, credentials), ('nats.json', 'owner.creds'))
                calls.append('rebind')
                bodies.append(body)
                if len(bodies) == 1:
                    raise TimeoutError
                return {'id': OPERATION, 'state': 'rebound', 'step': 'complete'}

            def attempt():
                output = StringIO()
                with redirect_stdout(output), redirect_stderr(StringIO()):
                    self.assertEqual(execute(args), 0)
                return json.loads(output.getvalue())

            with patch('csl_move_operator.config'), patch('csl_move_operator.private_file'), \
                    patch('csl_move_operator.endpoint', side_effect=local), \
                    patch('csl_move_operator.call_endpoint', side_effect=remote), \
                    patch('csl_move_operator.package_path', return_value=root / 'package.csl.zip'), \
                    patch('csl_move_operator.push_package', side_effect=lambda *_: calls.append('transfer')), \
                    patch('csl_move_operator.call_owner', side_effect=rebind):
                self.assertEqual(attempt()['step'], 'rebind_unconfirmed')
                self.assertEqual(calls, ['lookup', 'target_preflight', 'export', 'transfer', 'stage',
                                         'verify', 'rebind'])
                self.assertEqual(attempt(), {'id': OPERATION, 'state': 'moved', 'thread': TARGET})
                self.assertEqual(calls[-2:], ['rebind', 'finish'])
                self.assertEqual(bodies, [{'action': 'rebind', 'id': OPERATION, 'name': 'worker',
                                          'from_machine': 'laptop', 'machine': 'threadripper',
                                          'thread': TARGET}] * 2)

    def test_pre_fence_discard_is_pinned_to_the_target_operation(self):
        with TemporaryDirectory() as directory:
            manifest = package_path(directory, 'incoming', OPERATION).with_suffix('.target.json')
            request = {'machine': 'threadripper', 'provider': 'codex', 'source': SOURCE, 'cwd': '/project'}
            write_private(manifest, json.dumps({'request': request, 'phase': 'starting', 'target': TARGET}))
            with patch('csl_move_host.subprocess.run',
                       side_effect=[subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 0)]) as tmux:
                with self.assertRaisesRegex(BridgeError, 'different inputs'):
                    discard_target(directory, OPERATION, 'threadripper', 'codex', TARGET, '/project')
                tmux.assert_not_called()
                args = (directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project')
                self.assertEqual(discard_target(*args), {'state': 'discarded'})
                self.assertEqual(discard_target(*args), {'state': 'discarded'})
                self.assertEqual(read_private(manifest)['phase'], 'discarded')
                commands = [call.args[0] for call in tmux.call_args_list]
                socket = ['tmux', '-L', 'csl-move-' + OPERATION]
                self.assertEqual(commands, [socket + ['has-session', '-t', '=agent'],
                                            socket + ['kill-session', '-t', '=agent']])

    def test_discard_before_staging_blocks_a_delayed_start(self):
        with TemporaryDirectory() as directory, patch('csl_move_target.import_target') as imported:
            self.assertEqual(discard_target(directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project'),
                             {'state': 'discarded'})
            with self.assertRaisesRegex(BridgeError, 'target was discarded'):
                stage_target(directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project', '/login')
            imported.assert_not_called()

    def test_laptop_discard_waits_for_owner_confirmation_and_exact_process_exit(self):
        with TemporaryDirectory() as directory:
            manifest = package_path(directory, 'incoming', OPERATION).with_suffix('.target.json')
            request = {'machine': 'laptop', 'provider': 'codex', 'source': SOURCE, 'cwd': '/project'}
            write_private(manifest, json.dumps({'request': request, 'phase': 'owner_start', 'target': TARGET}))
            args = (directory, OPERATION, 'laptop', 'codex', SOURCE, '/project')
            pending = {'state': 'pending', 'step': 'owner_close_target', 'thread': TARGET}
            with patch('csl_move_host.source_process', side_effect=[SourceProcess(123, '456'), None]) as native:
                self.assertEqual(discard_target(*args), pending)
                native.assert_not_called()
                self.assertEqual(discard_target(*args, confirmed=True), pending)
                self.assertEqual(discard_target(*args, confirmed=True), {'state': 'discarded'})
            self.assertEqual(read_private(manifest)['phase'], 'discarded')
