from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from csl_bridge_store import BridgeError
from csl_move_package import package_path
from csl_move_target import import_target, launch_target, preflight_target, stage_target
from csl_transfer import FORMAT


SOURCE = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'
TARGET = '65763018-9fda-4c41-a27e-841a64bde823'
OPERATION = '1ecb0e3c-3b14-4cc8-97ef-bf6b6bfa0bbf'


class MoveTargetTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == 'linux', 'requires a Linux app-server socket')
    def test_raw_export_import_uses_real_transfer_for_both_providers(self):
        repo = Path(__file__).resolve().parents[1]
        for provider in ('codex', 'claude'):
            with self.subTest(provider=provider), TemporaryDirectory() as directory:
                root = Path(directory)
                source_home = root / 'source'
                target = root / 'target'
                target.mkdir()
                login = root / 'login-fixture'
                login.touch(mode=0o600)
                package = package_path(root, 'incoming', OPERATION)
                path = source_home / 'projects/source' / (SOURCE + '.jsonl')
                records = [{'type': 'user', 'sessionId': SOURCE, 'uuid': OPERATION, 'cwd': '/source',
                            'message': {'role': 'user', 'content': 'Synthetic move marker'}}]
                if provider == 'codex':
                    path = source_home / 'sessions/2026/11/29' / f'rollout-2026-11-29T12-00-00-{SOURCE}.jsonl'
                    records = [{'type': 'session_meta', 'payload': {'id': SOURCE, 'cwd': '/source',
                                'history_mode': 'legacy'}}, {'type': 'response_item', 'payload': {
                                    'type': 'message', 'role': 'user',
                                    'content': [{'type': 'input_text', 'text': 'Synthetic move marker'}]}}]
                path.parent.mkdir(parents=True)
                path.write_text(''.join(json.dumps(row) + '\n' for row in records))
                env = {'PATH': os.environ['PATH'], 'HOME': str(source_home),
                       'CODEX_HOME': str(source_home), 'CLAUDE_CONFIG_DIR': str(source_home)}
                exported = subprocess.run([sys.executable, str(repo / 'csl'), 'export', SOURCE,
                                           '--provider', provider, '--raw', '--to', str(package)],
                                          env=env, cwd=repo, capture_output=True, text=True, timeout=20)
                self.assertEqual(exported.returncode, 0, exported.stderr)
                env.update(HOME=str(target), CODEX_HOME=str(target), CLAUDE_CONFIG_DIR=str(target))
                importer = """
import socket, sys
from unittest.mock import patch
from csl_move_target import import_target
root, operation, provider, source, target, login = sys.argv[1:]
with socket.socket(socket.AF_UNIX) as app, patch('csl_move_target.shutil.which', return_value='/fixture-cli'):
    runtime = root + '/app.sock'
    app.bind(runtime)
    print(import_target(root, operation, provider, source, target, login, runtime=runtime))
"""
                imported = subprocess.run([sys.executable, '-c', importer, directory, OPERATION,
                                           provider, SOURCE, str(target), str(login)],
                                          env=env, cwd=repo, capture_output=True, text=True, timeout=20)
                self.assertEqual(imported.returncode, 0, imported.stderr)
                native_id = imported.stdout.strip()
                self.assertNotEqual(native_id, SOURCE)
                native, = target.rglob('*' + native_id + '.jsonl')
                self.assertIn('Synthetic move marker', native.read_text())

    def test_concurrent_stage_claims_import_once_and_reconciles_the_same_target(self):
        importing = Event()
        release = Event()

        def import_once(*_, before_import, **__):
            importing.set()
            self.assertTrue(release.wait(5))
            before_import()
            return TARGET

        with (TemporaryDirectory() as directory,
              patch('csl_move_target.import_target', side_effect=import_once) as imported,
              patch('csl_move_target.native_readiness', return_value='ready'),
              ThreadPoolExecutor(max_workers=2) as workers):
            args = (directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project', '/login')
            first = workers.submit(stage_target, *args)
            try:
                self.assertTrue(importing.wait(5))
                self.assertEqual(workers.submit(stage_target, *args).result(timeout=2),
                                 {'state': 'busy', 'step': 'target_operation'})
            finally:
                release.set()
            expected = {'state': 'ready', 'thread': TARGET}
            self.assertEqual(first.result(timeout=2), expected)
            self.assertEqual(stage_target(*args), expected)
            imported.assert_called_once()

    def test_stage_preserves_target_identity_through_a_codex_cwd_prompt(self):
        with (TemporaryDirectory() as directory,
              patch('csl_move_target.import_target', return_value=TARGET) as imported,
              patch('csl_move_target.native_readiness', side_effect=[None, None, 'ready']),
              patch('csl_move_target.launch_target', return_value={'state': 'started'}) as launch,
              patch('csl_move_target.subprocess.run', return_value=SimpleNamespace(
                  returncode=0, stdout='Working directory · resume\n  session dir\n  current dir'.encode()
              )) as capture):
            args = (directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project', '/login')
            self.assertEqual(stage_target(*args)['step'], 'target_ready')
            self.assertEqual(stage_target(*args), {'state': 'busy', 'step': 'target_cwd_prompt', 'thread': TARGET})
            self.assertEqual(stage_target(*args), {'state': 'ready', 'thread': TARGET})
            self.assertEqual(capture.call_args.args[0][:4], ['tmux', '-L', 'csl-move-' + OPERATION, 'capture-pane'])
            imported.assert_called_once()
            launch.assert_called_once()

    def test_stage_does_not_duplicate_an_unconfirmed_import(self):
        def interrupted(*_, before_import, **__):
            before_import()
            raise OSError

        with (TemporaryDirectory() as directory,
              patch('csl_move_target.import_target', side_effect=interrupted) as imported):
            args = (directory, OPERATION, 'threadripper', 'codex', SOURCE, '/project', '/login')
            with self.assertRaises(OSError):
                stage_target(*args)
            with self.assertRaisesRegex(BridgeError, 'import outcome unconfirmed'):
                stage_target(*args)
            imported.assert_called_once()

    def test_loaded_codex_in_wrong_directory_cannot_become_ready(self):
        with (TemporaryDirectory() as directory,
              patch('csl_move_target.import_target', return_value=TARGET) as imported,
              patch('csl_move_target.Runtime') as runtime,
              patch('csl_move_target.launch_target') as launch):
            cwd = Path(directory) / 'route'
            cwd.mkdir()
            metadata = {'id': TARGET, 'status': {'type': 'idle'}, 'cwd': directory}
            runtime.return_value.call.return_value = {'thread': metadata}
            args = (directory, OPERATION, 'threadripper', 'codex', SOURCE, cwd, '/login')
            self.assertEqual(stage_target(*args), {
                'state': 'busy', 'step': 'target_cwd_mismatch', 'thread': TARGET,
            })
            runtime.return_value.call.assert_called_with(
                'thread/read', {'threadId': TARGET, 'includeTurns': False}, timeout=2,
            )
            metadata['cwd'] = str(cwd)
            self.assertEqual(stage_target(*args), {'state': 'ready', 'thread': TARGET})
            imported.assert_called_once()
            launch.assert_not_called()

    def test_laptop_requires_owner_terminal_without_starting_tmux(self):
        with patch('csl_move_target.subprocess.run') as start:
            result = launch_target('laptop', 'codex', TARGET, '/project', OPERATION, runtime='/bridge/app.sock')
        self.assertEqual(result['state'], 'owner_start')
        self.assertEqual(result['argv'], ['codex', 'resume', '--remote', 'unix:///bridge/app.sock',
                                         '--cd', '/project',
                                         '--dangerously-bypass-approvals-and-sandbox', '-c', 'approval_policy=never',
                                         '-c', 'sandbox_mode=danger-full-access', TARGET])
        start.assert_not_called()

    def test_threadripper_codex_pins_the_route_cwd_in_the_resume_arguments(self):
        with patch('csl_move_target.subprocess.run', return_value=SimpleNamespace(returncode=0)) as start:
            launch_target('threadripper', 'codex', TARGET, '/target project', OPERATION, runtime='/bridge/app.sock')
        argv = start.call_args.args[0]
        self.assertEqual(argv[-3:-1], ['-c', '/target project'])
        self.assertIn(" --cd '/target project' ", argv[-1])

    def test_threadripper_claude_keeps_source_flags_in_an_owned_tmux_socket(self):
        with TemporaryDirectory() as directory:
            settings = Path(directory) / 'local hook settings.json'
            settings.touch()
            with patch('csl_move_target.subprocess.run', return_value=SimpleNamespace(returncode=0)) as start:
                result = launch_target('threadripper', 'claude', TARGET, '/project', OPERATION,
                                       settings=settings, model='source-model', permission_mode='default')
            argv = start.call_args.args[0]
            self.assertEqual(result['socket'], 'csl-move-' + OPERATION)
            self.assertEqual(argv[:5], ['tmux', '-L', result['socket'], 'new-session', '-d'])
            self.assertIn(f'--resume {TARGET} --model source-model --permission-mode default --settings', argv[-1])
            self.assertTrue(argv[-1].endswith("'" + str(settings) + "'"))

    def test_missing_login_fails_before_import(self):
        with TemporaryDirectory() as directory, patch('csl_move_target.shutil.which', return_value='/usr/bin/claude'):
            root = Path(directory)
            with self.assertRaisesRegex(BridgeError, 'Claude login|claude login'):
                preflight_target('claude', root, root / 'login')
            (root / 'login').touch()
            with patch.object(Path, 'open', side_effect=AssertionError('never read login files')):
                preflight_target('claude', root, root / 'login')

    def test_move_import_pins_the_source_and_native_provider(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            login = root / 'login'
            login.touch()
            packages = root / 'packages'
            bundle = package_path(packages, 'incoming', OPERATION)
            member = f'sessions/{SOURCE}.jsonl'
            transcript = b'fixture\n'
            meta = {'format': FORMAT, 'version': 2, 'mode': 'raw', 'sessions': [
                {'id': SOURCE, 'provider': 'claude', 'title': '', 'file': member,
                 'bytes': len(transcript), 'sha256': hashlib.sha256(transcript).hexdigest()},
            ]}
            with ZipFile(bundle, 'w') as archive:
                archive.writestr('manifest.json', json.dumps(meta))
                archive.writestr(member, transcript)
            bundle.chmod(0o600)
            with (patch('csl_move_target.shutil.which', return_value='/usr/bin/claude'),
                  patch('csl_sync_providers.provider_home', return_value=root),
                  patch('csl_transfer.import_bundle', return_value=[TARGET]) as imported):
                self.assertEqual(import_target(packages, OPERATION, 'claude', SOURCE, root, login), TARGET)
                args = imported.call_args.args[0]
                self.assertEqual(args.expected_source_ids, [SOURCE])
                self.assertEqual(args.provider, 'claude')
                with self.assertRaises(BridgeError):
                    import_target(packages, OPERATION, 'claude', TARGET, root, login)
                imported.assert_called_once()

    def test_stage_retries_same_operation_after_deterministic_preflight_failure(self):
        with (TemporaryDirectory() as directory,
              patch('csl_move_target.shutil.which', return_value='/usr/bin/claude'),
              patch('csl_move_target.native_readiness', return_value='ready'),
              patch('csl_sync_providers.provider_home', return_value=Path(directory)),
              patch('csl_transfer.import_bundle', return_value=[TARGET]) as imported):
            root = Path(directory)
            login = root / 'login'
            args = (root, OPERATION, 'threadripper', 'claude', SOURCE, root, login)
            bundle = package_path(root, 'incoming', OPERATION)
            with self.assertRaisesRegex(BridgeError, 'login is missing'):
                stage_target(*args)
            self.assertFalse(bundle.with_suffix('.target.json').exists())
            login.touch()
            with self.assertRaisesRegex(BridgeError, 'import failed'):
                stage_target(*args)
            self.assertFalse(bundle.with_suffix('.target.json').exists())
            member = f'sessions/{SOURCE}.jsonl'
            transcript = b'fixture\n'
            with ZipFile(bundle, 'w') as archive:
                archive.writestr('manifest.json', json.dumps({
                    'format': FORMAT, 'version': 2, 'mode': 'raw', 'sessions': [
                        {'id': SOURCE, 'provider': 'claude', 'title': '', 'file': member,
                         'bytes': len(transcript), 'sha256': hashlib.sha256(transcript).hexdigest()},
                    ],
                }))
                archive.writestr(member, transcript)
            bundle.chmod(0o600)
            self.assertEqual(stage_target(*args), {'state': 'ready', 'thread': TARGET})
            imported.assert_called_once()
