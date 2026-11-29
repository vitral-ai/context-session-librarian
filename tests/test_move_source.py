from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from csl_bridge_store import BridgeError
from csl_move_flow import MovePreparationError
from csl_move_source import export_source, transcript_identity


SESSION = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'
OPERATION = '1ecb0e3c-3b14-4cc8-97ef-bf6b6bfa0bbf'


class MoveSourceTests(unittest.TestCase):
    def test_source_stays_running_until_pause_has_drained(self):
        with (patch('csl_move_source.local_call', return_value={'state': 'busy', 'step': 'source_drain'}) as ipc,
              patch('csl_move_source.subprocess.run') as export):
            result = export_source('/bridge', '/packages', '/csl', 'worker', 'codex', SESSION, OPERATION)
        self.assertEqual(result, {'state': 'busy', 'step': 'source_drain'})
        ipc.assert_called_once_with('/bridge', {'local_op': '_move_pause', 'agent': 'worker',
                                               'session': SESSION, 'operation': OPERATION})
        export.assert_not_called()

    def test_export_publishes_only_an_unchanged_source_snapshot(self):
        def export(argv, **kwargs):
            self.assertEqual(argv[:7], ['/csl', 'export', SESSION, '--provider', 'claude', '--raw', '--to'])
            package = Path(argv[7])
            package.write_bytes(b'fixture')
            package.chmod(0o600)
            return SimpleNamespace(returncode=0)

        for changed in (True, False):
            with (self.subTest(changed=changed), TemporaryDirectory() as directory,
                  patch('csl_move_source.local_call', return_value={'state': 'paused'}),
                  patch('csl_move_source.source_process', return_value=None),
                  patch('csl_move_source.source_stamp', side_effect=[(1,), (2 if changed else 1,)]),
                  patch('csl_move_source.subprocess.run', side_effect=export)):
                args = ('/bridge', directory, '/csl', 'worker', 'claude', SESSION, OPERATION)
                bundle = Path(directory) / 'outgoing' / (OPERATION + '.csl.zip')
                if changed:
                    with self.assertRaisesRegex(BridgeError, 'native transcript changed'):
                        export_source(*args)
                    self.assertFalse(bundle.exists())
                else:
                    self.assertEqual(export_source(*args)['bundle'], bundle)
                    self.assertEqual(bundle.read_bytes(), b'fixture')

    def test_retry_reuses_the_private_bundle_only_while_source_stamp_matches(self):
        def export(argv, **_):
            package = Path(argv[-1])
            package.write_bytes(b'fixture')
            package.chmod(0o600)
            return SimpleNamespace(returncode=0)

        with (TemporaryDirectory() as directory,
              patch('csl_move_source.local_call', return_value={'state': 'paused'}),
              patch('csl_move_source.source_process', return_value=None),
              patch('csl_move_source.source_stamp', side_effect=[(1,), (1,), (1,), (2,)]),
              patch('csl_move_source.subprocess.run', side_effect=export) as exporter):
            args = ('/bridge', directory, '/csl', 'worker', 'codex', SESSION, OPERATION)
            original = export_source(*args)
            self.assertEqual(export_source(*args), original)
            with self.assertRaisesRegex(BridgeError, 'history changed'):
                export_source(*args)
            exporter.assert_called_once()

    def test_noninteractive_secret_review_reports_only_count(self):
        stderr = b'csl export: Possible secrets found (3); non-interactive export requires a decision\n'
        with (TemporaryDirectory() as directory,
              patch('csl_move_source.local_call', return_value={'state': 'paused'}),
              patch('csl_move_source.source_process', return_value=None),
              patch('csl_move_source.source_stamp', return_value=(1,)),
              patch('csl_move_source.subprocess.run', return_value=SimpleNamespace(returncode=2, stderr=stderr))):
            args = ('/bridge', directory, '/csl', 'worker', 'codex', SESSION, OPERATION)
            with self.assertRaises(MovePreparationError) as error:
                export_source(*args)
            self.assertEqual(error.exception.detail, {'reason': 'export_secret_findings', 'count': 3})
            self.assertFalse((Path(directory) / 'outgoing' / (OPERATION + '.csl.zip')).exists())

    def test_retention_changes_only_the_pinned_export_and_cannot_change_on_retry(self):
        def export(argv, **_):
            self.assertEqual(argv[-1], '--allow-secrets')
            package = Path(argv[-2])
            package.write_bytes(b'synthetic fixture')
            package.chmod(0o600)
            return SimpleNamespace(returncode=0)

        with (TemporaryDirectory() as directory,
              patch('csl_move_source.local_call', return_value={'state': 'paused'}),
              patch('csl_move_source.source_process', return_value=None),
              patch('csl_move_source.source_stamp', return_value=(1,)),
              patch('csl_move_source.subprocess.run', side_effect=export) as exporter):
            args = ('/bridge', directory, '/csl', 'worker', 'codex', SESSION, OPERATION)
            transcript = transcript_identity((1,))
            self.assertEqual(export_source(*args, retention_transcript=transcript)['state'], 'exported')
            self.assertEqual(export_source(*args, retention_transcript=transcript)['state'], 'exported')
            with self.assertRaisesRegex(BridgeError, 'different inputs'):
                export_source(*args)
            exporter.assert_called_once()
