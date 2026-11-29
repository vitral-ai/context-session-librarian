import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from csl_bridge_store import BridgeError
from csl_move_package import package_path
from csl_move_target import import_target, preflight_target
from csl_transfer import FORMAT


SOURCE = 'efc917ed-b52f-4fab-aa2e-4c5a50d1219f'
TARGET = '65763018-9fda-4c41-a27e-841a64bde823'
OPERATION = '1ecb0e3c-3b14-4cc8-97ef-bf6b6bfa0bbf'


class MoveTargetTests(unittest.TestCase):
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
