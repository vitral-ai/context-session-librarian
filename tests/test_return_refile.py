"""F14: a returning Claude conversation is re-filed under the folder the Host starts it in."""
import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import csl_claude
from types import SimpleNamespace

from csl_standalone_writer import finish_refile, refile_path, refile_returning_claude
from csl_sync_state import read_private_json
from csl_sync_state import SyncError

ID = '3095da16-46e9-430c-8ab3-a7e155bb6086'


class ReturnRefileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR'))
        self.root = Path(self.tmp.name)
        self.env = patch.dict(os.environ, CLAUDE_CONFIG_DIR=str(self.root / 'claude'))
        self.env.start()
        self.old_folder, self.workspace = self.root / 'project', self.root / 'Vitral' / 'workspaces' / ID
        self.old = csl_claude.target_path(ID, self.old_folder)
        self.old.parent.mkdir(parents=True)
        self.content = b'{"type":"user","cwd":"x"}\n{"type":"assistant"}\n'
        self.old.write_bytes(self.content)
        (self.old.with_suffix('') / 'subagents').mkdir(parents=True)
        (self.old.with_suffix('') / 'subagents' / 'a.jsonl').write_bytes(b'{}\n')
        self.digest = hashlib.sha256(self.content).hexdigest()
        self.state = SimpleNamespace(root=self.root / 'state')
        (self.state.root / 'standalone-writer').mkdir(parents=True)
        self.q = {'request_id': 'req-1', 'native_id': ID}

    def refile(self, folder):
        refile_returning_claude(self.state, self.q, self.old, folder, self.digest)

    def intent(self):
        return read_private_json(refile_path(self.state, self.q))

    def tearDown(self):
        self.env.stop()
        self.tmp.cleanup()

    def test_the_transcript_moves_to_the_start_folder_and_the_old_one_is_kept(self):
        self.refile(self.workspace)
        new = csl_claude.target_path(ID, self.workspace)
        self.assertEqual(new.read_bytes(), self.content)
        self.assertTrue((new.with_suffix('') / 'subagents' / 'a.jsonl').is_file())
        self.assertFalse(self.old.exists())
        kept = list(self.old.parent.glob(ID + '.jsonl.returned-*'))
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0].read_bytes(), self.content)
        # Claude's lookup sees exactly one transcript for the id.
        self.assertEqual([p for p in csl_claude.paths() if p.stem == ID], [new])

    def test_same_folder_is_left_alone(self):
        self.refile(self.old_folder)
        self.assertEqual(self.old.read_bytes(), self.content)

    def test_the_intent_is_durable_before_any_step(self):
        with patch('csl_transfer.publish_session_file', side_effect=OSError('crash')):
            with self.assertRaises(OSError):
                self.refile(self.workspace)
        self.assertEqual(self.intent()['wanted'], str(csl_claude.target_path(ID, self.workspace)))

    def test_a_rerun_after_a_crash_between_publish_and_rename_finishes(self):
        with patch('os.replace', side_effect=OSError('crash')):
            with self.assertRaises(OSError):
                self.refile(self.workspace)
        new = csl_claude.target_path(ID, self.workspace)
        self.assertTrue(new.exists() and self.old.exists())
        finish_refile(self.intent())
        self.assertFalse(self.old.exists())
        self.assertEqual([p for p in csl_claude.paths() if p.stem == ID], [new])
        self.assertTrue((new.with_suffix('') / 'subagents' / 'a.jsonl').is_file())

    def test_a_rerun_after_the_transcript_was_renamed_finishes(self):
        intent = {'target': str(self.old), 'wanted': str(csl_claude.target_path(ID, self.workspace)),
                  'digest': self.digest, 'stamp': '20261220T000000Z'}
        os.replace(self.old, self.old.with_name(self.old.name + '.returned-20261220T000000Z'))
        finish_refile(intent)
        new = csl_claude.target_path(ID, self.workspace)
        self.assertEqual(new.read_bytes(), self.content)
        self.assertEqual([p for p in csl_claude.paths() if p.stem == ID], [new])

    def test_a_crashed_companion_copy_leaves_nothing_under_the_new_key(self):
        import shutil
        with patch.object(shutil, 'copytree', side_effect=OSError('crash')):
            with self.assertRaises(OSError):
                self.refile(self.workspace)
        new = csl_claude.target_path(ID, self.workspace)
        self.assertFalse(new.with_suffix('').exists())
        finish_refile(self.intent())
        self.assertTrue((new.with_suffix('') / 'subagents' / 'a.jsonl').is_file())

    def test_a_different_transcript_in_the_start_folder_is_a_conflict(self):
        new = csl_claude.target_path(ID, self.workspace)
        new.parent.mkdir(parents=True)
        new.write_bytes(b'{"other":1}\n')
        with self.assertRaises(SyncError):
            self.refile(self.workspace)
        self.assertEqual(self.old.read_bytes(), self.content)


if __name__ == '__main__':
    unittest.main()
