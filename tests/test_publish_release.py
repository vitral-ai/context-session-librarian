import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / 'scripts' / 'publish_release.sh'


class PublishReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.remote = self.root / 'remote.git'
        self.repo = self.root / 'repo'
        self.repo.mkdir()
        self.git('init', '--bare', str(self.remote), cwd=self.root)
        self.git('init', '-b', 'main')
        self.git('config', 'user.email', 'fixture@example.invalid')
        self.git('config', 'user.name', 'Fixture')
        (self.repo / 'VERSION').write_text('0.5.22\n')
        self.git('add', '.')
        self.git('commit', '-m', 'reviewed')
        self.reviewed = self.git('rev-parse', 'HEAD').strip()
        self.git('remote', 'add', 'origin', str(self.remote))
        self.git('push', 'origin', 'main')
        (self.root / 'notes').write_text('Fixture release notes\n')
        self.log = self.root / 'gh.log'
        bin_dir = self.root / 'bin'
        bin_dir.mkdir()
        gh = bin_dir / 'gh'
        gh.write_text('#!/usr/bin/env python3\n'
                      'import json,os,sys\n'
                      'with open(os.environ["GH_LOG"],"a") as f: f.write(json.dumps(sys.argv[1:])+"\\n")\n'
                      'if sys.argv[1:3]==["run","view"]:\n'
                      ' names={"1":"Tests","2":"Workload image source","3":"Isolated native validation"}\n'
                      ' print(json.dumps({"headSha":os.environ["RUN_SHA"],"name":names[sys.argv[3]],'
                      '"status":"completed","conclusion":os.environ.get("RUN_CONCLUSION","success")}))\n')
        gh.chmod(0o755)
        self.env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ['PATH'],
                        GH_LOG=str(self.log), RUN_SHA=self.reviewed)

    def git(self, *args, cwd=None):
        return subprocess.check_output(['git', *args], cwd=cwd or self.repo,
                                       stderr=subprocess.DEVNULL, text=True)

    def publish(self, merged=None):
        return subprocess.run(['bash', str(SCRIPT), 'v0.5.22', self.reviewed,
                               merged or self.reviewed, str(self.root / 'notes'), '1', '2', '3'],
                              cwd=self.repo, env=self.env, capture_output=True, text=True)

    def assert_no_tag(self):
        self.assertEqual(self.git('tag', '-l'), '')
        if self.log.exists():
            self.assertNotIn('release', self.log.read_text())

    def test_tree_mismatch_stops_before_tag_or_release(self):
        (self.repo / 'unreviewed').write_text('concurrent main change')
        self.git('add', '.')
        self.git('commit', '-m', 'concurrent change')
        merged = self.git('rev-parse', 'HEAD').strip()
        self.git('push', 'origin', 'main')
        result = self.publish(merged)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('tree differs', result.stderr)
        self.assert_no_tag()
        self.assertFalse(self.log.exists())

    def test_failed_run_stops_before_tag(self):
        self.env['RUN_CONCLUSION'] = 'failure'
        self.assertNotEqual(self.publish().returncode, 0)
        self.assert_no_tag()

    def test_wrong_run_sha_stops_before_tag(self):
        self.env['RUN_SHA'] = '0' * 40
        self.assertNotEqual(self.publish().returncode, 0)
        self.assert_no_tag()

    def test_exact_green_tree_publishes_exact_tag(self):
        result = self.publish()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.git('rev-parse', 'v0.5.22^{}').strip(), self.reviewed)
        calls = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertEqual([call[2] for call in calls[:3]], ['1', '2', '3'])
        self.assertEqual(calls[-1][:3], ['release', 'create', 'v0.5.22'])

    def test_existing_remote_tag_is_not_reused(self):
        self.git('tag', 'v0.5.22')
        self.git('push', 'origin', 'refs/tags/v0.5.22')
        self.git('tag', '-d', 'v0.5.22')
        result = self.publish()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('tag already exists', result.stderr)
        self.assert_no_tag()
