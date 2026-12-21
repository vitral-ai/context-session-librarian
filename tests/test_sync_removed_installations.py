"""R9-11c: a profile remembers installation IDs the Registry removed, so the
Host can accept what that installation recorded on this machine."""
import argparse
import io
import json
import tempfile
import unittest
import uuid
from contextlib import redirect_stdout
from pathlib import Path

from csl_sync import command, record_removed_installation, removed_installations, MAX_REMOVED_INSTALLATIONS
from csl_sync_state import State


class RemovedInstallationsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name) / 'profile'
        self.state = State(self.home)
        self.addCleanup(self.state.close)

    def reenroll(self, removed):
        old = self.state.get('device_id')
        if removed:
            self.state.set('removed_device_id', old)
        record_removed_installation(self.state)
        new = str(uuid.uuid4())
        self.state.set('device_id', new)
        self.state.set('removed_device_id', None)
        return old

    def test_only_a_reported_removal_is_remembered(self):
        stale = self.reenroll(removed=False)  # --new-installation without a removal
        self.assertEqual(removed_installations(self.state), [])
        gone = self.reenroll(removed=True)
        self.assertEqual(removed_installations(self.state), [gone])
        self.assertNotIn(stale, removed_installations(self.state))
        # Another profile's removal record never names the current one.
        self.state.set('removed_installations', [gone, self.state.get('device_id')])
        self.assertEqual(removed_installations(self.state), [gone])

    def test_history_is_bounded(self):
        for _ in range(MAX_REMOVED_INSTALLATIONS + 3):
            self.reenroll(removed=True)
        self.assertEqual(len(removed_installations(self.state)), MAX_REMOVED_INSTALLATIONS)

    def test_command_prints_only_the_list(self):
        gone = self.reenroll(removed=True)
        self.state.close()
        out = io.StringIO()
        with redirect_stdout(out):
            command(argparse.Namespace(sync_home=self.home, sync_action='removed-installations', json=True), None)
        self.assertEqual(json.loads(out.getvalue()), {'removed_installations': [gone]})
        self.state = State(self.home)


if __name__ == '__main__':
    unittest.main()
