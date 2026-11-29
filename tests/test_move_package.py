import hashlib
import io
import os
import stat
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from csl_bridge_store import BridgeError
import csl_move_package as move


OPERATION = "d1817acd-602c-4b6b-8ead-f101086ed860"


class MovePackageTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.bundle = self.root / "export.csl.zip"
        self.bundle.write_bytes(b"synthetic export bytes")
        self.bundle.chmod(0o600)
        self.destination = move.package_path(self.root, "incoming", OPERATION)

    def frame(self):
        output = io.BytesIO()
        move.stream_package(self.bundle, output)
        return output.getvalue()

    def test_atomic_receive_and_identical_retry(self):
        frame = self.frame()
        for _ in range(2):
            self.assertEqual(move.receive_package(io.BytesIO(frame), self.destination), self.destination)
        self.assertEqual(self.destination.read_bytes(), self.bundle.read_bytes())
        self.assertEqual(self.destination.stat().st_mode & 0o777, 0o600)

        self.bundle.write_bytes(b"another export")
        with self.assertRaisesRegex(BridgeError, "already has a different package"):
            move.receive_package(io.BytesIO(self.frame()), self.destination)
        self.assertNotEqual(self.destination.read_bytes(), self.bundle.read_bytes())

    def test_retry_syncs_directory_after_uncertain_publish(self):
        frame = self.frame()
        real_fsync = os.fsync
        directory_syncs = []

        def sync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                self.assertEqual(self.destination.read_bytes(), self.bundle.read_bytes())
                directory_syncs.append(fd)
                if len(directory_syncs) == 1:
                    raise OSError("injected directory sync failure")
            real_fsync(fd)

        with patch.object(move.os, "fsync", side_effect=sync):
            with self.assertRaisesRegex(OSError, "injected directory sync failure"):
                move.receive_package(io.BytesIO(frame), self.destination)
            self.assertEqual(self.destination.read_bytes(), self.bundle.read_bytes())
            self.assertEqual(move.receive_package(io.BytesIO(frame), self.destination), self.destination)
        self.assertEqual(len(directory_syncs), 2)

    def test_bad_transfers_leave_no_package(self):
        frame = self.frame()
        for payload in (b"bad header\n", frame[:-1], frame+b"trailing", frame[:-1]+b"!"):
            with self.subTest(payload=payload), self.assertRaises(BridgeError):
                move.receive_package(io.BytesIO(payload), self.destination)
            self.assertEqual(list(self.destination.parent.iterdir()), [])
        header = f"{move.MAX_PACKAGE + 1} {hashlib.sha256(b'a').hexdigest()}\n".encode()
        with self.assertRaisesRegex(BridgeError, "limit"):
            move.receive_package(io.BytesIO(header), self.destination)

    def test_failed_ssh_exit_cannot_publish_pull(self):
        def failed():
            raise BridgeError("SSH failed")
        with self.assertRaisesRegex(BridgeError, "SSH failed"):
            move.receive_package(io.BytesIO(self.frame()), self.destination, confirm=failed)
        self.assertFalse(self.destination.exists())

    def test_source_must_be_private_and_non_symlink(self):
        alias = self.root / "alias"
        alias.symlink_to(self.bundle)
        with self.assertRaises(OSError):
            move.stream_package(alias, io.BytesIO())
        self.bundle.chmod(0o644)
        with self.assertRaisesRegex(BridgeError, "private"):
            self.frame()

    def test_push_and_pull_through_remote_helper(self):
        remote_root = self.root / "remote"
        remote_helper = str(Path(move.__file__).resolve())

        def run_remote(alias, helper, action, operation):
            self.assertEqual((alias, helper), ("threadripper", remote_helper))
            return [sys.executable, helper, "--root", str(remote_root), action, operation]

        with patch.object(move, "ssh_command", side_effect=run_remote):
            move.push_package("threadripper", remote_helper, OPERATION, self.bundle)
            received = move.package_path(remote_root, "incoming", OPERATION)
            self.assertEqual(received.read_bytes(), self.bundle.read_bytes())

            outgoing = move.package_path(remote_root, "outgoing", OPERATION)
            os.link(received, outgoing)
            self.assertEqual(
                move.pull_package("threadripper", remote_helper, OPERATION, self.root),
                self.destination,
            )
            self.assertEqual(self.destination.read_bytes(), self.bundle.read_bytes())

    def test_ssh_only_uses_configured_peer_and_canonical_operation(self):
        cmd = move.ssh_command("threadripper", "/home/me/path with spaces/helper.py", "receive", OPERATION)
        self.assertIn("-oStrictHostKeyChecking=yes", cmd)
        self.assertIn("-oForwardAgent=no", cmd)
        self.assertEqual(cmd[-2], "threadripper")
        self.assertIn("'/home/me/path with spaces/helper.py'", cmd[-1])
        for alias, operation in (("-oProxyCommand=bad", OPERATION), ("threadripper", "../bad")):
            with self.assertRaises(BridgeError):
                move.ssh_command(alias, "/home/me/helper.py", "receive", operation)


if __name__ == "__main__":
    unittest.main()
