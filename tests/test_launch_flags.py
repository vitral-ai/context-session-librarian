import contextlib
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import codex_sessions as csl
import csl_transfer as transfer


class LaunchFlagsTests(unittest.TestCase):
    def parse(self, *argv):
        return csl.build_parser().parse_args(argv)

    def test_bare_open_remains_true_and_default_is_false(self):
        for prefix in [("receive", "csl-123456789abc"), ("import", "sample.csl.zip")]:
            args = self.parse(*prefix)
            self.assertFalse(args.open)
            self.assertEqual(args.open_args, [])
            args = self.parse(*prefix, "--open")
            self.assertTrue(args.open)
            self.assertEqual(args.open_args, [])

    def test_open_consumes_all_remaining_arguments_without_interpreting_them(self):
        flags = ["--dangerously-bypass-approvals-and-sandbox", "--model", "example-model",
                 "-c", 'custom="value with spaces"', "--help"]
        for prefix in [("receive", "csl-123456789abc"), ("import", "sample.csl.zip")]:
            args = self.parse(*prefix, "--cwd", "/tmp/project with spaces", "--open", *flags)
            self.assertEqual(args.cwd, Path("/tmp/project with spaces"))
            self.assertEqual(args.open_args, flags)

    def test_csl_options_before_open_still_apply(self):
        args = self.parse("receive", "csl-123456789abc", "--new", "--open", "--no-alt-screen")
        self.assertTrue(args.new)
        self.assertEqual(args.open_args, ["--no-alt-screen"])

    def test_csl_options_after_open_belong_to_child(self):
        args = self.parse("receive", "csl-123456789abc", "--open", "--new")
        self.assertFalse(args.new)
        self.assertEqual(args.open_args, ["--new"])

    def test_unknown_flags_without_open_still_fail(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.parse("receive", "csl-123456789abc", "--dangerously-bypass-approvals-and-sandbox")

    def test_launch_passes_literal_argv_without_shell_and_propagates_exit(self):
        flags = ["--dangerously-bypass-approvals-and-sandbox", "-c", 'test="$(touch /tmp/not-executed); value"']
        with patch.object(transfer.subprocess, "call", return_value=7) as launch, self.assertRaises(SystemExit) as result:
            transfer.open_sessions(["new-session-uuid"], Path("/tmp/project with spaces"), flags)
        self.assertEqual(result.exception.code, 7)
        launch.assert_called_once_with(["codex", "-C", "/tmp/project with spaces", "resume", "--all",
                                        "new-session-uuid", *flags])

    def test_open_keeps_the_recorded_codex_sandbox(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            rollout = Path(root) / "rollout.jsonl"
            rows = [{"type": "session_meta", "payload": {}},
                    {"type": "turn_context", "payload": {"sandbox_policy": {"type": "read-only"}}},
                    {"type": "turn_context", "payload": {"cwd": "C:\\work", "sandbox_policy": {"type": "workspace-write"}}}]
            rollout.write_text("".join(json.dumps(row) + "\n" for row in rows))
            cases = [((), ["--sandbox", "workspace-write"]),
                     (("--no-alt-screen",), ["--no-alt-screen", "--sandbox", "workspace-write"]),
                     (("--sandbox", "read-only"), ["--sandbox", "read-only"]),
                     (("--dangerously-bypass-approvals-and-sandbox",), ["--dangerously-bypass-approvals-and-sandbox"])]
            for flags, expected in cases:
                with patch.object(transfer.subprocess, "call", return_value=0) as launch, self.assertRaises(SystemExit):
                    transfer.open_sessions(["sid"], Path("/w"), list(flags), "codex", {"sid": rollout})
                launch.assert_called_once_with(["codex", "-C", "/w", "resume", "--all", "sid", *expected])
            with patch.object(transfer.subprocess, "call", return_value=0) as launch, self.assertRaises(SystemExit):
                transfer.open_sessions(["sid"], Path("/w"), [], "codex", {"sid": Path(root) / "missing.jsonl"})
            launch.assert_called_once_with(["codex", "-C", "/w", "resume", "--all", "sid"])
            full = Path(root) / "full.jsonl"
            full.write_text("".join(json.dumps(row) + "\n" for row in rows + [
                {"type": "turn_context", "payload": {"sandbox_policy": {"type": "danger-full-access"}}}]))
            with patch.object(transfer.subprocess, "call", return_value=0) as launch, self.assertRaises(SystemExit):
                transfer.open_sessions(["sid"], Path("/w"), [], "codex", {"sid": full})
            launch.assert_called_once_with(["codex", "-C", "/w", "resume", "--all", "sid"])

    def test_native_file_open_keeps_the_recorded_codex_sandbox(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            rollout = Path(root) / "main.jsonl"
            rollout.write_text(json.dumps({"type": "turn_context", "payload": {
                "sandbox_policy": {"type": "workspace-write", "network_access": False}}}) + "\n")
            row = {"id": "sid", "path": str(rollout)}
            with patch.object(transfer.subprocess, "call", return_value=0) as launch, self.assertRaises(SystemExit):
                transfer.open_native(row, Path("/w"), [], "codex")
            launch.assert_called_once_with(["codex", "-C", "/w", "resume", "--all", "sid", "--sandbox", "workspace-write"],
                                           cwd=Path("/w"))
            with patch.object(transfer.subprocess, "call", return_value=0) as launch, self.assertRaises(SystemExit):
                transfer.open_native(row, Path("/w"), [], "claude")
            launch.assert_called_once_with(["claude", "--resume", "sid"], cwd=Path("/w"))


if __name__ == "__main__":
    unittest.main()
