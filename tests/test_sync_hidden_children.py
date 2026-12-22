""".54 (Cold1217): every child the collector's sync path starts is hidden on
Windows; a new subprocess call without creationflags fails here on any OS."""
import ast
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SYNC_PATH = ('csl_sync*.py', 'csl_workspace*.py', 'csl_standalone*.py')
STARTS = {'Popen', 'run', 'call', 'check_call', 'check_output'}


class HiddenChildrenTests(unittest.TestCase):
    def test_every_sync_path_child_is_hidden_on_windows(self):
        found, missing = 0, []
        for pattern in SYNC_PATH:
            for path in sorted(ROOT.glob(pattern)):
                for node in ast.walk(ast.parse(path.read_text(encoding='utf-8'))):
                    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and
                            isinstance(node.func.value, ast.Name) and node.func.value.id == 'subprocess' and
                            node.func.attr in STARTS):
                        found += 1
                        if not any(k.arg == 'creationflags' for k in node.keywords):
                            missing.append(f'{path.name}:{node.lineno}')
        self.assertGreaterEqual(found, 8, 'the scan is not reading the sync modules')
        self.assertEqual(missing, [], 'pass creationflags=NO_WINDOW')

    def test_the_flag_is_windows_only(self):
        import subprocess
        from csl_sync_fs import NO_WINDOW
        self.assertEqual(NO_WINDOW, getattr(subprocess, 'CREATE_NO_WINDOW', 0))


if __name__ == '__main__':
    unittest.main()
