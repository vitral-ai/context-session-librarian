"""Machine kits use disposable directories and never contact live services."""
import copy
import gzip
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts/new-machine"
SPEC = importlib.util.spec_from_file_location("machine_kit", SCRIPTS / "kit.py")
KIT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(KIT)


class MachineKitTests(unittest.TestCase):
    def test_build_both_clients_with_exact_release_and_peers(self):
        if not shutil.which("git") or not shutil.which("sha256sum"):
            self.skipTest("Git and sha256sum are required by the kit builder")
        with TemporaryDirectory() as directory:
            root = Path(directory) / "fixture-repo"
            scripts = root / "scripts/new-machine"
            shutil.copytree(SCRIPTS, scripts)
            (root / "VERSION").write_text("1.2.3\n")
            subprocess.run(["git", "init", "-q", root], check=True)
            subprocess.run(["git", "-C", root, "add", "."], check=True)
            subprocess.run(["git", "-C", root, "-c", "user.name=Fixture",
                            "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture"], check=True)
            revision = subprocess.check_output(["git", "-C", root, "rev-parse", "HEAD"], text=True).strip()
            archive = subprocess.check_output(["git", "-C", root, "archive", revision])
            for client in ("codex", "claude"):
                with self.subTest(client=client):
                    out = Path(directory) / client
                    subprocess.run(
                        [sys.executable, scripts / "build.py", "--revision", revision,
                         "--machine", "seb-fedora", "--client", client, "--agent", "seb-secrets",
                         "--coordinator", "comms-orchestrator", "--pair", "secrets-fork", "--out", out],
                        check=True, capture_output=True,
                    )
                    subprocess.run(["sha256sum", "--strict", "-c", "SHA256SUMS"],
                                   cwd=out, check=True, capture_output=True)
                    self.assertEqual(gzip.decompress((out / "csl.tar.gz").read_bytes()), archive)
                    config = json.loads((out / "machine.json").read_text())
                    self.assertEqual(config["client"], client)
                    self.assertEqual(config["machine"], "seb-fedora")
                    self.assertEqual(config["agent"], "seb-secrets")
                    self.assertEqual(config["coordinator"], "comms-orchestrator")
                    self.assertEqual(config["pairs"], ["secrets-fork"])
                    self.assertEqual(set(p.name for p in out.iterdir()), {
                        "README.md", "OWNER.md", "install.sh", "uninstall.sh", "kit.py",
                        "csl.tar.gz", "machine.json", "SHA256SUMS",
                    })

    def test_machine_claim_rejects_extra_authority_and_wrong_key(self):
        plan = {"kit": {"tenant": "vi", "machine": "seb-fedora"}}
        public = "fixture-user-public-key"
        claim = {
            "name": "csl-adapter-seb-fedora-provision",
            "sub": public,
            "nats": {
                "sub": {"allow": ["csl.vi.adapter.seb-fedora.provision"]},
                "resp": {"max": 1, "ttl": 15_000_000_000},
            },
        }
        KIT.validate_claim(claim, plan, public)
        for changed in (
            {"sub": {"allow": ["csl.vi.adapter.*.provision"]}},
            {"pub": {"allow": [">"]}},
            {"resp": {"max": 2, "ttl": 15_000_000_000}},
            {"bearer_token": True},
        ):
            with self.subTest(changed=changed):
                wrong = copy.deepcopy(claim)
                wrong["nats"].update(changed)
                with self.assertRaises(KIT.KitError):
                    KIT.validate_claim(wrong, plan, public)
        with self.assertRaises(KIT.KitError):
            KIT.validate_claim(claim, plan, "different-public-key")

    def test_connector_lifetimes_are_independent(self):
        plan = {"codex": "/usr/bin/codex", "codex_home": "/owner/.codex"}
        units = KIT.unit_files(plan)
        self.assertEqual(set(units), set(KIT.SERVICES))
        self.assertIn('"--listen" "unix://"', units[KIT.APP])
        for name in (KIT.PRIMARY, KIT.STANDBY):
            with self.subTest(name=name):
                self.assertIn('"--wait-for-owner"', units[name])
                self.assertNotIn("PartOf=", units[name])
                self.assertNotIn("BindsTo=", units[name])

    def test_foreign_unit_refuses_before_restart(self):
        with TemporaryDirectory() as directory, patch.object(KIT, "UNITS", Path(directory)):
            foreign = Path(directory) / KIT.APP
            foreign.write_text("unrelated unit")
            foreign.chmod(0o600)
            with patch.object(KIT, "ctl") as ctl, self.assertRaises(KIT.KitError):
                KIT.verify_units({"codex": "/usr/bin/codex", "codex_home": "/owner/.codex"})
            ctl.assert_not_called()
            self.assertEqual(foreign.read_text(), "unrelated unit")
