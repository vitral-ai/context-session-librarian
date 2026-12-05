"""Machine kits use disposable directories and never contact live services."""
import copy
from datetime import datetime, timedelta, timezone
import gzip
import importlib.util
import json
import os
import stat
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace
from uuid import uuid4
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch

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
                    mask = os.umask(0o022)
                    try:
                        subprocess.run(
                            [sys.executable, scripts / "build.py", "--revision", revision,
                             "--machine", "seb-fedora", "--client", client, "--agent", "seb-secrets",
                             "--coordinator", "secrets-fork", "--pair", "secrets-fork", "--out", out],
                            check=True, capture_output=True,
                        )
                    finally:
                        os.umask(mask)
                    if os.name == "posix":
                        self.assertEqual(stat.S_IMODE((out / "machine.json").stat().st_mode), 0o600)
                    subprocess.run(["sha256sum", "--strict", "-c", "SHA256SUMS"],
                                   cwd=out, check=True, capture_output=True)
                    self.assertEqual(gzip.decompress((out / "csl.tar.gz").read_bytes()), archive)
                    config = json.loads((out / "machine.json").read_text())
                    self.assertEqual(config["client"], client)
                    self.assertEqual(config["machine"], "seb-fedora")
                    self.assertEqual(config["agent"], "seb-secrets")
                    self.assertEqual(config["coordinator"], "secrets-fork")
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


    def test_join_hands_off_confirmed_managed_app_server(self):
        owner = (210, 3, 4, 5)
        with TemporaryDirectory() as directory:
            home = Path(directory)
            daemon = home / "app-server-daemon"
            daemon.mkdir(mode=0o700)
            record = daemon / "daemon.pid"
            KIT.write_json(record, {"pid": owner[0]})
            plan = {"socket": str(home / "app-server-control.sock"), "codex": "/fixture/codex",
                    "codex_home": str(home)}
            status = SimpleNamespace(returncode=0, stdout=json.dumps({
                "status": "running", "backend": "pid", "socketPath": plan["socket"],
                "managedCodexPath": str(home / "packages/app-server-daemon/current/codex"),
            }))
            with (patch.object(KIT, "socket_owner", side_effect=[owner, None]),
                  patch.object(KIT, "active", return_value=False),
                  patch.object(KIT, "confirm_on_terminal", return_value=True) as confirm,
                  patch.object(KIT.subprocess, "run", return_value=status) as run):
                KIT.check_runtime_path(plan, handoff=True)
            KIT.write_json(record, {"pid": owner[0] + 1})
            with patch.object(KIT.subprocess, "run", return_value=status):
                self.assertIsNone(KIT.managed_daemon(plan, owner[0]))
        self.assertIn("may disconnect", confirm.call_args.args[0])
        self.assertIn("app-server daemon stop", confirm.call_args.args[0])
        self.assertEqual([call.args[0][-1] for call in run.call_args_list], ["version"])
        self.assertEqual(run.call_args.kwargs["env"]["CODEX_HOME"], plan["codex_home"])

    def test_join_handoff_never_stops_a_changed_or_unconfirmed_owner(self):
        plan = {"socket": "/fixture/app-server-control.sock", "codex": "/fixture/codex",
                "codex_home": "/fixture"}
        owner = (210, 3, 4, 5)
        for answer, replacement, message in ((False, owner, "cancelled"), (True, (211, 3, 5, 6), "still owns")):
            with (patch.object(KIT, "socket_owner", side_effect=[owner, replacement]),
                  patch.object(KIT, "active", return_value=False),
                  patch.object(KIT, "confirm_on_terminal", return_value=answer),
                  patch.object(KIT, "managed_daemon", return_value=(["codex"], {})),
                  patch.object(KIT.subprocess, "run") as run, self.assertRaisesRegex(KIT.KitError, message)):
                KIT.check_runtime_path(plan, handoff=True)
            run.assert_not_called()
        with (patch.object(KIT, "socket_owner", side_effect=[owner, None]),
              patch.object(KIT, "active", return_value=False),
              patch.object(KIT, "confirm_on_terminal", return_value=True) as confirm,
              patch.object(KIT, "managed_daemon", return_value=None),
              patch.object(KIT.subprocess, "run") as run):
            KIT.check_runtime_path(plan, handoff=True)
        self.assertIn("original terminal", confirm.call_args.args[0])
        run.assert_not_called()

    def test_join_archives_only_the_expired_unfinished_kit(self):
        config = {"invite": str(uuid4()), "machine": "fixture", "agent": "worker", "client": "codex"}
        incoming = dict(config, invite=str(uuid4()))
        now = datetime.now(timezone.utc)
        expired = (now - timedelta(minutes=1)).isoformat()
        future = (now + timedelta(minutes=1)).isoformat()
        for expires_at, connected, expected in (
            (expired, False, None), (future, False, "still valid"), (expired, True, "issued credentials"),
        ):
            with self.subTest(expires_at=expires_at, connected=connected), TemporaryDirectory() as directory:
                parent = Path(directory)
                root, units = parent / "machine-kit", parent / "units"
                root.mkdir(mode=0o700)
                units.mkdir(mode=0o700)
                (root / "credentials").mkdir(mode=0o700)
                plan = {"kit": config, "invite_expires_at": expires_at}
                KIT.write_json(root / "adapter.json", {"agents": {}})
                KIT.write_json(root / "plan.json", plan)
                if connected:
                    KIT.write_json(root / "join-connected.json", {"id": config["invite"]})
                unit = units / KIT.APP
                KIT.write(unit, b"fixture unit")
                with (patch.multiple(KIT, ROOT=root, UNITS=units, ADAPTER=root / "adapter.json",
                                     CREDS=root / "machine.creds", PLAN=root / "plan.json"),
                      patch.object(KIT, "verify_units") as verify,
                      patch.object(KIT, "unit_stopped", return_value=True),
                      patch.object(KIT, "confirm_on_terminal") as confirm,
                      patch.object(KIT, "ctl") as ctl):
                    if expected:
                        with self.assertRaisesRegex(KIT.KitError, expected):
                            KIT.archive_expired_join(plan, incoming)
                        self.assertTrue(root.exists())
                        self.assertTrue(unit.exists())
                        ctl.assert_not_called()
                    else:
                        KIT.archive_expired_join(plan, incoming)
                        saved = parent / ("machine-kit-" + config["invite"])
                        self.assertFalse(root.exists())
                        self.assertEqual(json.loads((saved / "plan.json").read_text()), plan)
                        self.assertEqual((saved / "saved-user-units" / KIT.APP).read_bytes(), b"fixture unit")
                        verify.assert_called_once_with(plan)
                        self.assertEqual([call.args for call in ctl.call_args_list],
                                         [("disable", KIT.APP), ("daemon-reload",)])
                    confirm.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("nkeys"), "optional NKeys SDK unavailable")
    def test_lost_claim_reply_preserves_the_exact_keys_across_a_new_invite(self):
        from csl_comms_bootstrap import BootstrapError
        from csl_comms_join import claim_and_install

        with TemporaryDirectory() as directory:
            home = Path(directory)
            root = home / ".config/csl/machine-kit"
            root.mkdir(mode=0o700, parents=True)
            (root / "credentials").mkdir(mode=0o700)
            expiry = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
            invite, session = str(uuid4()), str(uuid4())
            config = {"invite": invite, "machine": "fixture", "name": "worker", "agent": "worker",
                      "client": "codex"}
            plan = {"kit": config, "invite_expires_at": expiry}
            KIT.write_json(root / "adapter.json", {"agents": {}})
            relay_calls = []

            def relay(endpoint, request, *, expires_at):
                saved = json.loads(KIT.private(root / "join-claim.json").read_text())
                self.assertEqual(saved, {"id": invite, "session": session, "machine_key": request["machine_key"],
                                         "agent_key": request["agent_key"]})
                relay_calls.append(request)
                raise BootstrapError("fixture response lost")

            with (patch.multiple(KIT, ROOT=root, HOME=home, ADAPTER=root / "adapter.json",
                                 CREDS=root / "machine.creds", SEED=root / "machine.seed"),
                  patch("csl_comms_join.relay_request", side_effect=relay),
                  patch.object(KIT, "ctl") as ctl):
                def attempt():
                    with self.assertRaisesRegex(BootstrapError, "response lost"):
                        claim_and_install(KIT, {"id": invite, "expires_at": expiry}, "a" * 64,
                                          "https://join.example", {}, session)

                native_sync = os.fsync
                directories = []

                def fail_at_config(descriptor):
                    if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
                        directories.append(path)
                        if path == root.parent:
                            raise OSError('synthetic directory sync failure')
                    native_sync(descriptor)

                with (patch("csl_comms_join.os.fsync", side_effect=fail_at_config),
                      self.assertRaisesRegex(BootstrapError, "durably save")):
                    claim_and_install(KIT, {"id": invite, "expires_at": expiry}, "a" * 64,
                                      "https://join.example", {}, session)
                self.assertEqual(directories, [root, root.parent])
                self.assertEqual(relay_calls, [])

                def track_sync(descriptor):
                    if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                        directories.append(Path(os.readlink(f"/proc/self/fd/{descriptor}")))
                    native_sync(descriptor)

                directories.clear()
                with patch("csl_comms_join.os.fsync", side_effect=track_sync):
                    attempt()
                self.assertEqual(directories, [root, root.parent, root.parent.parent, home])
                self.assertFalse(KIT.CREDS.exists())
                self.assertEqual(list((root / "credentials").iterdir()), [])
                with self.assertRaisesRegex(KIT.KitError, "already be claimed"):
                    KIT.archive_expired_join(plan, dict(config, invite=str(uuid4())))
                attempt()
                self.assertEqual(relay_calls, [relay_calls[0]] * 2)
                # Earlier releases could have sent the same request without a journal.
                (root / "join-claim.json").unlink()
                with self.assertRaisesRegex(KIT.KitError, "already be claimed"):
                    KIT.archive_expired_join(plan, dict(config, invite=str(uuid4())))
                ctl.assert_not_called()
                self.assertTrue(root.is_dir())

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux connector lock")
    def test_claude_offline_boundary_uses_private_routes_after_foreign_claim(self):
        if importlib.util.find_spec("nats") is None:
            self.skipTest("optional NATS SDK unavailable")
        from csl_bridge_store import Store
        from csl_nats import ClaudeInbox
        from csl_nats_claude_fallback import surface_offline
        from csl_nats_machine import Machine

        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            bridge = root / "bridge"
            mailbox = root / "mailbox"
            adapter = root / "adapter.json"
            creds = root / "agent.creds"
            session = str(uuid4())
            routes = root / "senders.json"
            shared_routes = root / "sender-routes.json"
            original = {"senders": {"claude-agent": str(root / "other.json")},
                        "nats_recipients": ["claude-agent"]}
            KIT.write_json(shared_routes, original)
            with patch.object(KIT, "ROOT", root), patch.object(KIT, "ADAPTER", adapter):
                launcher = KIT.launcher_source()
            KIT.write(creds, b"synthetic fixture, never used")
            KIT.write_json(adapter, {
                "tenant": "vi", "servers": ["tls://example.invalid:4222"], "cafile": "unused",
                "connector_home": str(bridge),
                "agents": {"claude-agent": {"credentials": str(creds), "session": session, "cli": "claude",
                                            "mailbox_home": str(mailbox), "claude_config": str(root / "profile")}},
            })
            Store(bridge, create=True).close()
            store = Store(mailbox, create=True)
            self.addCleanup(store.close)
            with store.transaction() as db:
                db.execute("INSERT INTO agents VALUES (?,?)", ("claude-agent", session))
            inbox = ClaudeInbox(store, "vi", "claude-agent", session)
            machine = SimpleNamespace(routes=routes, receivers=SimpleNamespace(path=adapter))
            Machine.sender(machine, "claude-agent", True)
            with (patch("csl_agents.SENDER_ROUTES", shared_routes), patch.dict(os.environ),
                  patch.object(sys, "path", sys.path.copy()),
                  patch("runpy.run_path") as dispatch,
                  patch("csl_nats_claude_fallback.pull_at_boundary", new_callable=AsyncMock) as pull):
                os.environ.pop("CSL_NATS_CONFIG", None)
                dispatch.side_effect = lambda *_args, **_kwargs: self.assertTrue(
                    surface_offline(inbox, 1, Mock()),
                )
                exec(compile(launcher, "kit-launcher.py", "exec"), {})
                dispatch.assert_called_once()
                self.assertEqual(pull.await_args.args[2], adapter)
            Machine.sender(machine, "claude-agent", False)
            self.assertEqual(json.loads(routes.read_text()), {"senders": {}, "nats_recipients": []})
            self.assertEqual(json.loads(shared_routes.read_text()), original)
