"""User-local CSL setup. Run through the checksummed shell entry points."""
import argparse
import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import ssl
import stat
import struct
import subprocess
import sys
import tarfile
from tempfile import NamedTemporaryFile

KIT = Path(__file__).resolve().parent
HOME = Path.home()
CONFIG = HOME / ".config/csl"
ROOT = CONFIG / "machine-kit"
UNITS = HOME / ".config/systemd/user"
APP = "csl-kit-app-server.service"
PRIMARY = "csl-kit-connector.service"
STANDBY = "csl-kit-connector-standby.service"
SERVICES = (PRIMARY, STANDBY, APP)
PYTHON = ROOT / "venv/bin/python"
RELEASE = ROOT / "release"
ADAPTER = ROOT / "adapter.json"
MACHINE = ROOT / "machine.json"
CREDS = ROOT / "machine.creds"
SEED = ROOT / "machine.seed"
PLAN = ROOT / "plan.json"
JOIN_CONFIG = ROOT / "join-kit.json"
SYSTEM_CA_BUNDLES = (Path("/etc/pki/tls/certs/ca-bundle.crt"), Path("/etc/ssl/certs/ca-certificates.crt"))
DEPENDENCIES = ("nats-py==2.17.0", "nkeys==0.2.1", "PyNaCl==1.6.2")


class KitError(Exception):
    pass


def private(path, *, directory=False):
    info = path.lstat()
    check = stat.S_ISDIR if directory else stat.S_ISREG
    if not check(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise KitError(f"Expected an owned private {'directory' if directory else 'file'}: {path}")
    return path


def write(path, data, mode=0o600):
    with NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        pending = Path(temporary.name)
        try:
            os.fchmod(temporary.fileno(), mode)
            temporary.write(data)
            temporary.flush()
            os.fsync(temporary.fileno())
            os.replace(pending, path)
        finally:
            pending.unlink(missing_ok=True)


def write_json(path, data):
    write(path, (json.dumps(data, indent=2) + "\n").encode())


def ctl(*command, check=True, capture=False):
    return subprocess.run(
        ["systemctl", "--user", *command], check=check, timeout=30,
        stdout=subprocess.PIPE if capture else None, text=True,
    )


def csl(*args, **kwargs):
    return subprocess.run([PYTHON, RELEASE / "csl", *args], check=True, timeout=25, **kwargs)


def load_plan():
    private(ROOT, directory=True)
    plan = json.loads(private(PLAN).read_text())
    manifest = KIT / "machine.json"
    config = json.loads((manifest if manifest.is_file() else private(JOIN_CONFIG)).read_text())
    if plan["kit"] != config:
        raise KitError("The installed machine belongs to a different kit")
    return plan


@contextmanager
def locked_config():
    import fcntl

    CONFIG.mkdir(parents=True, exist_ok=True, mode=0o700)
    private(CONFIG, directory=True)
    fd = os.open(CONFIG, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def quote(value, *, argument=True):
    # ExecStart does its own variable/specifier expansion even inside quotes.
    value = str(value).replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    return '"' + (value.replace("$", "$$") if argument else value) + '"'


def unit_files(plan):
    command = [
        plan["codex"], "--dangerously-bypass-approvals-and-sandbox",
        "-c", "approval_policy=never", "-c", "sandbox_mode=danger-full-access",
        "app-server", "--listen", "unix://",
    ]
    connector = [PYTHON, RELEASE / "csl", "bridge", "--home", ROOT / "bridge", "run", "--wait-for-owner"]
    return {
        APP: ("[Unit]\nDescription=CSL kit Codex app-server\n\n[Service]\nType=exec\n"
              f"Environment={quote('CODEX_HOME=' + plan['codex_home'], argument=False)}\n"
              "UMask=0077\nExecStart=" + " ".join(map(quote, command)) +
              "\nRestart=on-failure\nRestartSec=2s\nTimeoutStopSec=10s\n\n"
              "[Install]\nWantedBy=default.target\n"),
        **{
            name: ("[Unit]\nDescription=CSL kit connector " + description +
                   f"\nAfter={APP}\nWants={APP}\n\n[Service]\nType=exec\nUMask=0077\n"
                   f"Environment={quote('CSL_NATS_CONFIG=' + str(ADAPTER), argument=False)}\n"
                   f"Environment={quote('CSL_NATS_MACHINE_CONFIG=' + str(MACHINE), argument=False)}\n"
                   "ExecStart=" + " ".join(map(quote, connector)) +
                   "\nRestart=on-failure\nRestartSec=2s\nKillMode=control-group\nTimeoutStopSec=10s\n\n"
                   "[Install]\nWantedBy=default.target\n")
            for name, description in ((PRIMARY, "primary"), (STANDBY, "standby"))
        },
    }


def verify_units(plan):
    for name, contents in unit_files(plan).items():
        path = UNITS / name
        if os.path.lexists(path) and private(path).read_text() != contents:
            raise KitError(f"Conflicting unit: {path}")
        result = ctl("show", name, "--property=FragmentPath", "--value", check=False, capture=True)
        if result.stdout.strip() not in ("", str(path)):
            raise KitError(f"Conflicting systemd unit fragment: {name}")


def socket_owner(path, *, departed=None):
    try:
        info = path.stat()
    except FileNotFoundError:
        if os.path.lexists(path):
            raise KitError(f"Stale app-server socket needs owner inspection: {path}") from None
        return None
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
        raise KitError(f"Shared app-server path is not an owned socket: {path}")
    identity = (info.st_dev, info.st_ino, info.st_ctime_ns)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(1)
        try:
            probe.connect(str(path))
        except ConnectionRefusedError:
            if departed is not None and identity == departed[1:]:
                return None
            raise KitError(f"Stale app-server socket needs owner inspection: {path}") from None
        except OSError:
            raise KitError(f"Could not verify the existing app-server socket: {path}") from None
        pid, uid, _ = struct.unpack("3i", probe.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    after = path.stat()
    if uid != os.getuid() or identity != (after.st_dev, after.st_ino, after.st_ctime_ns):
        raise KitError("The shared app-server socket owner changed. Retry the same invite.")
    return (pid, *identity)


def confirm_on_terminal(message):
    # Join's stdin holds the invite payload. Only a controlling terminal can
    # authorize a local handoff.
    try:
        with (open("/dev/tty", "r", encoding="utf-8") as reader,
              open("/dev/tty", "w", encoding="utf-8") as writer):
            writer.write(message + " [y/N] ")
            writer.flush()
            return reader.readline().strip().lower() in ("y", "yes")
    except OSError:
        raise KitError("Run the same invite in an interactive terminal to confirm the app-server handoff.") from None


def managed_daemon(plan, socket_pid):
    command = [plan["codex"], "app-server", "daemon"]
    env = {**os.environ, "CODEX_HOME": plan["codex_home"]}
    try:
        result = subprocess.run([*command, "version"], env=env, capture_output=True,
                                text=True, timeout=10, check=False)
        if result.returncode:
            return None
        status = json.loads(result.stdout)
        if (status.get("status"), status.get("backend"), status.get("socketPath")) != (
                "running", "pid", plan["socket"]):
            return None
        # Codex version probes the socket and reports the backend separately.
        # Check the backend's record against the kernel's socket peer PID.
        home = Path(plan["codex_home"]).resolve()
        managed = Path(status["managedCodexPath"])
        legacy = managed.is_relative_to(home / "packages/standalone")
        record = home / "app-server-daemon" / ("app-server.pid" if legacy else "daemon.pid")
        fd = os.open(record, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
                return None
            pid = json.loads(stream.read(4097)).get("pid")
        if type(pid) is int and pid > 0 and pid == socket_pid:
            return command, env
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.TimeoutExpired):
        pass
    return None


def check_runtime_path(plan, *, handoff=False):
    path = Path(plan["socket"])
    before = socket_owner(path)
    if before is None or active(APP):
        return
    if not handoff:
        raise KitError("An app-server already owns the shared socket. Close it normally before activation.")
    managed = managed_daemon(plan, before[0])
    if managed is None:
        if not confirm_on_terminal(
                f"An unmanaged app-server owns {path}. Close it from its original terminal, then continue here?"):
            raise KitError("App-server handoff cancelled. Retry the same invite when ready.")
    else:
        if not confirm_on_terminal(
                f"Stop the Codex daemon for {plan['codex_home']} and start the CSL app-server? "
                "Open Codex sessions may disconnect."):
            raise KitError("App-server handoff cancelled. Retry the same invite when ready.")
        now = socket_owner(path, departed=before)
        if now is None:
            return
        if now != before or managed_daemon(plan, before[0]) is None or socket_owner(path) != before:
            raise KitError("The shared app-server socket owner changed. Retry the same invite.")
        command, env = managed
        try:
            subprocess.run([*command, "stop"], env=env, capture_output=True, timeout=330, check=True)
        except (OSError, subprocess.SubprocessError):
            raise KitError("Codex daemon stop did not finish. Close it normally and retry the same invite.") from None
    if socket_owner(path, departed=before) is not None:
        raise KitError("The existing app-server still owns the socket. Close it normally and retry the same invite.")


def active(unit):
    return ctl("is-active", "--quiet", unit, check=False).returncode == 0


def unit_stopped(unit):
    result = ctl("show", unit, "--property=ActiveState", "--value", check=False, capture=True)
    state = result.stdout.strip()
    if not state:
        raise KitError(f"Could not verify user service state: {unit}")
    return state in ("inactive", "failed")


def launcher_source():
    # The same Python launcher is used by the kit CLI and by installed Claude
    # hooks, even when a native session starts without any CSL environment.
    return f"""#!/usr/bin/env python3
import os
from pathlib import Path
import runpy
import sys

sys.path.insert(0, {str(RELEASE)!r})
os.environ["CSL_NATS_CONFIG"] = {str(ADAPTER)!r}
import csl_agents
csl_agents.SENDER_ROUTES = Path({str(ROOT / "senders.json")!r})
runpy.run_path({str(RELEASE / "csl")!r}, run_name="__main__")
"""


def archive_expired_join(plan, join_config):
    old = plan["kit"]
    try:
        from uuid import UUID

        prior_id = old["invite"]
        if str(UUID(prior_id)) != prior_id or prior_id == join_config["invite"]:
            raise ValueError
        if any(old[field] != join_config[field] for field in ("machine", "agent", "client")):
            raise ValueError
    except (KeyError, TypeError, ValueError, AttributeError):
        raise KitError("The installed machine belongs to a different kit or invitation.") from None
    adapter = json.loads(private(ADAPTER).read_text())
    credentials = private(ROOT / "credentials", directory=True)
    if (os.path.lexists(ROOT / "join-connected.json") or os.path.lexists(CREDS)
            or adapter["agents"] != {} or any(credentials.iterdir())):
        raise KitError("The earlier kit has issued credentials or an agent binding. Ask the owner to check it.")
    if "invite_expires_at" in plan:
        try:
            expiry = datetime.fromisoformat(plan["invite_expires_at"])
            if expiry.utcoffset() != timezone.utc.utcoffset(None):
                raise ValueError
        except (TypeError, ValueError):
            raise KitError("The earlier kit has an invalid expiry. Ask the owner to check it.") from None
        if expiry > datetime.now(timezone.utc):
            raise KitError("The earlier invite is still valid. Finish it or retry this invite after it expires.")
    elif not confirm_on_terminal(f"Set aside the unfinished kit for invite {prior_id} and use the new invite?"):
        # Earlier kits never saved an expiry. The operator must confirm that
        # the unused kit can be archived.
        raise KitError("Earlier kit retained. Retry when ready to set it aside.")

    archived = ROOT.with_name(f"{ROOT.name}-{prior_id}")
    if os.path.lexists(archived):
        raise KitError(f"An archive for the earlier invite already exists: {archived}")
    verify_units(plan)
    installed = [name for name in SERVICES if (UNITS / name).is_file()]
    running = {name for name in SERVICES if not unit_stopped(name)}
    if running.difference(installed):
        raise KitError("A kit service has no matching installed unit. Ask the owner to inspect it.")
    if (ROOT / "bridge/connector.sock").exists() and not running.intersection((PRIMARY, STANDBY)):
        raise KitError("An unmanaged connector is using the earlier kit. Close it before continuing.")
    if running and not confirm_on_terminal("Stop the earlier kit services and continue? Open Codex sessions may disconnect."):
        raise KitError("Earlier kit retained. Retry when ready to set it aside.")
    saved = ROOT / "saved-user-units"
    if installed:
        saved.mkdir(mode=0o700, exist_ok=True)
        private(saved, directory=True)
        for name in installed:
            if os.path.lexists(saved / name):
                raise KitError("An earlier archived unit already exists. Ask the owner to inspect the kit.")
        ctl("disable", "--now", *installed)
        if not all(unit_stopped(name) for name in SERVICES):
            raise KitError("An earlier kit service is still active.")
        for name in installed:
            (UNITS / name).rename(saved / name)
    if os.path.lexists(saved):
        private(saved, directory=True)
        ctl("daemon-reload")
    ROOT.rename(archived)
    print(f"Earlier kit saved at {archived}.", file=sys.stderr, flush=True)


def prepare(*, archive=None, join_config=None, join_expiry=None):
    if os.path.lexists(ROOT):
        plan = load_plan()
        if join_config is not None and plan["kit"] != join_config:
            archive_expired_join(plan, join_config)
        else:
            if join_config is None:
                print(public_key())
            elif join_expiry is not None and "invite_expires_at" not in plan:
                plan["invite_expires_at"] = join_expiry
                write_json(PLAN, plan)
            return
    if not sys.platform.startswith("linux"):
        raise KitError("The machine kit requires Linux and systemd user services")
    codex = shutil.which("codex")
    if not codex:
        raise KitError("Install Codex and make it available on PATH")
    config = join_config if join_config is not None else json.loads((KIT / "machine.json").read_text())
    if config["client"] == "claude" and not shutil.which("claude"):
        raise KitError("Install Claude Code and make it available on PATH")
    codex_home = Path(os.environ.get("CODEX_HOME", HOME / ".codex")).expanduser().absolute()
    plan = {
        "kit": config, "codex": codex, "codex_home": str(codex_home),
        "claude_home": str(Path(os.environ.get("CLAUDE_CONFIG_DIR", HOME / ".claude")).expanduser().absolute()),
        "socket": str(codex_home / "app-server-control/app-server-control.sock"),
    }
    ctl("show-environment", capture=True)
    for name in SERVICES:
        result = ctl("show", name, "--property=LoadState", "--value", check=False, capture=True)
        if os.path.lexists(UNITS / name) or result.stdout.strip() == "loaded":
            raise KitError(f"Existing unit: {name}")
    ca = KIT / "ca.pem" if config["bundled_ca"] else next(
        (bundle for bundle in SYSTEM_CA_BUNDLES if bundle.is_file()), None,
    )
    if ca is None:
        raise KitError("System CA bundle missing; install ca-certificates or use a kit with an approved public CA")
    ssl.create_default_context(cafile=str(ca))
    ROOT.mkdir(mode=0o700)
    try:
        RELEASE.mkdir()
        with tarfile.open(archive or KIT / "csl.tar.gz") as package:
            package.extractall(RELEASE, filter="data")
        subprocess.run([sys.executable, "-m", "venv", ROOT / "venv"], check=True, timeout=90)
        subprocess.run(
            [PYTHON, "-m", "pip", "--disable-pip-version-check", "--isolated", "install",
             "--index-url", "https://pypi.org/simple", *DEPENDENCIES],
            check=True, timeout=180, stdout=sys.stderr,
        )
        version = csl("--version", capture_output=True, text=True).stdout.strip()
        if version != "CSL " + config["version"]:
            raise KitError("Release version does not match the kit")
        if config["bundled_ca"]:
            write(ROOT / "ca.pem", ca.read_bytes())
            ca = ROOT / "ca.pem"
        for name in ("bridge", "credentials", "mailboxes", "bin"):
            (ROOT / name).mkdir()
        write_json(ADAPTER, {
            "tenant": config["tenant"], "servers": config["servers"], "cafile": str(ca),
            "connector_home": str(ROOT / "bridge"), "agents": {},
        })
        write_json(MACHINE, {
            "machine": config["machine"], "credentials": str(CREDS),
            "credentials_dir": str(ROOT / "credentials"), "mailbox_dir": str(ROOT / "mailboxes"),
            "claude_configs": [plan["claude_home"]] if config["client"] == "claude" else [],
            "sender_routes": str(ROOT / "senders.json"), "launcher": str(ROOT / "launcher.py"),
        })
        csl("bridge", "--home", ROOT / "bridge", "init", "--id", "machine-kit",
            "--runtime-socket", plan["socket"], stdout=subprocess.DEVNULL)
        write(ROOT / "launcher.py", launcher_source().encode())
        write(ROOT / "bin/csl", ("#!/bin/sh\nexec " +
                               shlex.join([str(PYTHON), str(ROOT / "launcher.py")]) + ' "$@"\n').encode(), 0o700)
        if join_config is not None:
            write_json(JOIN_CONFIG, config)
            if join_expiry is not None:
                plan["invite_expires_at"] = join_expiry
        write_json(PLAN, plan)
        if join_config is None:
            print(public_key())
    except BaseException:
        shutil.rmtree(ROOT)
        raise


def public_key():
    return subprocess.check_output([PYTHON, Path(__file__).resolve(), "_key"], timeout=15, text=True).strip()


def sdk_path():
    sys.path.insert(0, str(RELEASE))


def key():
    sdk_path()
    from csl_secrets_person import new_key, public_of, wipe
    if os.path.lexists(CREDS):
        from csl_nats_renewal import current_claims
        print(current_claims(CREDS)["sub"])
        return
    if not os.path.lexists(SEED):
        seed, public = new_key()
        try:
            write(SEED, bytes(seed) + b"\n")
        finally:
            wipe(seed)
    else:
        public = public_of(private(SEED).read_bytes().strip())
    print(public)


def validate_claim(claim, plan, public):
    kit = plan["kit"]
    subject = f"csl.{kit['tenant']}.adapter.{kit['machine']}.provision"
    expected = {
        "sub": {"allow": [subject]},
        "resp": {"max": 1, "ttl": 15_000_000_000},
    }
    nats = claim.get("nats", {})
    if (claim.get("sub") != public or claim.get("name") != f"csl-adapter-{kit['machine']}-provision"
            or any(nats.get(field) != value for field, value in expected.items())
            or nats.get("pub", {}).get("allow") or nats.get("bearer_token")):
        raise KitError("JWT key, machine name or provisioning permissions do not match this kit")


def provision_jwt(path, digest):
    sdk_path()
    from csl_nats_renewal import claims
    from csl_secrets_person import creds_text, public_of, wipe
    plan = load_plan()
    with private(path).open("rb") as source:
        raw = source.read(16385)
    if len(raw) > 16384 or hashlib.sha256(raw).hexdigest() != digest:
        raise KitError("JWT file digest or size differs")
    token = raw.decode("ascii").strip()
    if not SEED.exists():
        from csl_nats_renewal import JWT_START
        existing = private(CREDS).read_text().splitlines()
        if existing[existing.index(JWT_START) + 1] != token:
            raise KitError("JWT differs from the installed machine credential")
        return
    seed = bytearray(private(SEED).read_bytes().strip())
    try:
        validate_claim(claims(token, require_expiry=False), plan, public_of(seed))
        write(CREDS, creds_text(token, seed).encode("ascii"))
    finally:
        wipe(seed)


async def broker_check():
    import nats
    adapter = json.loads(private(ADAPTER).read_text())
    tls = ssl.create_default_context(cafile=adapter["cafile"])
    for url in adapter["servers"]:
        connection = await nats.connect(
            servers=[url], tls=tls, user_credentials=str(private(CREDS)), connect_timeout=3,
            allow_reconnect=False, max_reconnect_attempts=0,
        )
        try:
            await connection.flush(timeout=3)
        finally:
            await connection.close()


def finish(jwt, digest):
    plan = load_plan()
    verify_units(plan)
    check_runtime_path(plan)
    subprocess.run([PYTHON, Path(__file__).resolve(), "_jwt", jwt, digest], check=True, timeout=15)
    subprocess.run([PYTHON, Path(__file__).resolve(), "_broker"], check=True, timeout=18)
    UNITS.mkdir(parents=True, exist_ok=True)
    for name, contents in unit_files(plan).items():
        write(UNITS / name, contents.encode())
    ctl("daemon-reload")
    try:
        ctl("start", APP)
        subprocess.run([PYTHON, Path(__file__).resolve(), "_runtime"], check=True, timeout=15)
        ctl("start", PRIMARY, STANDBY)
        ctl("enable", *SERVICES)
    except BaseException:
        ctl("disable", "--now", *SERVICES, check=False)
        raise
    SEED.unlink(missing_ok=True)
    print("Services installed. Add " + str(ROOT / "bin") + " to the front of your PATH.")
    print("Run ./install.sh check, then open the selected session locally for owner onboarding.")


def wait_socket(path):
    import time
    end = time.monotonic() + 8
    while time.monotonic() < end:
        if path.exists():
            return
        time.sleep(0.2)
    raise KitError(f"Socket did not appear: {path}")


def runtime_check():
    sdk_path()
    from csl_bridge_rpc import Runtime
    path = Path(load_plan()["socket"])
    wait_socket(path)
    runtime = Runtime(path)
    runtime.close()


def check():
    plan = load_plan()
    verify_units(plan)
    for name in SERVICES:
        if not active(name):
            raise KitError(f"Service is inactive: {name}")
    subprocess.run([PYTHON, Path(__file__).resolve(), "_runtime"], check=True, timeout=15)
    subprocess.run([PYTHON, Path(__file__).resolve(), "_broker"], check=True, timeout=18)
    path = ROOT / "bridge/connector.sock"
    wait_socket(path)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(2)
        probe.connect(str(path))
    csl("--version")
    print("App-server, connector, standby and both broker connections verified.")


def remove_routes():
    sdk_path()
    import sqlite3
    from csl_nats_machine import discard_issued

    agents = set(json.loads(private(ADAPTER).read_text())["agents"])
    bridge = private(ROOT / "bridge/bridge.sqlite")
    with sqlite3.connect(bridge.as_uri() + "?mode=ro", uri=True) as db:
        if db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='nats_provisioning'").fetchone():
            agents.update(name for (name,) in db.execute("SELECT name FROM nats_provisioning"))
    for name in sorted(agents):
        if discard_issued(MACHINE, ADAPTER, name):
            raise KitError(f"Local agent cleanup incomplete for {name}; fix it before removing the kit")


def uninstall():
    if not os.path.lexists(ROOT):
        return
    plan = load_plan()
    verify_units(plan)
    installed = [name for name in SERVICES if (UNITS / name).is_file()]
    if installed:
        ctl("disable", "--now", *installed)
        if any(active(name) for name in installed):
            raise KitError("A kit unit is still active")
    subprocess.run([PYTHON, Path(__file__).resolve(), "_remove_routes"], check=True, timeout=40)
    for name in installed:
        (UNITS / name).unlink()
    if installed:
        ctl("daemon-reload")
    shutil.rmtree(ROOT)
    print("Local kit removed. The owner must revoke its broker identities.")


def main(argv=None):
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("prepare", "check", "uninstall", "_key", "_broker", "_runtime", "_remove_routes"):
        commands.add_parser(action)
    for action in ("finish", "_jwt"):
        command = commands.add_parser(action)
        command.add_argument("--jwt", type=Path, required=True)
        command.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    if args.action in ("finish", "_jwt"):
        if not re.fullmatch(r"[a-f0-9]{64}", args.sha256):
            parser.error("give the exact SHA-256 of the JWT file")
    if args.action == "_key":
        key()
    elif args.action == "_jwt":
        provision_jwt(args.jwt, args.sha256)
    elif args.action == "_broker":
        asyncio.run(broker_check())
    elif args.action == "_runtime":
        runtime_check()
    elif args.action == "_remove_routes":
        remove_routes()
    else:
        with locked_config():
            if args.action == "finish":
                finish(args.jwt, args.sha256)
            else:
                globals()[args.action]()


if __name__ == "__main__":
    try:
        main()
    except (KitError, OSError, ValueError, subprocess.SubprocessError) as error:
        # SDK/helper errors may include an untrusted remote payload.
        if isinstance(error, KitError):
            sys.exit(str(error))
        sys.exit(f"Kit operation failed ({type(error).__name__}). Check the user service journal.")
