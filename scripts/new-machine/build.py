#!/usr/bin/env python3
"""Build a portable, checksummed CSL machine kit from an exact Git commit."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
FILES = ("README.md", "OWNER.md", "install.sh", "uninstall.sh", "kit.py")


def agent(value):
    if (not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,62}", value)
            or value in {"owner", "csl-control", "csl-ci", "ci-notices", "hub-notifier", "csl-secrets"}):
        raise argparse.ArgumentTypeError("expected a CSL agent name")
    return value


def build():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True, help="Full commit from the approved release")
    parser.add_argument("--machine", required=True)
    parser.add_argument("--client", required=True, choices=("codex", "claude"))
    parser.add_argument("--agent", required=True, type=agent)
    parser.add_argument("--coordinator", required=True, type=agent)
    parser.add_argument("--pair", type=agent, action="append", default=[])
    parser.add_argument("--tenant", default="vi")
    parser.add_argument("--east", default="tls://csl-nats-dev-primary.eastus2.cloudapp.azure.com:4222")
    parser.add_argument("--north", default="tls://csl-nats-dev-secondary.northeurope.cloudapp.azure.com:4222")
    parser.add_argument("--ca", type=Path, help="Optional approved public PEM CA bundle to include")
    parser.add_argument("--out", required=True, type=Path, help="New directory")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.revision):
        parser.error("give a full commit hash")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", args.machine):
        parser.error("invalid machine name")
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", args.tenant):
        parser.error("invalid tenant")
    from urllib.parse import urlsplit
    for address in (args.east, args.north):
        url = urlsplit(address)
        if (url.scheme != "tls" or not url.hostname or not url.port or url.username is not None
                or url.path or url.query or url.fragment):
            parser.error("brokers must be tls://hostname:port")
    if args.east == args.north or args.agent in {args.coordinator, *args.pair}:
        parser.error("brokers must differ and an agent cannot be its own peer")
    archive = subprocess.check_output(["git", "-C", REPO, "archive", args.revision])
    version = subprocess.check_output(
        ["git", "-C", REPO, "show", f"{args.revision}:VERSION"], text=True,
    ).strip()
    ca = args.ca.read_bytes() if args.ca else None
    if ca is not None and not re.fullmatch(rb"(\s*-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----\s*)+", ca):
        parser.error("CA input must contain only PEM certificates")
    args.out.mkdir(mode=0o700)
    for name in FILES:
        shutil.copy2(HERE / name, args.out / name)
    (args.out / "csl.tar.gz").write_bytes(gzip.compress(archive, mtime=0))
    config = {
        "machine": args.machine, "client": args.client, "agent": args.agent,
        "coordinator": args.coordinator, "pairs": sorted(set(args.pair)), "tenant": args.tenant,
        "servers": [args.east, args.north], "version": f"{version}+{args.revision}",
        "bundled_ca": ca is not None,
    }
    descriptor = os.open(args.out / "machine.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        stream.write(json.dumps(config, indent=2) + "\n")
    names = [*FILES, "csl.tar.gz", "machine.json"]
    if ca is not None:
        (args.out / "ca.pem").write_bytes(ca)
        names.append("ca.pem")
    (args.out / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256((args.out / name).read_bytes()).hexdigest()}  {name}\n" for name in names
    ))
    print(f"{args.out}  {version}+{args.revision}")


if __name__ == "__main__":
    build()
