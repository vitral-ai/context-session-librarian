"""Carry one CSL export over a preconfigured, host-key-verified SSH connection."""

import argparse
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import tempfile
from threading import Timer

from csl_bridge_store import BridgeError, decode, encode, identifier, private_directory

# Allow ZIP framing in addition to the transfer format's 4 GiB content limit.
MAX_PACKAGE = 4 * 1024**3 + 16 * 1024**2
CHUNK = 1024**2
SSH_TIMEOUT = 900
MAX_ENDPOINT_FRAME = 16384
HEADER = re.compile(rb"([1-9][0-9]{0,9}) ([0-9a-f]{64})\n")


@contextmanager
def package_reader(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise BridgeError("Move package must be a private owned regular file")
        if not 0 < info.st_size <= MAX_PACKAGE:
            raise BridgeError("Move package size is outside the transfer limit")
        yield source, info.st_size


def stream_package(path, output):
    with package_reader(path) as (source, size):
        digest = hashlib.file_digest(source, "sha256").hexdigest()
        if source.tell() != size:
            raise BridgeError("Move package size changed before transfer")
        output.write(f"{size} {digest}\n".encode("ascii"))
        source.seek(0)
        remaining = size
        while remaining:
            chunk = source.read(min(CHUNK, remaining))
            if not chunk:
                raise BridgeError("Move package changed during transfer")
            output.write(chunk)
            remaining -= len(chunk)
        if source.read(1):
            raise BridgeError("Move package grew during transfer")


def package_path(root, direction, operation):
    identifier(operation)
    if direction not in ("incoming", "outgoing"):
        raise BridgeError("Invalid move package direction")
    root = private_directory(root, create=True)
    return private_directory(root / direction, create=True) / (operation + ".csl.zip")


def receive_package(stream, destination, *, confirm=None):
    match = HEADER.fullmatch(stream.readline(80))
    if not match:
        raise BridgeError("Invalid move package header")
    size = int(match[1])
    if size > MAX_PACKAGE:
        raise BridgeError("Move package exceeds the transfer limit")
    digest = hashlib.sha256()
    with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".receive-") as tmp:
        remaining = size
        while remaining:
            chunk = stream.read(min(CHUNK, remaining))
            if not chunk:
                raise BridgeError("Move package ended early")
            tmp.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        if stream.read(1) or digest.hexdigest().encode("ascii") != match[2]:
            raise BridgeError("Move package length or checksum did not match")
        tmp.flush()
        os.fsync(tmp.fileno())
        if confirm is not None:
            confirm()
        try:
            os.link(tmp.name, destination)
        except FileExistsError:
            with package_reader(destination) as (existing, existing_size):
                if existing_size != size or hashlib.file_digest(existing, "sha256").digest() != digest.digest():
                    raise BridgeError("Move operation already has a different package") from None
    directory = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return destination


def ssh_command(alias, remote_helper, action, operation):
    identifier(operation)
    # Both connection settings come from local operator config, never an RPC payload.
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", alias):
        raise BridgeError("Invalid configured move SSH alias")
    if not Path(remote_helper).is_absolute():
        raise BridgeError("An absolute remote move helper path is required")
    remote = shlex.join(["python3", remote_helper, action, operation])
    return [
        "ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
        "-oClearAllForwardings=yes", "-oForwardAgent=no", "-oControlMaster=no",
        "-oControlPath=none", "-oConnectTimeout=10", "-oServerAliveInterval=5",
        "-oServerAliveCountMax=2", "--", alias, remote,
    ]


@contextmanager
def ssh_process(command, **pipes):
    with subprocess.Popen(command, **pipes) as process:
        deadline = Timer(SSH_TIMEOUT, process.kill)
        deadline.start()
        try:
            yield process
        finally:
            deadline.cancel()
            if process.poll() is None:
                process.kill()


def require_success(process):
    if process.wait() != 0:
        raise BridgeError("SSH move package transfer failed")


def push_package(alias, remote_helper, operation, bundle):
    command = ssh_command(alias, remote_helper, "receive", operation)
    with ssh_process(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as ssh:
        stream_package(bundle, ssh.stdin)
        ssh.stdin.close()
        require_success(ssh)


def pull_package(alias, remote_helper, operation, root):
    command = ssh_command(alias, remote_helper, "send", operation)
    destination = package_path(root, "incoming", operation)
    with ssh_process(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as ssh:
        return receive_package(ssh.stdout, destination, confirm=lambda: require_success(ssh))


def call_endpoint(alias, remote_helper, operation, request):
    body = encode(request).encode('utf-8')
    if len(body) > MAX_ENDPOINT_FRAME:
        raise BridgeError('Move endpoint request is too large')
    command = ssh_command(alias, remote_helper, 'endpoint', operation)
    with ssh_process(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as remote:
        remote.stdin.write(body)
        remote.stdin.close()
        reply = remote.stdout.read(MAX_ENDPOINT_FRAME + 1)
        if not reply or len(reply) > MAX_ENDPOINT_FRAME:
            raise BridgeError('Invalid move endpoint response')
        require_success(remote)
        result = decode(reply)
        if not isinstance(result, dict):
            raise BridgeError('Invalid move endpoint response')
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.home() / ".local/state/csl/move-packages")
    parser.add_argument("action", choices=("send", "receive", "endpoint"))
    parser.add_argument("operation")
    args = parser.parse_args()
    try:
        if args.action == "send":
            stream_package(package_path(args.root, "outgoing", args.operation), sys.stdout.buffer)
        elif args.action == "receive":
            receive_package(sys.stdin.buffer, package_path(args.root, "incoming", args.operation))
        else:
            from csl_move_host import endpoint
            body = sys.stdin.buffer.read(MAX_ENDPOINT_FRAME + 1)
            if not body or len(body) > MAX_ENDPOINT_FRAME:
                raise BridgeError('Invalid move endpoint request')
            sys.stdout.write(encode(endpoint(args.root, args.operation, decode(body))))
    except (BridgeError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Move package transfer failed: {error}\n")


if __name__ == "__main__":
    main()
