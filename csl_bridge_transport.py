"""On-demand bridge operations over private local IPC or restricted SSH stdio."""
import os
import re
import socket
import subprocess
import sys
from pathlib import Path
import stat
from threading import Lock
import time

from csl_bridge_store import BridgeError, MAX_WIRE, decode, encode, name, private_directory, validate

REMOTE_COMMAND = 'csl-bridge-receiver'


class HelperProcesses:
    """Own subprocesses created by this connector's peer exchanges."""

    def __init__(self):
        self.lock = Lock()
        self.closed = False
        self.running = set()

    def run(self, argv, request):
        with self.lock:
            if self.closed:
                raise BridgeError('Connector stopping; preserve the operation ID and reconcile')
            process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=subprocess.DEVNULL)
            self.running.add(process)
        try:
            with process:
                try:
                    output, _ = process.communicate(request, timeout=25)
                except BaseException:
                    process.kill()
                    raise
            return subprocess.CompletedProcess(argv, process.returncode, output)
        finally:
            with self.lock:
                self.running.discard(process)

    def close(self):
        with self.lock:
            self.closed = True
            active = tuple(self.running)
        if active:
            deadline = time.monotonic() + .5
            for process in active:
                process.kill()
            for process in active:
                try:
                    # Descendants can still hold the pipes open. Reap the direct
                    # child independently of the worker's communicate() call.
                    process.wait(timeout=max(0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    pass


def local_call(home, request, timeout=25):
    home = private_directory(home)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout)
        sock.connect(str(home / 'connector.sock'))
        sock.sendall((encode(request) + '\n').encode())
        with sock.makefile('rb') as stream:
            raw = stream.readline(MAX_WIRE + 1)
        if not raw or not raw.endswith(b'\n'):
            raise BridgeError('Bridge connection ended; outcome uncertain')
        response = decode(raw)
        if not isinstance(response, dict) or set(response) != {'ok', 'data'} or type(response['ok']) is not bool:
            raise BridgeError('Invalid bridge response; outcome uncertain')
        if not response['ok']:
            if request.get('local_op', '').startswith('mail_') or request.get('request', {}).get('op') == 'mail':
                return {'state': 'uncertain', 'reason': 'peer_rejected_reason_unknown', 'peer_rejected': True}
            # Never repeat remote-provided error text in logs or terminal diagnostics.
            raise BridgeError('Bridge rejected operation; inspect receipt/state')
        return response['data']
    except (OSError, TimeoutError):
        raise BridgeError('Bridge unavailable; outcome uncertain; reconcile receipt before retry') from None
    finally:
        sock.close()


def ssh_argv(alias, config=None):
    if not isinstance(alias, str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,63}', alias):
        raise BridgeError('Use a concrete trusted SSH config alias')
    selected = []
    if config is not None:
        path = Path(config).expanduser().absolute()
        try:
            info = path.lstat()
        except OSError:
            raise BridgeError('Explicit SSH configuration must exist privately') from None
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise BridgeError('Explicit SSH configuration must be an owned private regular file')
        selected = ['-F', str(path)]
    return ['ssh', *selected, '-T', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes',
            '-oClearAllForwardings=yes', '-oPermitLocalCommand=no', '-oConnectTimeout=5',
            '--', alias, REMOTE_COMMAND]


def exchange(config, local_peer, request, *, helpers=None):
    validate(request)
    if config['transport'] == 'light':
        from csl_light import local
        try:
            result = local(config['home'], {'action': 'exchange', 'peer': config['peer'],
                                           'origin': local_peer, 'request': request})
        except (OSError, ValueError) as error:
            raise BridgeError('Light unavailable; inspect the durable outbox and retry the same ID') from error
        if not result.get('ok'):
            raise BridgeError('Light rejected operation; inspect receipt/state')
        return result['data']
    if config['transport'] == 'lab':
        # Explicit same-UID laboratory only. This is not SSH authentication evidence.
        return local_call(config['home'], {'local_op': '_incoming', 'trusted_peer': local_peer, 'request': request})
    if config['transport'] not in ('ssh', 'operator'):
        raise BridgeError('Unknown bridge transport')
    if config['transport'] == 'operator':
        # Trusted local operator helper owns credentials and a fixed remote endpoint.
        # No command/path/identity comes from the remote message or model arguments.
        argv = [config['helper']]
    else:
        argv = ssh_argv(config['alias'], config.get('ssh_config'))
    try:
        wire = (encode(request) + '\n').encode()
        if helpers is None:
            result = subprocess.run(argv, input=wire, stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL, timeout=25, check=False)
        else:
            result = helpers.run(argv, wire)
    except (OSError, subprocess.TimeoutExpired):
        raise BridgeError('SSH outcome uncertain; reconcile receipt before retry') from None
    if (result.returncode and request['op'] != 'mail') or len(result.stdout) > MAX_WIRE:
        raise BridgeError('SSH outcome uncertain; reconcile receipt before retry')
    response = decode(result.stdout)
    if not isinstance(response, dict) or set(response) != {'ok', 'data'} or type(response['ok']) is not bool:
        raise BridgeError('Invalid SSH response; outcome uncertain')
    if not response['ok']:
        if request['op'] == 'mail':
            return {'state': 'uncertain', 'reason': 'peer_rejected_reason_unknown', 'peer_rejected': True}
        raise BridgeError('Remote bridge rejected operation; inspect receipt/state')
    return response['data']


def receiver_main():
    """Only a trusted forced-command environment chooses home and peer identity."""
    try:
        peer = name(os.environ.get('CSL_BRIDGE_PEER'))
        home = private_directory(os.environ.get('CSL_BRIDGE_HOME', ''))
        if not os.environ.get('CSL_BRIDGE_HOME'):
            raise BridgeError('Missing trusted bridge configuration')
        original = os.environ.get('SSH_ORIGINAL_COMMAND', '')
        if original not in ('', REMOTE_COMMAND):
            raise BridgeError('Only the fixed bridge receiver is allowed')
        request = validate(decode(sys.stdin.buffer.readline(MAX_WIRE + 1)))
        data = local_call(home, {'local_op': '_incoming', 'trusted_peer': peer, 'request': request})
        response = {'ok': True, 'data': data}
    except (BridgeError, OSError, ValueError):
        response = {'ok': False, 'data': {'error': 'Bridge receiver rejected request'}}
    print(encode(response))
    return 0 if response['ok'] else 1
