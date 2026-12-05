"""Create one scoped enrollment invite with an opaque local redemption code."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import secrets
import shlex
from uuid import uuid4

from csl_bridge_store import BridgeError
from csl_comms_bootstrap import BootstrapError, https_url

# Runs on stock Python. It receives the invite on stdin and executes the public
# bootstrap only after the exact owner-pinned digest matches.
BOOTSTRAP_LOADER = """import hashlib, sys
from urllib.request import urlopen
relay, digest, release, *expiry = sys.argv[1:]
try:
    with urlopen(relay + '/v1/comms/bootstrap.py', timeout=30) as response:
        payload = response.read(65537)
except OSError:
    raise SystemExit('Cannot download CSL bootstrap. Retry the same invite.') from None
if len(payload) > 65536 or hashlib.sha256(payload).hexdigest() != digest:
    raise SystemExit('CSL bootstrap checksum differs. Ask the owner to verify the release.')
sys.argv = ['csl-comms-bootstrap', '--relay', relay, '--release-sha256', release]
if expiry:
    sys.argv += ['--invite-expires-at', expiry[0]]
exec(compile(payload, '<verified CSL bootstrap>', 'exec'), {'__name__': '__main__'})
"""


def owner_release(path):
    from csl_nats import private_file

    try:
        with private_file(path).open('rb') as source:
            raw = source.read(4097)
        if len(raw) > 4096:
            raise ValueError
        data = json.loads(raw)
        relay = https_url(data['relay'], origin=True).geturl().rstrip('/')
        release, bootstrap = (data[key] for key in ('release_sha256', 'bootstrap_sha256'))
        if any(not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value)
               for value in (release, bootstrap)):
            raise ValueError
    except (OSError, ValueError, TypeError, KeyError, BootstrapError):
        raise BridgeError('Use an owner-pinned comms release config with relay and both SHA-256 digests') from None
    return relay, release, bootstrap


def ttl_seconds(value):
    match = re.fullmatch(r'([1-9][0-9]{0,5})([smh])', value)
    if not match:
        raise ValueError('Use a TTL such as 30m')
    quantity, unit = match.groups()
    seconds = int(quantity) * {'s': 1, 'm': 60, 'h': 3600}[unit]
    if seconds > 3600:
        raise ValueError('Invite TTL must be at most one hour')
    return seconds


def invite_request(args, invite_id, token, digest):
    from csl_nats import agent_name
    from csl_nats_enrollment import machine

    name = agent_name(args.agent, registration=True)
    channels = [agent_name(peer.strip(), registration=True) for peer in args.channel.split(',')]
    if len(channels) > 32 or len(channels) != len(set(channels)) or name in channels:
        raise BridgeError('Give distinct invited channels and no self-channel')
    request = {
        'action': 'comms-invite', 'id': invite_id, 'machine': machine(args.machine),
        'name': name, 'cli': args.cli, 'channels': sorted(channels), 'ttl_seconds': ttl_seconds(args.ttl),
        'release_sha256': digest, 'token_sha256': hashlib.sha256(bytes.fromhex(token)).hexdigest(),
    }
    if args.coordinator:
        coordinator = agent_name(args.coordinator, registration=True)
        if coordinator == name:
            raise BridgeError('An agent cannot coordinate itself')
        request['coordinator'] = coordinator
    return request


def join_line(invite_id, token, relay, bootstrap_digest, release_digest, expires_at=None):
    # Keep this a single physical line while Python sees valid source newlines.
    loader = shlex.join(['python3', '-c', 'exec(' + repr(BOOTSTRAP_LOADER) + ')',
                         relay, bootstrap_digest, release_digest, *([expires_at] if expires_at else [])])
    return "printf '%s\\n' " + shlex.quote(invite_id + '.' + token) + ' | ' + loader


def confirm_invite(result, request, now):
    scope = ('id', 'machine', 'name', 'cli', 'channels', 'coordinator', 'release_sha256')
    try:
        expiry = datetime.fromisoformat(result['expires_at'])
        valid = (all(result.get(key) == request.get(key) for key in scope)
                 and result.get('state') == 'prepared' and expiry > now)
    except (AttributeError, KeyError, TypeError, ValueError):
        valid = False
    if not valid:
        raise BridgeError('Control did not confirm the exact invite scope')
    return expiry.astimezone(timezone.utc).isoformat()


def invite_command(args):
    from csl_comms import run_owner
    from csl_nats_enrollment import OWNER_TIMEOUT

    invite_id, token = str(uuid4()), secrets.token_hex(32)
    try:
        relay, digest, bootstrap_digest = owner_release(args.release_config)
        request = invite_request(args, invite_id, token, digest)
    except (BridgeError, ValueError) as error:
        raise SystemExit(str(error)) from None

    async def create(client):
        result = await client.request('ctl.admin', request, timeout=OWNER_TIMEOUT)
        return confirm_invite(result, request, datetime.now(timezone.utc))

    expiry = run_owner(args, create)
    print(join_line(invite_id, token, relay, bootstrap_digest, digest, expiry))


def add_invite(actions):
    from csl_comms import add_owner_options

    invite = actions.add_parser('invite', help='Create a short-lived single-use machine invite.')
    invite.add_argument('machine', metavar='MACHINE')
    invite.add_argument('--agent', required=True)
    invite.add_argument('--cli', required=True, choices=('codex', 'claude'))
    invite.add_argument('--channel', required=True, metavar='A[,B]')
    invite.add_argument('--coordinator')
    invite.add_argument('--ttl', default='30m')
    invite.add_argument('--release-config', type=Path, default=Path('~/.config/csl/comms-release.json'))
    add_owner_options(invite)
    invite.set_defaults(func=invite_command)
