"""`csl secrets person ...`: the person identity's NATS credential, keyed on the laptop (PR 283).

The seed is made on the laptop and never leaves it; only the public key and the
signed JWT cross machines (a JWT alone cannot log in).

  laptop:  csl secrets person key person-x --creds PATH          -> prints the public key
  owner:   csl secrets person register person-x --public-key U... --owner-creds O --nats-config C
                                                                   -> prints the JWT only
  laptop:  csl secrets person install person-x --creds PATH < jwt  -> writes PATH (0600) from JWT + local seed
  laptop:  csl secrets person renew person-x --creds PATH --nats-config C
                                                                   -> new local key, ctl.renew signs it, PATH replaced

The credential lives 24 hours: renew while it is still valid. After it expires, start again
with key, a fresh owner register, and install (remove the expired creds file first).
"""
import os
from pathlib import Path
import re
import sys

from csl_bridge_store import BridgeError, encode

PUBLIC = re.compile(r'U[A-Z2-7]{55}')
JWT = re.compile(r'[\w-]+\.[\w-]+\.[\w-]+', re.ASCII)


def pending_path(creds):
    return Path(str(Path(creds).expanduser()) + '.pending-seed')


def write_private(path, text, *, exclusive=False):
    """Write text 0600 atomically (or create-only with exclusive); fsync file and directory."""
    from tempfile import mkstemp

    path = Path(path).expanduser()
    if not path.parent.is_dir():
        raise BridgeError(f'No such directory: {path.parent}')
    if exclusive:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, 'w', encoding='ascii') as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
    else:
        descriptor, temporary = mkstemp(prefix='.csl-person-', dir=path.parent)
        try:
            with os.fdopen(descriptor, 'w', encoding='ascii') as stream:
                stream.write(text)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def shred(path):
    try:
        size = path.stat().st_size
        with path.open('r+b') as stream:
            stream.write(b'\0' * size)
            stream.flush()
            os.fsync(stream.fileno())
        path.unlink()
    except FileNotFoundError:
        pass


def new_key():
    """(seed bytes, public key str) for a fresh user nkey; the caller wipes the seed."""
    import nkeys

    seed = bytearray(nkeys.encode_seed(os.urandom(32), nkeys.PREFIX_BYTE_USER))
    key = nkeys.from_seed(bytes(seed))
    try:
        return seed, key.public_key.decode('ascii')
    finally:
        key.wipe()


def public_of(seed):
    import nkeys

    key = nkeys.from_seed(bytes(seed))
    try:
        return key.public_key.decode('ascii')
    finally:
        key.wipe()


def checked_jwt(token, name, public):
    """The JWT, if it names this identity and signs this public key; never echoes it on failure."""
    from csl_nats_renewal import claims

    if not isinstance(token, str) or not JWT.fullmatch(token):
        raise BridgeError('Not a NATS user JWT')
    claim = claims(token, require_expiry=False)
    if claim.get('sub') != public or claim.get('name') != name:
        raise BridgeError('The JWT is for a different identity or key')
    return token


def creds_text(token, seed):
    from csl_nats_renewal import JWT_START, SEED_START

    return (f'{JWT_START}\n{token}\n------END NATS USER JWT------\n\n'
            f'{SEED_START}\n{bytes(seed).decode("ascii")}\n------END USER NKEY SEED------\n')


def wipe(buffer):
    for index in range(len(buffer)):
        buffer[index] = 0


def cmd_key(args):
    pending = pending_path(args.creds)
    if Path(args.creds).expanduser().exists():
        raise BridgeError(f'{args.creds} exists; use renew to change its key')
    seed, public = new_key()
    try:
        try:
            write_private(pending, bytes(seed).decode('ascii') + '\n', exclusive=True)
        except FileExistsError:
            raise BridgeError(f'A key is already waiting in {pending}; install its JWT or remove it') from None
    finally:
        wipe(seed)
    print(public)
    return 0


def cmd_register(args):
    from csl_nats import agent_name, run_cli
    from csl_nats_enrollment import call_owner

    name = agent_name(args.name, registration=True)
    if not PUBLIC.fullmatch(args.public_key):
        raise BridgeError('--public-key must be a NATS user public key (U...)')
    request = {'action': 'register', 'name': name, 'role': 'worker', 'cli': 'none', 'machine': args.machine,
               'kind': 'machine', 'public_key': args.public_key}
    result = run_cli(call_owner(args.nats_config, args.owner_creds, request))
    token = result.get('jwt') if isinstance(result, dict) else None
    if isinstance(result, dict) and result.get('seed'):
        raise BridgeError('Control returned a seed; refusing (the seed must stay on the laptop)')
    print(checked_jwt(token, name, args.public_key))
    return 0


def cmd_install(args):
    from csl_nats import agent_name

    name = agent_name(args.name, registration=True)
    creds, pending = Path(args.creds).expanduser(), pending_path(args.creds)
    if creds.exists():
        raise BridgeError(f'{args.creds} exists; use renew to change its key')
    try:
        from csl_nats import private_file
        seed = bytearray(private_file(pending).read_bytes().strip())
    except FileNotFoundError:
        raise BridgeError(f'No waiting key at {pending}; run key first') from None
    try:
        token = checked_jwt(sys.stdin.read(16385).strip(), name, public_of(seed))
        write_private(creds, creds_text(token, seed), exclusive=True)
    finally:
        wipe(seed)
    shred(pending)
    print(encode({'state': 'installed', 'name': name, 'creds': str(creds)}))
    return 0


def cmd_renew(args):
    from csl_nats import Client, agent_name, close_best_effort, config, private_file, run_cli

    name = agent_name(args.name, registration=True)
    creds = private_file(args.creds)
    seed, public = new_key()
    try:
        async def renew():
            from nats.errors import Error

            settings = config(args.nats_config, load_agents=False)
            settings['agents'][name] = {'credentials': creds}
            for server in settings['servers']:
                try:
                    client = await Client.connect(settings, name, server=server)
                except (Error, OSError):
                    continue
                try:
                    return await client.request('ctl.renew', {'public_key': public})
                finally:
                    await close_best_effort(client.connection)
            raise BridgeError('Could not connect to NATS control')

        result = run_cli(renew())
        if not isinstance(result, dict) or result.get('seed'):
            raise BridgeError('Unexpected renewal reply (a seed must never come back)')
        token = checked_jwt(result.get('jwt'), name, public)
        write_private(creds, creds_text(token, seed))
    finally:
        wipe(seed)
    print(encode({'state': 'renewed', 'name': name, 'expires_at': result.get('expires_at')}))
    return 0


def execute(args):
    try:
        status = args.person_handler(args)
    except (BridgeError, OSError, ValueError) as error:
        print(f'csl secrets person: {error}', file=sys.stderr)
        status = 1
    except Exception as error:
        # A traceback could hold the seed in a frame's locals.
        print(f'csl secrets person: failed ({type(error).__name__})', file=sys.stderr)
        status = 1
    raise SystemExit(status)


def add_commands(actions):
    person = actions.add_parser('person', help="The person identity's credential, keyed on the laptop.")
    steps = person.add_subparsers(dest='person_action', required=True)

    def step(name, handler, help_text):
        parser = steps.add_parser(name, help=help_text)
        parser.add_argument('name', metavar='PERSON')
        parser.set_defaults(func=execute, person_handler=handler)
        return parser

    parser = step('key', cmd_key, 'Laptop: make the key; prints only the public key.')
    parser.add_argument('--creds', type=Path, required=True, help='Where install will write the credential.')
    parser = step('register', cmd_register, 'Owner: register the person identity for that public key.')
    parser.add_argument('--public-key', required=True)
    parser.add_argument('--machine', default='laptop')
    parser.add_argument('--owner-creds', type=Path, required=True)
    parser.add_argument('--nats-config', type=Path, required=True)
    parser = step('install', cmd_install, 'Laptop: write the credential from the JWT (stdin) and the local key.')
    parser.add_argument('--creds', type=Path, required=True)
    parser = step('renew', cmd_renew, 'Laptop: renew with a new local key while the 24h credential is still valid '
                                      '(after expiry: key, owner register, install).')
    parser.add_argument('--creds', type=Path, required=True)
    parser.add_argument('--nats-config', type=Path, required=True)
