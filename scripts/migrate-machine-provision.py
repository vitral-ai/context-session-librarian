#!/usr/bin/env python3
"""Stage an exact provisioning listener for an existing user connector pair."""

import argparse
import base64
import fcntl
import os
import sys
from pathlib import Path

import nkeys

from csl_bridge_store import BridgeError, encode, private_directory
from csl_nats import private_file
from csl_nats_machine import read_private, write_private
from csl_nats_renewal import JWT_START, claims, credential_callbacks
from csl_secrets_person import creds_text, new_key, public_of, wipe


UNITS = {'laptop': 'csl-codex-connector', 'threadripper': 'csl-threadripper-connector'}
SNIPPET = '96-csl-machine-provision.conf'


def check_scope(jwt, tenant, machine, public):
    claim = claims(jwt, require_expiry=False)
    permissions = claim.get('nats', {})
    subject = f'csl.{tenant}.adapter.{machine}.provision'
    if (claim.get('sub') != public or claim.get('name') != f'csl-adapter-{machine}-provision'
            or permissions.get('sub') != {'allow': [subject]}
            or permissions.get('resp') != {'max': 1, 'ttl': 15_000_000_000}
            or permissions.get('pub', {}).get('allow') or permissions.get('bearer_token')):
        raise BridgeError('Machine JWT does not match the local public key and exact listener scope')


def read_optional(path):
    try:
        return private_file(path).read_text()
    except FileNotFoundError:
        return None


def machine_metadata(path, machine):
    details = read_private(path)
    if details.get('machine') != machine:
        raise BridgeError('Machine metadata label differs from the selected host')
    return details


def request_key(state, tenant, machine):
    path = state / 'machine.seed'
    if not os.path.lexists(path):
        seed, _ = new_key()
        try:
            write_private(path, bytes(seed).decode('ascii') + '\n')
        finally:
            wipe(seed)
    seed = bytearray(private_file(path).read_bytes().strip())
    try:
        public = public_of(seed)
        signer = nkeys.from_seed(bytes(seed))
        try:
            payload = '\n'.join(('csl-machine-provision-v1', tenant, machine, public)).encode()
            proof = base64.b64encode(signer.sign(payload)).decode('ascii')
        finally:
            signer.wipe()
        return {'action': 'machine-provision-issue', 'machine': machine, 'public_key': public, 'proof': proof}
    finally:
        wipe(seed)


def machine_credential(state, details, tenant, machine, jwt_path):
    if jwt_path is None:
        credential = Path(details['credentials']).expanduser()
        text, _ = credential_callbacks(credential, require_current=True)
        jwt = text.splitlines()[text.splitlines().index(JWT_START) + 1]
        check_scope(jwt, tenant, machine, claims(jwt, require_expiry=False)['sub'])
        return credential

    seed = bytearray(private_file(state / 'machine.seed').read_bytes().strip())
    try:
        result = read_private(jwt_path)
        jwt, public = result['machine_jwt'], public_of(seed)
        if (result['machine'], result['public_key']) != (machine, public):
            raise BridgeError('Owner response differs from the requested machine key')
        check_scope(jwt, tenant, machine, public)
        credential = state / 'machine.creds'
        desired = creds_text(jwt, seed)
        previous = read_optional(credential)
        if previous is None:
            write_private(credential, desired)
        elif previous != desired:
            raise BridgeError('A different machine credential already exists in the staging directory')
        return credential
    finally:
        wipe(seed)


def drop_ins(units, machine):
    primary = UNITS[machine]
    return [units / f'{name}.service.d' / SNIPPET for name in (primary, primary + '-standby')]


def snippet_for(metadata):
    if any(ch in str(metadata) for ch in '\r\n\0'):
        raise BridgeError('Machine metadata path must fit in a systemd environment assignment')
    value = str(metadata).replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%')
    return f'[Service]\nEnvironment="CSL_NATS_MACHINE_CONFIG={value}"\n'


def stage_install(args, tenant):
    details = machine_metadata(args.metadata, args.machine)
    if args.owner_response and (args.machine != 'laptop' or
                                details.get('credentials') not in (None, str(args.state / 'machine.creds'))):
        raise BridgeError('Retain the existing machine provisioning credential')
    credential = machine_credential(args.state, details, tenant, args.machine, args.owner_response)
    paths = drop_ins(args.units, args.machine)
    snippet = snippet_for(args.metadata)
    journal = args.state / 'migration.json'
    before = private_file(args.metadata).read_text()
    after = encode({**details, 'credentials': str(credential)})
    if not os.path.lexists(journal):
        if any(os.path.lexists(path) for path in paths):
            raise BridgeError('Provisioning drop-in already exists without a matching migration journal')
        write_private(journal, encode({'original': before, 'installed': after, 'metadata': str(args.metadata),
                                      'drop_ins': list(map(str, paths)), 'snippet': snippet}))
    plan = read_private(journal)
    if (plan['metadata'], plan['drop_ins'], plan['snippet']) != (str(args.metadata), list(map(str, paths)), snippet):
        raise BridgeError('Existing journal is bound to different migration paths')
    if before not in (plan['original'], plan['installed']) or plan['installed'] != after:
        raise BridgeError('Metadata changed since provisioning migration was prepared')
    if any(read_optional(path) not in (None, snippet) for path in paths):
        raise BridgeError('Provisioning drop-in changed since this migration was prepared')
    write_private(args.metadata, after, config_dir=True)
    for path in paths:
        write_private(path, snippet, config_dir=True)


def rollback(args):
    plan = read_private(args.state / 'migration.json')
    paths = drop_ins(args.units, args.machine)
    if (plan['metadata'], plan['drop_ins']) != (str(args.metadata), list(map(str, paths))):
        raise BridgeError('Rollback paths differ from the migration journal')
    if private_file(args.metadata).read_text() not in (plan['original'], plan['installed']):
        raise BridgeError('Metadata changed outside the migration')
    for path in paths:
        if read_optional(path) not in (None, plan['snippet']):
            raise BridgeError('Provisioning drop-in changed outside the migration')
    for path in paths:
        path.unlink(missing_ok=True)
    write_private(args.metadata, plan['original'], config_dir=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('request-key', 'stage', 'rollback'))
    parser.add_argument('--machine', choices=UNITS, required=True)
    parser.add_argument('--metadata', required=True, type=lambda p: Path(p).expanduser().absolute())
    parser.add_argument('--adapter', required=True, type=lambda p: Path(p).expanduser().absolute())
    parser.add_argument('--state', required=True, type=lambda p: Path(p).expanduser().absolute())
    parser.add_argument('--units', type=lambda p: Path(p).expanduser().absolute(),
                        default=Path.home() / '.config/systemd/user')
    parser.add_argument('--owner-response', type=Path, help='Private JSON response from owner machine-provision-issue')
    args = parser.parse_args()
    try:
        machine_metadata(args.metadata, args.machine)
        tenant = read_private(args.adapter)['tenant']
        private_directory(args.state, create=args.action != 'rollback')
        descriptor = os.open(args.state / '.migration.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, 'r') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if args.action == 'request-key':
                if args.machine != 'laptop':
                    raise BridgeError('Threadripper already has a provisioning identity')
                print(encode(request_key(args.state, tenant, args.machine)))
            elif args.action == 'stage':
                stage_install(args, tenant)
                print('Staged machine metadata and two provisioning drop-ins. Use the approved lease for activation.')
            else:
                rollback(args)
                print('Restored the original machine metadata and removed the migration drop-ins.')
        return 0
    except (BridgeError, OSError, ValueError, KeyError, TypeError) as error:
        print(str(error) if isinstance(error, BridgeError) else f'Machine migration stopped ({type(error).__name__})',
              file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
