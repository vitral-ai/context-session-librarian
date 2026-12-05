"""Recover an expired, locally installed agent credential through owner control."""

import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import time
from uuid import uuid4

from csl_bridge_store import BridgeError, identifier
from csl_nats import private_file
from csl_nats_renewal import JWT_START, claims, credential_text
from csl_secrets_person import new_key, public_of, wipe, write_private


@contextmanager
def renewal_lock(path):
    import fcntl

    lock = os.open(path.with_suffix(path.suffix + '.renew.lock'), os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
    try:
        info = os.fstat(lock)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise BridgeError('Expected a private NATS renewal lock')
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BridgeError('A credential change is active. Retry after it finishes.') from None
        yield
    finally:
        os.close(lock)


def expired_token(path):
    with private_file(path).open(encoding='ascii') as stream:
        raw = stream.read(16385)
    if len(raw) > 16384:
        raise BridgeError('NATS credential is too large')
    try:
        lines = raw.splitlines()
        return lines[lines.index(JWT_START) + 1]
    except (ValueError, IndexError):
        raise BridgeError('NATS credential is malformed') from None


def recovery_request(scope, jwt, seed, operation_id):
    import nkeys

    public = public_of(seed)
    fields = ('csl-comms-reissue-v1', scope['tenant'], operation_id, scope['name'], scope['machine'],
              scope['old_subject'], public)
    key = nkeys.from_seed(bytes(seed))
    try:
        proof = base64.b64encode(key.sign('\n'.join(fields).encode())).decode('ascii')
    finally:
        key.wipe()
    return {
        'action': 'comms-reissue', 'id': operation_id, 'name': scope['name'], 'machine': scope['machine'],
        'expired_jwt': jwt, 'public_key': public, 'proof': proof,
    }


async def reissue(client, credentials, tenant, name, machine):
    from csl_nats_enrollment import OWNER_TIMEOUT

    path = private_file(Path(credentials))
    pending = path.with_suffix(path.suffix + '.comms-reissue')
    with renewal_lock(path):
        jwt = expired_token(path)
        old = claims(jwt)
        if old.get('name') != name:
            raise BridgeError('Local credential belongs to a different agent')
        scope = {'tenant': tenant, 'name': name, 'machine': machine, 'old_subject': old['sub']}
        if old['exp'] > time.time():
            # A failure after the atomic install can leave only the journal.
            if os.path.lexists(pending):
                saved = json.loads(private_file(pending).read_text())
                seed = bytearray(saved['seed'].encode('ascii'))
                try:
                    if public_of(seed) == old['sub']:
                        pending.unlink()
                finally:
                    wipe(seed)
            return False
        if os.path.lexists(pending):
            saved = json.loads(private_file(pending).read_text())
            if saved.get('scope') != scope:
                raise BridgeError('A different credential recovery is already pending')
            operation_id = identifier(saved['id'])
            seed = bytearray(saved['seed'].encode('ascii'))
        else:
            operation_id = str(uuid4())
            seed, _ = new_key()
            try:
                write_private(pending, json.dumps({'id': operation_id, 'scope': scope,
                                                   'seed': seed.decode('ascii')}), exclusive=True)
            except BaseException:
                wipe(seed)
                raise
        try:
            request = recovery_request(scope, jwt, seed, operation_id)
            result = await client.request('ctl.admin', request, timeout=OWNER_TIMEOUT)
            if any(result.get(field) != request[field] for field in ('id', 'name', 'machine', 'public_key')):
                raise BridgeError('Control returned a different credential recovery')
            updated = credential_text(dict(result, seed=seed.decode('ascii')), old, name)
            if datetime.fromisoformat(result['expires_at']) <= datetime.now(timezone.utc):
                raise BridgeError('Recovered credential is already expired')
            if expired_token(path) != jwt:
                raise BridgeError('Local credential changed during recovery')
            write_private(path, updated)
            pending.unlink()
            return True
        finally:
            wipe(seed)
