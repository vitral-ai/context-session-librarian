"""Renew an agent's private NATS credentials in place."""
import asyncio
import base64
import binascii
from contextlib import contextmanager
from datetime import datetime
import json
import logging
import os
import re
import stat
from tempfile import mkstemp
import time

from csl_bridge_store import BridgeError
from csl_version import build_version

LOG = logging.getLogger(__name__)
RENEW_AHEAD = 4 * 60 * 60
JWT_START = '-----BEGIN NATS USER JWT-----'
SEED_START = '-----BEGIN USER NKEY SEED-----'


class CredentialsExpired(BridgeError):
    pass


def claims(token, *, require_expiry=True):
    try:
        if not isinstance(token, str) or not re.fullmatch(r'[\w-]+\.[\w-]+\.[\w-]+', token, re.ASCII):
            raise ValueError
        payload = token.split('.')[1]
        result = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))
        if (not isinstance(result, dict)
                or (require_expiry or 'exp' in result) and type(result.get('exp')) is not int):
            raise ValueError
        return result
    except (ValueError, binascii.Error):
        raise BridgeError('Invalid NATS credential claims') from None


def current_claims(path):
    from csl_nats import private_file

    try:
        with private_file(path).open(encoding='ascii') as stream:
            lines = stream.read(16385).splitlines()
        return claims(lines[lines.index(JWT_START) + 1])
    except (IndexError, ValueError):
        raise BridgeError('Invalid NATS credentials file') from None


def credential_callbacks(path, *, require_current=False):
    import nkeys
    from csl_nats import private_file

    try:
        with private_file(path).open(encoding='ascii') as stream:
            text = stream.read(16385)
        if len(text) > 16384:
            raise ValueError
        lines = text.splitlines()
        claim = claims(lines[lines.index(JWT_START) + 1], require_expiry=False)
        seed = lines[lines.index(SEED_START) + 1].encode('ascii')
        key = nkeys.from_seed(seed)
        try:
            if key.public_key.decode('ascii') != claim.get('sub'):
                raise ValueError
        finally:
            key.wipe()
    except Exception:
        raise BridgeError('Invalid NATS credentials file') from None

    expiry = claim.get('exp')
    if require_current and expiry is not None and expiry <= time.time():
        raise CredentialsExpired('NATS credentials expired')

    def sign(nonce):
        key = nkeys.from_seed(seed)
        try:
            return base64.b64encode(key.sign(nonce.encode('ascii')))
        finally:
            key.wipe()

    # The broker handshake and enrollment ACK use the same immutable snapshot.
    return text, sign


def account(claim):
    return claim.get('nats', {}).get('issuer_account') or claim['iss']


def credential_text(result, previous, agent):
    import nkeys

    jwt, seed = result.get('jwt'), result.get('seed')
    claim = claims(jwt)
    try:
        expiry = datetime.fromisoformat(result['expires_at']).timestamp()
        if (claim['name'] != agent or previous['name'] != agent or account(claim) != account(previous)
                or claim['exp'] != expiry or claim['exp'] <= previous['exp']
                or not isinstance(seed, str) or not re.fullmatch(r'SU[A-Z2-7]{56}', seed)):
            raise ValueError
        key = nkeys.from_seed(seed.encode('ascii'))
        try:
            if key.public_key.decode('ascii') != claim['sub']:
                raise ValueError
        finally:
            key.wipe()
    except Exception:
        # Parsing failures must not echo the returned credentials.
        raise BridgeError('NATS renewal returned credentials for a different identity or expiry') from None
    return f'{JWT_START}\n{jwt}\n------END NATS USER JWT------\n\n{SEED_START}\n{seed}\n------END USER NKEY SEED------\n'


class CredentialChangeActive(BridgeError):
    pass


@contextmanager
def renewal_lock(path):
    import fcntl

    lock = os.open(path.with_suffix(path.suffix + '.renew.lock'), os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
    try:
        info = os.fstat(lock)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise BridgeError('Use a private NATS renewal lock')
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise CredentialChangeActive('A credential change is active. Retry after it finishes.') from None
        yield
    finally:
        os.close(lock)


async def renew_if_due(client, path):
    previous = current_claims(path)
    if previous['exp'] > time.time() + RENEW_AHEAD:
        return False
    try:
        with renewal_lock(path):
            previous = current_claims(path)
            now = time.time()
            if not now < previous['exp'] <= now + RENEW_AHEAD:
                return False
            result = await client.request('ctl.renew', {'client_version': build_version()})
            text = credential_text(result, previous, client.agent)
            if current_claims(path) != previous:
                return False
            fd, replacement = mkstemp(prefix='.csl-renew-', dir=path.parent)
            try:
                with os.fdopen(fd, 'w', encoding='ascii') as temporary:
                    temporary.write(text)
                    temporary.flush()
                    os.fsync(temporary.fileno())
                os.replace(replacement, path)
                directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            finally:
                if os.path.exists(replacement):
                    os.unlink(replacement)
    except CredentialChangeActive:
        return False
    return True


async def renew_configured(settings, stopping):
    """Renew installed conversational credentials without opening an inbox."""
    from nats.errors import Error

    from csl_nats import Client, close_best_effort

    slots = asyncio.Semaphore(4)

    async def one(name, endpoint):
        if endpoint.get('cli') == 'none' or stopping():
            return
        path = endpoint['credentials']
        async with slots:
            if stopping():
                return
            client = None
            try:
                claim = current_claims(path)
                now = time.time()
                if claim['name'] != name or not now < claim['exp'] <= now + RENEW_AHEAD:
                    return
                async with asyncio.timeout(25):
                    client = await Client.connect_active(settings, name)
                    await renew_if_due(client, path)
            except (BridgeError, Error, OSError, ValueError, KeyError) as error:
                LOG.warning('Installed credential renewal deferred for %s (%s)', name, type(error).__name__)
            finally:
                if client:
                    await close_best_effort(client.connection)

    await asyncio.gather(*(one(name, endpoint) for name, endpoint in settings['agents'].items()))


def maintain_credentials(connector, config_path):
    from csl_nats import config

    async def maintain():
        while not connector.stop.is_set():
            try:
                await renew_configured(config(config_path, quarantine=True), connector.stop.is_set)
            except (BridgeError, OSError) as error:
                LOG.warning('Installed credential scan deferred (%s)', type(error).__name__)
            await asyncio.to_thread(connector.stop.wait, 60)

    asyncio.run(maintain())
