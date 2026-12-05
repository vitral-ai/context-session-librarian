#!/usr/bin/env python3
"""Download and verify a private CSL release on a new machine."""

import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
from http.client import HTTPException
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID

MAX_ARCHIVE = 64 * 1024 * 1024
MAX_EXPANDED = 256 * 1024 * 1024
MAX_REPLY = 64 * 1024
INVITE_EXPIRED = 'Invite expired. Ask the owner for a new invite.'
HEX = r'[0-9a-f]'


class BootstrapError(Exception):
    pass


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        # Credentials belong to one origin and release link only.
        return None


def https_url(value, *, origin=False):
    if not isinstance(value, str) or any(not char.isascii() or ord(char) < 33 or ord(char) == 127
                                         for char in value):
        raise BootstrapError('Expected a valid HTTPS URL')
    try:
        url = urlsplit(value)
        port = url.port
    except ValueError:
        raise BootstrapError('Expected a valid HTTPS URL') from None
    if (url.scheme != 'https' or not url.hostname or url.username is not None or url.fragment
            or port == 0 or (origin and (url.query or url.path not in ('', '/')))):
        raise BootstrapError('Expected a valid HTTPS relay origin or release URL')
    return url


def split_code(code):
    try:
        invite_id, token = code.split('.', 1)
        if str(UUID(invite_id)) != invite_id or not re.fullmatch(HEX + '{64}', token):
            raise ValueError
    except ValueError:
        raise BootstrapError('Invalid invite code. Copy the full command from the owner.') from None
    return invite_id, token


def join_endpoint(origin, invite_id):
    url = https_url(origin, origin=True)
    return urlunsplit((url.scheme, url.netloc, f'/v1/comms/join/{invite_id}', '', ''))


def invite_deadline(value):
    try:
        result = datetime.fromisoformat(value)
        if result.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError
        return result
    except (TypeError, ValueError):
        raise BootstrapError('The invite expiry is invalid. Ask the owner for the exact invite.') from None


def relay_request(endpoint, request, *, expires_at=None):
    encoded = json.dumps(request, separators=(',', ':')).encode()
    frame = Request(endpoint, data=encoded, headers={'Content-Type': 'application/json'}, method='POST')
    try:
        with build_opener(NoRedirects()).open(frame, timeout=30) as response:
            body = response.read(MAX_REPLY + 1)
    except HTTPError as error:
        date = error.headers.get('Date') if error.headers else None
        error.close()
        expired = error.code == 410
        if error.code == 403 and expires_at is not None and date:
            try:
                expired = parsedate_to_datetime(date) >= invite_deadline(expires_at)
            except (TypeError, ValueError, OverflowError):
                pass
        if expired:
            raise BootstrapError(INVITE_EXPIRED) from None
        hints = {401: 'Ask the owner for the exact invite', 403: 'Ask the owner to verify the invite',
                 409: 'Resume on the original machine with its saved keys'}
        hint = hints.get(error.code, 'Retry the same join when the relay is reachable')
        raise BootstrapError(f'Enrollment relay refused the request. {hint}.') from None
    except (OSError, URLError, HTTPException):
        raise BootstrapError('Cannot reach the enrollment relay. Retry the same join.') from None
    if len(body) > MAX_REPLY:
        raise BootstrapError('Enrollment relay response was too large')
    try:
        result = json.loads(body)
    except (UnicodeError, ValueError):
        raise BootstrapError('Enrollment relay returned an invalid response') from None
    if not isinstance(result, dict):
        raise BootstrapError('Enrollment relay returned an invalid response')
    return result


def release_descriptor(prepared, now):
    if now >= invite_deadline(prepared.get('expires_at')):
        raise BootstrapError(INVITE_EXPIRED)
    release = prepared.get('release')
    if not isinstance(release, dict):
        raise BootstrapError('Invite has no release descriptor')
    digest, revision, size = release.get('sha256'), release.get('revision'), release.get('size')
    if (not isinstance(digest, str) or not re.fullmatch(HEX + '{64}', digest)
            or prepared.get('release_sha256') != digest
            or not isinstance(revision, str) or not re.fullmatch(HEX + '{40}', revision)
            or type(size) is not int or not 0 < size <= MAX_ARCHIVE):
        raise BootstrapError('Release descriptor does not match the invite')
    try:
        expiry = datetime.fromisoformat(release['expires_at'])
        invite_expiry = datetime.fromisoformat(prepared['expires_at'])
        utc = timezone.utc.utcoffset(None)
        if (expiry.utcoffset() != utc or invite_expiry.utcoffset() != utc
                or not now < expiry <= invite_expiry):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise BootstrapError('Release link is expired or invalid. Ask the owner to refresh the invite.') from None
    https_url(release.get('url'))
    return release


def download(release, archive):
    digest = hashlib.sha256()
    remaining = release['size']
    try:
        with (build_opener(NoRedirects()).open(release['url'], timeout=30) as response,
              archive.open('xb') as output):
            while remaining:
                data = response.read(min(remaining, 1024 * 1024))
                if not data:
                    break
                output.write(data)
                digest.update(data)
                remaining -= len(data)
            if remaining or response.read(1) or digest.hexdigest() != release['sha256']:
                raise BootstrapError('Release checksum or size differs. Ask the owner to verify the release.')
    except HTTPError as error:
        error.close()
        raise BootstrapError('Could not download release. Retry the same join.') from None
    except (OSError, URLError, HTTPException):
        raise BootstrapError('Could not download release. Retry the same join.') from None


def extract(archive, destination):
    size = 0
    try:
        with tarfile.open(archive, mode='r:gz') as package:
            for count, member in enumerate(package, start=1):
                path = PurePosixPath(member.name)
                size += member.size
                if (path.is_absolute() or '..' in path.parts or not path.parts or member.size < 0
                        or not (member.isfile() or member.isdir()) or count > 30_000 or size > MAX_EXPANDED):
                    raise BootstrapError('Release archive has an unsafe path, type, or size')
                package.extract(member, destination, filter='data')
    except (OSError, tarfile.TarError):
        raise BootstrapError('Could not extract the verified release archive') from None


def bootstrap(origin, code, *, expected_sha256, session=None, expires_at=None):
    invite_id, token = split_code(code)
    endpoint = join_endpoint(origin, invite_id)
    if expires_at is not None:
        invite_deadline(expires_at)
        prepared = relay_request(endpoint, {'action': 'prepare', 'token': token}, expires_at=expires_at)
        if invite_deadline(prepared.get('expires_at')) != invite_deadline(expires_at):
            raise BootstrapError('The relay returned a different invite expiry.')
    else:
        prepared = relay_request(endpoint, {'action': 'prepare', 'token': token})
    if prepared.get('id') != invite_id or prepared.get('state') not in ('prepared', 'claimed'):
        raise BootstrapError('Enrollment relay returned a different invite')
    release = release_descriptor(prepared, datetime.now(timezone.utc))
    if release['sha256'] != expected_sha256:
        raise BootstrapError('Release checksum differs from the owner-pinned join command')
    with TemporaryDirectory(prefix='csl-join-') as scratch:
        root = Path(scratch)
        archive = root / 'csl.tar.gz'
        download(release, archive)
        extract(archive, root / 'release')
        source = root / 'release'
        launcher = source / 'csl'
        try:
            readback = subprocess.check_output([sys.executable, launcher, '--version'], timeout=15, text=True)
        except (OSError, subprocess.SubprocessError):
            raise BootstrapError('The verified archive did not provide a working CSL launcher') from None
        if not readback.strip().endswith('+' + release['revision']):
            raise BootstrapError('The verified release reports a different revision')
        phase = source / 'csl_comms_join.py'
        if not phase.is_file():
            raise BootstrapError('The invite points to a release without the join installer')
        return subprocess.run([sys.executable, phase, '--prepared'], input=json.dumps({
            'origin': origin, 'code': code, 'prepared': prepared, 'archive': str(archive), 'session': session,
        }), text=True, check=False).returncode


def main(argv=None):
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--relay', required=True, help='Trusted HTTPS enrollment relay origin.')
    parser.add_argument('--release-sha256', required=True, help='Owner-pinned archive SHA-256.')
    parser.add_argument('--session', help='Adopt an existing native session UUID.')
    parser.add_argument('--invite-expires-at', help='Exact UTC expiry from the owner invite.')
    args = parser.parse_args(argv)
    try:
        # The opaque invite belongs on stdin, never in a child command line.
        if not re.fullmatch(HEX + '{64}', args.release_sha256):
            raise BootstrapError('Use the SHA-256 from the owner-pinned join command')
        return bootstrap(args.relay, sys.stdin.readline(128).strip(),
                         expected_sha256=args.release_sha256, session=args.session, expires_at=args.invite_expires_at)
    except BootstrapError as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
