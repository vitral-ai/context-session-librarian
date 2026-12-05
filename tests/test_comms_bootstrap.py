from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from csl_comms_bootstrap import (
    BootstrapError, bootstrap, download, extract, join_endpoint, relay_request, release_descriptor, split_code,
)


class BootstrapTests(unittest.TestCase):
    def test_code_and_secure_endpoint(self):
        code = '8c97c293-6cf8-49e0-a234-dfd5fda120a7.' + 'a' * 64
        invite, token = split_code(code)
        self.assertEqual(token, 'a' * 64)
        self.assertEqual(join_endpoint('https://enroll.example', invite),
                         'https://enroll.example/v1/comms/join/' + invite)
        for url in ('http://enroll.example', 'https://user@enroll.example',
                    'https://enroll.example/path', 'https://enroll.example/?secret=1'):
            with self.assertRaises(BootstrapError):
                join_endpoint(url, invite)

    def test_descriptor_expiry_and_exact_scope(self):
        now = datetime.now(timezone.utc)
        release = {
            'url': 'https://release.example/exact?sig=private',
            'sha256': 'a' * 64, 'revision': 'b' * 40, 'size': 123,
            'expires_at': (now + timedelta(minutes=1)).isoformat(),
        }
        prepared = {'release_sha256': release['sha256'], 'release': release,
                    'expires_at': (now + timedelta(minutes=2)).isoformat()}
        self.assertEqual(release_descriptor(prepared, now), release)
        with self.assertRaisesRegex(BootstrapError, 'does not match'):
            release_descriptor(dict(prepared, release_sha256='c' * 64), now)
        with self.assertRaisesRegex(BootstrapError, 'expired or invalid'):
            release_descriptor(prepared, now + timedelta(minutes=2))
        with self.assertRaisesRegex(BootstrapError, 'expired or invalid'):
            release_descriptor(dict(prepared, expires_at=now.isoformat()), now)

    def test_relay_cannot_change_the_owner_release_pin(self):
        now = datetime.now(timezone.utc)
        invite = '8c97c293-6cf8-49e0-a234-dfd5fda120a7'
        expiry = (now + timedelta(minutes=2)).isoformat()
        prepared = {
            'id': invite, 'state': 'prepared', 'expires_at': expiry, 'release_sha256': 'a' * 64,
            'release': {'url': 'https://release.example/exact', 'sha256': 'a' * 64,
                        'revision': 'b' * 40, 'size': 123, 'expires_at': expiry},
        }
        with (patch('csl_comms_bootstrap.relay_request', return_value=prepared),
              patch('csl_comms_bootstrap.download') as get):
            with self.assertRaisesRegex(BootstrapError, 'owner-pinned'):
                bootstrap('https://join.example', invite + '.' + 'f' * 64, expected_sha256='c' * 64)
        get.assert_not_called()

    def test_download_enforces_hash_and_length_before_use(self):
        data = b'verified fixture'
        with TemporaryDirectory() as tmp, patch('csl_comms_bootstrap.build_opener') as opener:
            opener.return_value.open.side_effect = [BytesIO(data), BytesIO(data + b'x'), BytesIO(data)]
            release = {'size': len(data), 'sha256': sha256(data).hexdigest(), 'url': 'https://release.example'}
            download(release, Path(tmp) / 'valid')
            self.assertEqual((Path(tmp) / 'valid').read_bytes(), data)
            for name, descriptor in [('oversized', release), ('bad-hash', dict(release, sha256='0' * 64))]:
                with self.assertRaisesRegex(BootstrapError, 'checksum or size'):
                    download(descriptor, Path(tmp) / name)

    def test_bundle_refuses_links_and_traversal(self):
        for name, kind in (('../outside', tarfile.REGTYPE), ('link', tarfile.SYMTYPE)):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                archive = root / 'fixture.gz'
                with tarfile.open(archive, 'w:gz') as package:
                    member = tarfile.TarInfo(name)
                    member.type = kind
                    member.linkname = '../outside'
                    package.addfile(member)
                with self.assertRaisesRegex(BootstrapError, 'unsafe'):
                    extract(archive, root / 'release')
                self.assertFalse((root / 'outside').exists())

    def test_relay_refusal_is_sanitized(self):
        for status, hint in ((403, 'verify the invite'), (409, 'original machine'), (410, 'new invite')):
            opener = Mock()
            body = BytesIO(b'private response')
            opener.open.side_effect = HTTPError('https://enroll.example', status, 'private-token', None, body)
            with patch('csl_comms_bootstrap.build_opener', return_value=opener):
                with self.assertRaisesRegex(BootstrapError, hint) as raised:
                    relay_request('https://enroll.example', {'token': 'private-token'})
            self.assertNotIn('private-token', str(raised.exception))
            self.assertTrue(body.closed)
