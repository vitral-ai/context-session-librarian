"""Fixed-purpose same-installation Connect recovery. No generic HTTP surface."""
import base64
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import re
import signal
import time
import urllib.parse
import uuid

from csl_sync_auth import Tokens
from csl_sync_http import HTTP, Registry, checked_url
from csl_sync_state import SyncError, exclusive, private_json, read_private_json
from csl_sync_writer import Writer

FIELDS = {'schema_version', 'enrollment_id', 'environment_id', 'generation', 'host_id',
          'challenge_id', 'expires_at', 'expected_account_id', 'expected_device_id',
          'receipt_base64', 'proof'}


@contextmanager
def consent_interrupts():
    """Unwind private authorization-file cleanup on owner cancellation."""
    def interrupted(signum, frame):
        raise KeyboardInterrupt
    previous = {}
    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous[signum] = signal.signal(signum, interrupted)
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def timestamp(value):
    try:
        if (not isinstance(value, str) or len(value) > 64 or re.fullmatch(
                r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})', value) is None):
            raise ValueError
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if parsed.tzinfo is None:
            raise ValueError
        return parsed.timestamp()
    except (ValueError, OverflowError):
        raise SyncError('invalid_recovery_request') from None


def canonical_uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def read_request(stream):
    raw = stream.read(32769)
    try:
        if len(raw) > 32768:
            raise ValueError
        def closed(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError
                result[key] = value
            return result
        value = json.loads(raw, object_pairs_hook=closed)
        if not isinstance(value, dict) or set(value) != FIELDS:
            raise ValueError
        if type(value['schema_version']) is not int or value['schema_version'] != 1:
            raise ValueError
        if not all(canonical_uuid(value[key]) for key in
                   ('enrollment_id', 'environment_id', 'challenge_id', 'expected_device_id')):
            raise ValueError
        if type(value['generation']) is not int or not 0 <= value['generation'] < 2**63:
            raise ValueError
        for key, pattern in (('host_id', r'host-[0-9a-f]{16}'),
                             ('expected_account_id', r'[0-9a-f]{24}'),
                             ('receipt_base64', r'[A-Za-z0-9_-]{1,8192}')):
            if not isinstance(value[key], str) or re.fullmatch(pattern, value[key]) is None:
                raise ValueError
        receipt = value['receipt_base64']
        decoded = base64.b64decode(receipt + '=' * (-len(receipt) % 4), altchars=b'-_', validate=True)
        if base64.urlsafe_b64encode(decoded).decode().rstrip('=') != receipt:
            raise ValueError
        if not isinstance(json.loads(decoded), dict):
            raise ValueError
        proof = value['proof']
        if (not isinstance(proof, str) or len(proof) > 8192 or not proof.isascii()
                or not proof.startswith('-----BEGIN SSH SIGNATURE-----\n')
                or not proof.rstrip('\n').endswith('\n-----END SSH SIGNATURE-----')):
            raise ValueError
        timestamp(value['expires_at'])
        return value
    except (ValueError, UnicodeError, TypeError, RecursionError):
        raise SyncError('invalid_recovery_request') from None


def validate_result(value, request):
    keys = {'state', 'enrollment_id', 'environment_id', 'generation', 'host_id', 'expires_at'}
    if (not isinstance(value, dict) or set(value) != keys or value.get('state') != 'recovered'
            or any(value.get(key) != request[key] for key in
                   ('enrollment_id', 'environment_id', 'generation', 'host_id'))
            or type(value.get('generation')) is not int):
        raise SyncError('invalid_recovery_response')
    try:
        if timestamp(value['expires_at']) <= time.time():
            raise SyncError('invalid_recovery_response')
    except SyncError:
        raise SyncError('invalid_recovery_response') from None
    return value


def recover(state, request, *, consent=False):
    settings = state.get('settings', {})
    device = request['expected_device_id']
    if (settings.get('kind') != 'local' or not settings.get('enabled')
            or not state.get('registered') or state.get('device_id') != device):
        raise SyncError('writer_device_required')
    http = HTTP(timeout=2, attempts=1)
    tokens = Tokens(state.root, settings, http=http, allow_inflight_replay=False)
    digest = hashlib.sha256(json.dumps(request, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    journal_path = state.root / ('connect-recovery-' + request['challenge_id'] + '.json')

    def attest(selected_tokens):
        account = Writer(state, Registry(settings['endpoint'], selected_tokens, http=http)).attest(device)
        if account != request['expected_account_id']:
            raise SyncError('recovery_owner_mismatch')

    with exclusive(state.root):
        journal = read_private_json(journal_path) or {}
        if journal and journal.get('request_sha256') != digest:
            raise SyncError('recovery_request_conflict')
        if journal.get('result'):
            attest(tokens)
            result = validate_result(journal['result'], request)
            return ({'state': 'consent_ready', 'enrollment_id': request['enrollment_id'],
                     'challenge_id': request['challenge_id']} if consent else result)
        remaining = timestamp(request['expires_at']) - time.time()
        if remaining <= 0:
            raise SyncError('recovery_challenge_expired')
        if consent:
            credentials = read_private_json(tokens.path) or {}
            if not (journal.get('consent_session_id') and credentials.get('refresh_state') == 'ready' and
                    credentials.get('session_id') == journal['consent_session_id']):
                authorization = state.root / 'connect-recovery-authorization.json'
                options = dict(device_id=device, device_label=settings.get('label'),
                               callback_port=settings.get('callback_port', 0), timeout=min(180, remaining))
                if settings.get('manual_browser'):
                    def browser(url):
                        private_json(authorization, {'authorization_url': url}, durable=True)
                        return True
                    options['browser'] = browser
                def validate(candidate):
                    # Validate new consent before replacing this profile's credentials.
                    class Candidate:
                        def access_token(self):
                            return candidate['access_token']
                    attest(Candidate())
                    if timestamp(request['expires_at']) <= time.time():
                        raise SyncError('recovery_challenge_expired')
                    session = candidate.get('session_id')
                    if not isinstance(session, str) or not 0 < len(session) <= 512:
                        raise SyncError('invalid_token_response')
                with consent_interrupts():
                    try:
                        tokens.sign_in(validate=validate, **options)
                    finally:
                        authorization.unlink(missing_ok=True)
                credentials = read_private_json(tokens.path)
                journal = {'request_sha256': digest, 'consent_session_id': credentials['session_id']}
                private_json(journal_path, journal, durable=True)
            attest(tokens)
            if timestamp(request['expires_at']) <= time.time():
                raise SyncError('recovery_challenge_expired')
            return {'state': 'consent_ready', 'enrollment_id': request['enrollment_id'],
                    'challenge_id': request['challenge_id']}
        attest(tokens)
        if timestamp(request['expires_at']) <= time.time():
            raise SyncError('recovery_challenge_expired')
        # Pin exact retry bytes before a request that might commit remotely.
        journal = dict(journal, request_sha256=digest)
        private_json(journal_path, journal, durable=True)
        parts = urllib.parse.urlsplit(checked_url(settings['token_endpoint']))
        origin = urllib.parse.urlunsplit((parts.scheme, parts.netloc, '', '', ''))
        body = {key: request[key] for key in ('challenge_id', 'receipt_base64', 'proof')}
        result = http.request(origin + '/vitral-connect/v1/enrollments/' + request['enrollment_id'] + '/recover',
                              'POST', data=json.dumps(body, separators=(',', ':')).encode(),
                              headers={'Content-Type': 'application/json',
                                       'Authorization': 'Bearer ' + tokens.access_token()}, retry=False)
        result = validate_result(result, request)
        private_json(journal_path, dict(journal, request_sha256=digest, result=result), durable=True)
        return result
