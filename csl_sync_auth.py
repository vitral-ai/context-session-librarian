"""Public-client browser PKCE and crash-aware rotating refresh, standard library only."""
import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
import secrets
import time
import urllib.parse
import webbrowser

from csl_sync_http import HTTP, RequestNotSent, checked_url
from csl_sync_state import SyncError, exclusive, private_json, read_private_json, startup_lock


def token_response(value):
    if value.get('token_type', '').lower() != 'bearer':
        raise SyncError('invalid_token_response')
    for key in ('access_token', 'refresh_token'):
        token = value.get(key)
        if not isinstance(token, str) or not token or len(token) > 65536 or any(not 33 <= ord(c) <= 126 for c in token):
            raise SyncError('invalid_token_response')
    expires = value.get('expires_in')
    if type(expires) not in (int, float) or not 0 < expires <= 366 * 86400:
        raise SyncError('invalid_token_response')
    return {'access_token': value['access_token'], 'refresh_token': value['refresh_token'],
            'expires_at': time.time() + expires, 'refresh_state': 'ready',
            'session_id': value.get('session_id')}


class Tokens:
    def __init__(self, root, config, *, http=None, clock=time.time, allow_inflight_replay=True, watch_startup=False):
        self.root, self.config = root, config
        self.watch_startup = watch_startup
        self.path = root / 'credentials.json'
        self.http, self.clock = http or HTTP(), clock
        self.allow_inflight_replay = allow_inflight_replay

    def status(self):
        value = read_private_json(self.path)
        return {'signed_in': bool(value and value.get('access_token') and value.get('refresh_state') != 'revoked'),
                'state': value.get('refresh_state', 'signed_out') if value else 'signed_out',
                'expires_at': value.get('expires_at') if value else None}

    def _save(self, value):
        private_json(self.path, value, durable=True)

    def revoke_locally(self):
        with exclusive(self.root, 'oauth.lock'):
            self._save({'refresh_state': 'revoked'})

    def _exchange(self, fields, *, timeout=None):
        return self.http.request(checked_url(self.config['token_endpoint']), 'POST',
                                 data=urllib.parse.urlencode(fields).encode(),
                                 headers={'Content-Type': 'application/x-www-form-urlencoded'}, retry=False,
                                 **({'timeout': timeout} if timeout is not None else {}),
                                 **({'device_code': True} if fields.get('grant_type') ==
                                    'urn:ietf:params:oauth:grant-type:device_code' else {}))

    def access_token(self, force_refresh=False):
        # Host pre-bind attestation may still be refreshing. Wait once, before
        # reading credentials. All refresh and replay decisions stay unchanged.
        first, self.watch_startup = self.watch_startup, False
        with (startup_lock(self.root, 'oauth.lock', 7) if first else exclusive(self.root, 'oauth.lock')):
            value = read_private_json(self.path)
            if not value or value.get('refresh_state') == 'revoked':
                raise SyncError('sign_in_required')
            if value.get('refresh_state') == 'inflight' and not self.allow_inflight_replay:
                raise SyncError('refresh_outcome_unknown')
            if value.get('refresh_state') == 'ready' and not force_refresh and value.get('expires_at', 0) > self.clock() + 30:
                return value['access_token']
            if not value.get('refresh_token'):
                raise SyncError('sign_in_required')
            grace = self.config.get('refresh_replay_grace_seconds', 0)
            previous = dict(value)
            if value.get('refresh_state') == 'inflight':
                if not grace:
                    # This issuer documents no successor replay: a retry could
                    # look like reuse, so only a person can sign in again.
                    raise SyncError('refresh_outcome_unknown')
                # The issuer hands the same successor back for a renewal it
                # completed, or never rotated if the outage stopped it first.
                # Replay the pending renewal; only the issuer's answer settles it.
                value['replay_attempted'] = True
            else:
                value.update(refresh_state='inflight', refresh_started_at=self.clock(), replay_attempted=False)
            self._save(value)  # Durable BEFORE consuming a rotating credential.
            for attempt in range(2):
                try:
                    response = self._exchange({'grant_type': 'refresh_token', 'refresh_token': value['refresh_token'],
                                               'client_id': self.config['client_id']})
                    result = token_response(response)
                    self._save(result)
                    return result['access_token']
                except SyncError as error:
                    if isinstance(error, RequestNotSent) and attempt == 0 and previous.get('refresh_state') == 'ready':
                        # No rotating credential was submitted. Restore only this
                        # attempt, never an earlier ambiguous or replayed attempt.
                        self._save(previous)
                        raise
                    if error.code in ('invalid_grant', 'session_revoked'):
                        self._save({'refresh_state': 'revoked'})
                        raise SyncError('credential_revoked') from None
                    elapsed = self.clock() - value['refresh_started_at']
                    if attempt == 0 and grace and 0 <= elapsed < grace and not value['replay_attempted']:
                        # Only opt in when the issuer documents successor replay, never generic retry.
                        value['replay_attempted'] = True
                        self._save(value)
                        continue
                    if not grace:
                        raise SyncError('refresh_outcome_unknown') from None
                    # 5xx, timeout or unreachable: no answer on this credential
                    # yet. Stay pending; the next pass replays it (R8-2).
                    raise SyncError('refresh_pending', retryable=True) from None

    def sign_in(self, *, browser=webbrowser.open, timeout=180, device_id=None, device_label=None, callback_port=0, validate=None, progress=None):
        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
        state = secrets.token_urlsafe(32)
        result = {}

        class Callback(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass  # Query strings contain one-time credentials.

            def do_GET(self):
                query = urllib.parse.urlsplit(self.path)
                params = urllib.parse.parse_qs(query.query)
                valid = query.path == '/callback' and hmac.compare_digest(params.get('state', [''])[0], state)
                if valid:
                    result.update(code=params.get('code', [None])[0], error=bool(params.get('error')))
                self.send_response(200 if valid else 400)
                self.send_header('Content-Type', 'text/plain; charset=utf-8')
                self.send_header('Cache-Control', 'no-store')
                self.end_headers()
                self.wfile.write(b'You may close this window.' if valid else b'Invalid callback.')

        with exclusive(self.root, 'oauth.lock'):
            try:
                callback_server = HTTPServer(('127.0.0.1', callback_port), Callback)
            except OSError:
                raise SyncError('loopback_callback_unavailable') from None
            with callback_server as server:
                server.timeout = .2
                redirect = 'http://127.0.0.1:' + str(server.server_port) + '/callback'
                params = {'response_type': 'code', 'client_id': self.config['client_id'], 'redirect_uri': redirect,
                          'scope': self.config.get('scope', 'session_sync offline_access'), 'state': state,
                          'code_challenge': challenge, 'code_challenge_method': 'S256'}
                if device_label:
                    params['device_label'] = device_label
                if self.config.get('audience'):
                    params['audience'] = self.config['audience']
                if not browser(checked_url(self.config['authorization_endpoint']) + '?' + urllib.parse.urlencode(params)):
                    raise SyncError('browser_unavailable')
                deadline = time.monotonic() + timeout
                next_progress = 0
                while not result and time.monotonic() < deadline:
                    remaining = max(0, int(deadline - time.monotonic()))
                    if progress is not None and time.monotonic() >= next_progress:
                        progress(remaining)
                        next_progress = time.monotonic() + 10
                    server.handle_request()
                if not result:
                    raise SyncError('sign_in_timeout')
                if result.get('error') or not result.get('code'):
                    raise SyncError('sign_in_denied')
                fields = {'grant_type': 'authorization_code', 'code': result['code'], 'redirect_uri': redirect,
                          'client_id': self.config['client_id'], 'code_verifier': verifier}
                if device_id:
                    fields['installation_id'] = device_id
                if device_label:
                    fields['device_label'] = device_label
                # An uncertain code exchange is not repeated; start a fresh browser flow.
                value = token_response(self._exchange(fields))
                if validate is not None:
                    validate(value)
                self._save(value)
                return self.status()

    def sign_in_device_code(self, *, display, timeout=180, device_id=None,
                            device_label=None, expected_account_id=None, validate=None, progress=None,
                            monotonic=None, sleep=None):
        """RFC 8628 approval; only the public verification URI/code leave here.

        Polls are individual submissions, never HTTP-layer retries. Failed or
        interrupted approval leaves any previous credentials untouched.
        """
        monotonic, sleep = monotonic or time.monotonic, sleep or time.sleep
        endpoint = self.config.get('device_authorization_endpoint')
        if not endpoint:
            raise SyncError('device_code_unavailable')
        fields = {'client_id': self.config['client_id'],
                  'scope': self.config.get('scope', 'session_sync offline_access')}
        if device_id:
            fields['installation_id'] = device_id
        if device_label:
            fields['device_label'] = device_label
        if expected_account_id:
            fields['expected_account_id'] = expected_account_id
        with exclusive(self.root, 'oauth.lock'):
            started = monotonic()
            try:
                approval = self.http.request(checked_url(endpoint), 'POST',
                    data=urllib.parse.urlencode(fields).encode(),
                    headers={'Content-Type': 'application/x-www-form-urlencoded'}, retry=False,
                    timeout=timeout, device_code=True)
            except SyncError as error:
                # Only this definitive pre-code refusal permits automatic PKCE
                # fallback. Poll failures must never start a second approval.
                if error.code == 'unauthorized_client' and error.status in (400, 401, 403):
                    raise SyncError('device_code_unavailable') from None
                raise
            for key in ('device_code', 'user_code', 'verification_uri'):
                value = approval.get(key)
                if (not isinstance(value, str) or not value or len(value) > 4096 or
                        any(not 33 <= ord(c) <= 126 for c in value)):
                    raise SyncError('invalid_device_authorization_response')
            uri = urllib.parse.urlsplit(approval['verification_uri'])
            if uri.fragment:
                raise SyncError('invalid_device_authorization_response')
            checked_url(urllib.parse.urlunsplit(uri._replace(query='')))
            expires, interval = approval.get('expires_in'), approval.get('interval', 5)
            if (type(expires) not in (int, float) or not math.isfinite(expires) or expires <= 0 or
                    type(interval) not in (int, float) or not math.isfinite(interval) or interval <= 0):
                raise SyncError('invalid_device_authorization_response')
            deadline = min(started + expires, started + timeout)
            display(approval['verification_uri'], approval['user_code'])
            poll = {'grant_type': 'urn:ietf:params:oauth:grant-type:device_code',
                    'client_id': self.config['client_id'], 'device_code': approval['device_code']}
            while monotonic() < deadline:
                # Wait at least the server interval before every poll, including
                # the first. Progress is independent of a potentially long wait.
                next_poll = monotonic() + interval
                while monotonic() < min(next_poll, deadline):
                    if progress is not None:
                        progress(max(0, int(deadline - monotonic())))
                    sleep(min(10, next_poll - monotonic(), deadline - monotonic()))
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                try:
                    value = token_response(self._exchange(poll, timeout=remaining))
                except SyncError as error:
                    if error.code == 'authorization_pending':
                        continue
                    if error.code == 'slow_down':
                        interval += 5
                        continue
                    if error.code == 'access_denied':
                        raise SyncError('sign_in_denied') from None
                    if error.code == 'expired_token':
                        raise SyncError('sign_in_timeout') from None
                    if error.code == 'registry_unavailable' or error.status == 408:
                        # RFC 8628: reduce polling frequency on connection timeout.
                        interval *= 2
                        continue
                    raise
                if monotonic() >= deadline:
                    raise SyncError('sign_in_timeout')
                if validate is not None:
                    validate(value)
                if monotonic() >= deadline:
                    raise SyncError('sign_in_timeout')
                self._save(value)
                return self.status()
            raise SyncError('sign_in_timeout')


def discover(url, *, http=None):
    value = (http or HTTP()).request(checked_url(url))
    if 'S256' not in value.get('code_challenge_methods_supported', []):
        raise SyncError('pkce_s256_unavailable')
    if 'none' not in value.get('token_endpoint_auth_methods_supported', ['none']):
        raise SyncError('public_client_unavailable')
    try:
        result = {'authorization_endpoint': checked_url(value['authorization_endpoint']),
                  'token_endpoint': checked_url(value['token_endpoint'])}
        if 'device_authorization_endpoint' in value:
            result['device_authorization_endpoint'] = checked_url(value['device_authorization_endpoint'])
        if 'refresh_replay_grace_seconds' in value:
            grace = value['refresh_replay_grace_seconds']
            if type(grace) is not int or not 0 <= grace <= 30:
                raise SyncError('invalid_discovery')
            result['refresh_replay_grace_seconds'] = grace
        return result
    except (KeyError, TypeError):
        raise SyncError('invalid_discovery') from None
