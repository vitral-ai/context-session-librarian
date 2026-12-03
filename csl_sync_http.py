"""Bounded registry/OAuth HTTP without redirecting credentials or logging bodies."""
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import ipaddress
import uuid
import http.client

from csl_sync_state import SyncError
from csl_version import __version__ as VERSION

MAX_RESPONSE = 16 * 1024 * 1024
ERROR_CODES = {'recovery_sign_in_required', 'recovery_unbound',
               'unauthenticated', 'session_revoked', 'forbidden', 'not_found', 'invalid_input',
               'prefix_mismatch', 'revision_conflict', 'idempotency_conflict', 'limit_exceeded',
               'writer_device_required', 'writer_fenced', 'writer_in_use', 'writer_snapshot_changed',
               'writer_request_conflict', 'writer_unsupported_source', 'writer_snapshot_incomplete', 'tombstoned', 'package_unavailable', 'unavailable', 'quota_exceeded', 'invalid_grant'}


def checked_url(value):
    parts = urllib.parse.urlsplit(value)
    try:
        loopback = parts.hostname == 'localhost' or ipaddress.ip_address(parts.hostname).is_loopback
    except (ValueError, TypeError):
        loopback = False
    if (not isinstance(value, str) or any(ord(c) <= 32 for c in value) or
            (parts.scheme != 'https' and not (parts.scheme == 'http' and loopback)) or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment):
        raise SyncError('unsafe_endpoint_url')
    return value.rstrip('/')


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class HTTP:
    error_codes = ERROR_CODES

    def __init__(self, *, timeout=15, attempts=3, sleep=time.sleep):
        self.timeout, self.attempts, self.sleep = timeout, attempts, sleep
        self.opener = urllib.request.build_opener(NoRedirect())

    def request_created(self, request):
        """No-op boundary; workload evidence is explicitly enabled in its worker."""

    def error_metadata(self, failure, detail):
        """Optional boundary for a subclass to retain validated public metadata."""

    def request(self, url, method='GET', *, data=None, headers=None, retry=False):
        for attempt in range(self.attempts if retry else 1):
            try:
                request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
                self.request_created(request)
                with self.opener.open(request, timeout=self.timeout) as response:
                    raw = response.read(MAX_RESPONSE + 1)
                    if len(raw) > MAX_RESPONSE:
                        raise SyncError('response_limit_exceeded')
                    if not raw:
                        return {}
                    try:
                        result = json.loads(raw)
                    except (ValueError, UnicodeError):
                        raise SyncError('invalid_server_response') from None
                    if not isinstance(result, dict):
                        raise SyncError('invalid_server_response')
                    return result
            except urllib.error.HTTPError as error:
                try:
                    value = json.loads(error.read(256 * 1024))
                    detail = value.get('error', {})
                    code = detail.get('code') if isinstance(detail, dict) else detail
                    delay = detail.get('retry_after_seconds') if isinstance(detail, dict) else None
                except (ValueError, UnicodeError, AttributeError):
                    code, delay, detail = None, None, None
                finally:
                    error.close()
                if not isinstance(code, str) or code not in self.error_codes:
                    code = 'http_' + str(error.code)
                transient = error.code in (408, 429, 500, 502, 503, 504)
                delay = min(max(float(delay), 0), 30) if type(delay) in (float, int) else None
                failure = SyncError(code, status=error.code, retryable=transient, retry_after=delay)
                self.error_metadata(failure, detail)
            except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException):
                failure = SyncError('registry_unavailable', retryable=True)
            if not retry or not failure.retryable or attempt + 1 >= self.attempts:
                raise failure from None
            self.sleep(failure.retry_after if failure.retry_after is not None else min(2 ** attempt, 8))


    def download(self, url, headers, sink, limit, *, response_headers=None):
        """Stream one bounded binary body (never JSON-decoded, never logged)."""
        try:
            request = urllib.request.Request(url, method='GET', headers=headers or {})
            self.request_created(request)
            with self.opener.open(request, timeout=self.timeout) as response:
                if response_headers is not None:
                    # Only explicit public metadata requested by the caller;
                    # never relay arbitrary response headers to another process.
                    for name in tuple(response_headers):
                        values = response.headers.get_all(name, [])
                        response_headers[name] = values[0] if len(values) == 1 else None
                total = 0
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        return total
                    total += len(chunk)
                    if total > limit:
                        raise SyncError('response_limit_exceeded')
                    sink.write(chunk)
        except urllib.error.HTTPError as error:
            try:
                value = json.loads(error.read(256 * 1024))
                detail = value.get('error', {})
                code = detail.get('code') if isinstance(detail, dict) else detail
            except (ValueError, UnicodeError, AttributeError):
                code = None
            finally:
                error.close()
            if not isinstance(code, str) or code not in self.error_codes:
                code = 'http_' + str(error.code)
            raise SyncError(code, status=error.code, retryable=error.code in (408, 429, 500, 502, 503, 504)) from None
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException):
            raise SyncError('registry_unavailable', retryable=True) from None


class Registry:
    def __init__(self, endpoint, tokens, *, http=None):
        self.endpoint = checked_url(endpoint)
        self.tokens, self.http = tokens, http or HTTP()

    def call(self, method, path, *, body=None, binary=None, headers=None, key=None):
        if not path.startswith('/'):
            raise SyncError('invalid_registry_path')
        supplied = dict(headers or {})
        supplied.update({'X-Request-ID': str(uuid.uuid4()), 'X-App-Version': VERSION})
        if key:
            supplied['Idempotency-Key'] = key
        if body is not None:
            # Match content-addressed request identities even when nested dicts
            # were reconstructed in another order after a restart. Package JSON
            # is stored as RawMessage by compatible registries.
            binary = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
            supplied['Content-Type'] = 'application/json'
        elif binary is not None:
            supplied['Content-Type'] = 'application/octet-stream'
        for auth_attempt in range(2):
            supplied['Authorization'] = 'Bearer ' + self.tokens.access_token()
            try:
                return self.http.request(self.endpoint + path, method, data=binary, headers=supplied,
                                         retry=(method in ('GET', 'PUT', 'DELETE') or bool(key)))
            except SyncError as error:
                if error.code == 'session_revoked':
                    self.tokens.revoke_locally()
                    raise
                if error.status != 401 or auth_attempt:
                    raise
                self.tokens.access_token(force_refresh=True)

    def download(self, path, sink, limit, *, headers=None, response_headers=None):
        """GET a binary body with the signed-in device's own access token."""
        if not path.startswith('/'):
            raise SyncError('invalid_registry_path')
        headers = dict(headers or {})
        headers.update({'X-Request-ID': str(uuid.uuid4()), 'X-App-Version': VERSION})
        for auth_attempt in range(2):
            headers['Authorization'] = 'Bearer ' + self.tokens.access_token()
            try:
                options = {'response_headers': response_headers} if response_headers is not None else {}
                return self.http.download(self.endpoint + path, headers, sink, limit, **options)
            except SyncError as error:
                if error.code == 'session_revoked':
                    self.tokens.revoke_locally()
                    raise
                if error.status != 401 or auth_attempt:
                    raise
                self.tokens.access_token(force_refresh=True)
