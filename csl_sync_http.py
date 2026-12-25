"""Bounded registry/OAuth HTTP without redirecting credentials or logging bodies."""
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import ipaddress
import uuid
import http.client
import math
import random
import re
from email.utils import parsedate_to_datetime

from csl_sync_fs import mark_activity
from csl_sync_state import SyncError
from csl_version import __version__ as VERSION

MAX_RESPONSE = 16 * 1024 * 1024
DEVICE_CODE_ERRORS = {'authorization_pending', 'slow_down', 'access_denied', 'expired_token', 'unauthorized_client'}
ERROR_CODES = {'writer_cancel_unauthorized', 'writer_handoff_acquired', 'writer_workspace_changed',
               'writer_handoff_canceled', 'invalid_request', 'account_busy', 'recovery_sign_in_required', 'recovery_unbound',
               'unauthenticated', 'session_revoked', 'forbidden', 'not_found', 'invalid_input',
               'prefix_mismatch', 'revision_conflict', 'idempotency_conflict', 'limit_exceeded',
               'writer_device_required', 'writer_fenced', 'writer_in_use', 'writer_snapshot_changed',
               'writer_request_conflict', 'writer_unsupported_source', 'writer_snapshot_incomplete', 'tombstoned', 'package_unavailable', 'unavailable', 'quota_exceeded', 'invalid_grant', 'device_removed'}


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


def retry_after_seconds(value):
    """Accept Retry-After delta seconds or an HTTP date; never retry early."""
    if not isinstance(value, str):
        return None
    try:
        if re.fullmatch(r'[0-9]+', value.strip()):
            seconds = float(value)
            return seconds if math.isfinite(seconds) else 1e9
        stamp = parsedate_to_datetime(value)
        if stamp.tzinfo is not None:
            return max(0, stamp.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        pass
    return None


class WriterRetryBudget:
    """Registry retry admission, not a deadline for credential rotation.

    Token lookup/refresh keeps its own bounded recovery policy. Its elapsed time
    consumes this window; no Registry submission is admitted after it closes.
    """
    def __init__(self):
        self.deadline = time.monotonic() + 45
        self.attempts = 0
        self.failure = None

    def exhausted(self):
        return self.attempts >= 8 or time.monotonic() >= self.deadline


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class RequestNotSent(SyncError):
    """The transport proved no HTTP request bytes could have been sent."""
    def __init__(self):
        super().__init__('registry_unavailable', retryable=True)


class _ConnectFailed(OSError):
    pass


SEND_SLICE = 256 * 1024


class _BeforeRequest:
    _request_started = False

    def connect(self):
        try:
            super().connect()
        except OSError:
            if not self._request_started:
                raise _ConnectFailed() from None
            raise

    def send(self, data):
        if self.sock is None and self.auto_open:
            self.connect()
        # Mark BEFORE sendall: an exception there cannot prove zero bytes.
        self._request_started = True
        if isinstance(data, (bytes, bytearray, memoryview)) and len(data) > SEND_SLICE:
            # .63 watchdog: a slow but moving upload is progress, slice by slice.
            view = memoryview(data)
            for start in range(0, len(view), SEND_SLICE):
                super().send(view[start:start + SEND_SLICE])
                mark_activity('upload')
            return None
        result = super().send(data)
        mark_activity('upload')
        return result


class _HTTPConnection(_BeforeRequest, http.client.HTTPConnection):
    pass


class _HTTPSConnection(_BeforeRequest, http.client.HTTPSConnection):
    pass


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, request):
        return self.do_open(_HTTPConnection, request)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, request):
        return self.do_open(_HTTPSConnection, request, context=self._context)


class HTTP:
    error_codes = ERROR_CODES

    def __init__(self, *, timeout=15, attempts=3, sleep=time.sleep):
        self.timeout, self.attempts, self.sleep = timeout, attempts, sleep
        self.opener = urllib.request.build_opener(NoRedirect(), _HTTPHandler(), _HTTPSHandler())

    def request_created(self, request):
        """No-op boundary; workload evidence is explicitly enabled in its worker."""

    def error_metadata(self, failure, detail):
        """Optional boundary for a subclass to retain validated public metadata."""

    def request(self, url, method='GET', *, data=None, headers=None, retry=False, writer_busy=False, timeout=None, device_code=False):
        budget = (writer_busy if isinstance(writer_busy, WriterRetryBudget) else
                  WriterRetryBudget() if writer_busy else None)
        deadline = budget.deadline if budget else None
        request_timeout = self.timeout if timeout is None else min(self.timeout, timeout)
        accepted_errors = self.error_codes | DEVICE_CODE_ERRORS if device_code else self.error_codes
        attempt = 0
        while True:
            if budget:
                if budget.exhausted():
                    raise budget.failure or SyncError('account_busy', status=429, retryable=True)
                budget.attempts += 1
            try:
                request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
                self.request_created(request)
                with self.opener.open(request, timeout=min(request_timeout, max(0.001, deadline - time.monotonic()))
                                      if deadline is not None else request_timeout) as response:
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
                retry_header = error.headers.get("Retry-After") if error.headers else None
                try:
                    value = json.loads(error.read(256 * 1024))
                    detail = value.get('error', {})
                    code = detail.get('code') if isinstance(detail, dict) else detail
                    delay = detail.get('retry_after_seconds') if isinstance(detail, dict) else None
                except (ValueError, UnicodeError, AttributeError):
                    code, delay, detail = None, None, None
                finally:
                    error.close()
                if not isinstance(code, str) or code not in accepted_errors:
                    code = 'http_' + str(error.code)
                transient = error.code in (408, 429, 500, 502, 503, 504)
                delay = min(max(float(delay), 0), 30) if type(delay) in (float, int) and math.isfinite(delay) else None
                if writer_busy and error.code == 429 and code == 'account_busy':
                    parsed = retry_after_seconds(retry_header)
                    if parsed is not None:
                        delay = max(delay or 0, parsed)
                failure = SyncError(code, status=error.code, retryable=transient, retry_after=delay)
                self.error_metadata(failure, detail)
            except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as error:
                reason = error.reason if isinstance(error, urllib.error.URLError) else error
                failure = (RequestNotSent() if isinstance(reason, _ConnectFailed) else
                           SyncError('registry_unavailable', retryable=True))
            if budget:
                budget.failure = failure
            if budget and failure.status == 429 and failure.code == 'account_busy':
                base = failure.retry_after if failure.retry_after is not None else min(2 ** (budget.attempts - 1), 8)
                wait = base + random.uniform(0.1, 0.5)
                if budget.exhausted() or time.monotonic() + wait >= deadline:
                    raise failure from None  # account_busy + retryable: keep the exact intent.
                self.sleep(wait)
                if time.monotonic() >= deadline:
                    raise failure from None
                continue
            if (not retry or not failure.retryable or attempt + 1 >= self.attempts or
                    (budget and budget.exhausted())):
                raise failure from None
            wait = failure.retry_after if failure.retry_after is not None else min(2 ** attempt, 8)
            if deadline is not None and time.monotonic() + wait >= deadline:
                raise failure from None
            self.sleep(wait)
            attempt += 1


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

    def call(self, method, path, *, body=None, binary=None, headers=None, key=None, writer_busy=False):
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
        writer_busy = writer_busy or (method == 'POST' and re.fullmatch(
            r'/sessions/[A-Za-z0-9_-]+/writer/(?:release|acquire|handoff/(?:release|acquire))', path))
        budget = WriterRetryBudget() if writer_busy else None
        for auth_attempt in range(2):
            if budget and budget.exhausted():
                raise budget.failure or SyncError('account_busy', status=429, retryable=True)
            supplied['Authorization'] = 'Bearer ' + self.tokens.access_token()
            try:
                return self.http.request(self.endpoint + path, method, data=binary, headers=supplied,
                                         retry=(method in ('GET', 'PUT', 'DELETE') or bool(key)),
                                         **({'writer_busy': budget} if budget else {}))
            except SyncError as error:
                if error.code == 'session_revoked':
                    self.tokens.revoke_locally()
                    raise
                if error.status != 401 or auth_attempt:
                    raise
                # Do not consume a rotating credential when no Registry retry
                # can follow. Credential rotation has its own timeout; its time
                # still consumes this admission window.
                if budget and budget.exhausted():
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
