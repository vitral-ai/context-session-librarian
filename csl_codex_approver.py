"""Codex approver (phase C, U4): approves Codex device codes in the plan account's browser profile.

Runs on the approver VM as the codex-approver identity (sec-enroll PR 295):
- subscribes to csl.<tenant>.approve.codex (queue group codex-approver); csl-secrets forwards
  {target, code, request_id, attempt_id} after checking the requester's grant (sec-service PR 298);
- signs in to the plan account when needed with the codex-plan secrets, read through the kit
  as its own identity, and approves the code following the L6 procedure in signin/;
- replies once {state: approved|person_needed|failed, message}.

Never: print or log a device code or credential (logs carry request_id and an 8-hex sha256
prefix of the code); solve or evade a bot, device, phone or identity check (any such page ends
the run as person_needed); add stealth tooling to the browser; keep any automation attached to the browser
a person uses for a Cloudflare check (see Approver.hand_off).
"""
import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shlex
import sys
import time

from csl_bridge_store import BridgeError

CODE = re.compile(r'^[A-Z0-9]{4}-[A-Z0-9]{5}$')
# request_id comes from the requester, attempt_id from csl-secrets (one per forward); both reach logs and file names.
IDENT, ATTEMPT = re.compile(r'^[A-Za-z0-9-]{1,64}$'), re.compile(r'^[0-9a-f]{32}$')
SUBJECT, QUEUE = 'approve.codex', 'codex-approver'
REPLY_WITHIN, MAX_STEPS, PAGE_SETTLE = 280, 24, 15
REREADS, REREAD_SECONDS = 3, 3
# Cloudflare checks: handed to a person in a plain, unautomated Chromium (viewed over an SSH tunnel); never automated.
PERSON_KINDS, PERSON_POLL = ('security_wait', 'captcha'), 5
# A plain browser gone this soon after the notice did not start for the person (no one finishes a check this fast).
PLAIN_MIN_UP = 15
# Why a plain browser failed to start, from its stderr: only these fixed reasons are logged, never the raw text.
PLAIN_FAILURES = (('No usable sandbox', 'no_usable_sandbox'), ('Missing X server', 'no_display'),
                  ('cannot open display', 'no_display'), ('ProcessSingleton', 'profile_in_use'),
                  ('error while loading shared libraries', 'missing_library'))
# Before the person notice: how long to wait for the view tunnel (--view-check) once the person flag is up.
VIEW_CHECK_WAIT, VIEW_CHECK_EVERY = 30, 3
PROCEDURE = Path(__file__).resolve().parent / 'signin' / 'openai-codex-device.json'


def code_tag(code):
    return sha256(code.encode('ascii')).hexdigest()[:8]


def load_procedure(path=PROCEDURE):
    procedure = json.loads(Path(path).read_text(encoding='utf-8'))
    if (procedure.get('procedure') != 'codex-device-approval' or not isinstance(procedure.get('pages'), list)
            or not procedure.get('allowed_hosts')):
        raise BridgeError('Invalid sign-in procedure file')
    return procedure


def allowed(procedure, url, key='allowed_hosts'):
    """True only for https on an exact allowed host: nothing is typed or clicked anywhere else."""
    from urllib.parse import urlsplit

    try:
        parts = urlsplit(url or '')
    except ValueError:
        return False
    hosts = procedure.get(key) or procedure['allowed_hosts']
    return parts.scheme == 'https' and parts.hostname in hosts and not parts.username


def secret_specs(rule):
    """The rule's [provider, step] choices, in order; a legacy 'step' means the openai secret."""
    if rule.get('secret_any'):
        return [tuple(spec) for spec in rule['secret_any']]
    return [('openai', rule['step'])] if rule.get('step') else []


def classify(procedure, url, text, present):
    """The first matching page rule, or None. text is the page's visible text; present(selector) -> bool."""
    url, text = (url or '').lower(), (text or '').lower()
    for page in procedure['pages']:
        checks = []
        if page.get('url_any'):
            checks.append(any(part.lower() in url for part in page['url_any']))
        if page.get('text_any'):
            checks.append(any(part.lower() in text for part in page['text_any']))
        if page.get('text_all'):
            checks.append(all(part.lower() in text for part in page['text_all']))
        if page.get('selector_any'):
            checks.append(any(present(selector) for selector in page['selector_any']))
        if not checks:
            continue
        # Challenge and done pages match on any signal; action pages need all their signals.
        if (any(checks) if page.get('outcome') else all(checks)):
            return page
    return None


class PlanSecrets:
    """The approver's codex-plan secrets, fetched through the kit as its own identity, one at a time."""

    def __init__(self, nats_config, name):
        import types

        self.args = types.SimpleNamespace(nats_config=nats_config, source=name, owner_creds=None)

    def rows(self):
        import csl_secrets_kit as kit

        reply = kit.Session(self.args).request({'op': 'list'})
        rows = reply.get('secrets') if isinstance(reply, dict) else None
        return [row for row in rows or [] if isinstance(row, dict)]

    def by_step(self, provider, step):
        matches = [row for row in self.rows() if row.get('provider') == provider and row.get('step') == step]
        if len(matches) != 1:
            raise BridgeError(f'Expected one {provider} {step} secret for the approver, found {len(matches)}')
        return matches[0]

    def has(self, provider, step):
        """Whether a secret exists for provider and step (dev accounts may have no 2FA, so no totp row)."""
        return any(row.get('provider') == provider and row.get('step') == step for row in self.rows())

    def account(self):
        for provider in ('openai', 'google'):
            if self.has(provider, 'password'):
                account = self.by_step(provider, 'password').get('account')
                if isinstance(account, str) and '@' in account:
                    return account
        raise BridgeError('The plan password secret has no account tag')

    def notice(self, notice):
        """login.codex.notice on the approver's own ctl.secrets; csl-secrets relays it to the request's target."""
        import csl_secrets_kit as kit

        return kit.Session(self.args).request({'op': 'login.codex.notice', **notice})

    def value(self, provider, step):
        """bytearray value for provider and step (password: get; totp: code); the caller wipes it."""
        import csl_secrets_kit as kit

        row = self.by_step(provider, step)
        opened, _ = kit.fetch(kit.Session(self.args), 'code' if step == 'totp' else 'get', row['name'])
        if opened is None:
            raise BridgeError(f'Unexpected pending reply for the {step} secret')
        return opened[1]


class Approver:
    """Drives one approval at a time through a Browser (see PlaywrightBrowser) and the L6 procedure."""

    def __init__(self, browser, secrets, procedure, *, log=None, evidence=None, clock=time.monotonic,
                 person_wait=0, notify=None, person_flag=None, sleep=asyncio.sleep, view_check=None):
        self.browser, self.secrets, self.procedure = browser, secrets, procedure
        self.person_wait, self.notify, self.person_flag = person_wait, notify, person_flag
        self.sleep, self.view_check = sleep, view_check
        self.log = log or (lambda record: print(json.dumps(record, sort_keys=True), file=sys.stderr, flush=True))
        self.evidence, self.clock = evidence, clock
        self.lock, self.attempt_id = asyncio.Lock(), None
        # Pages where a password or code is typed: never screenshotted.
        self.secret_kinds = {page['kind'] for page in procedure['pages']
                             if page.get('action') in ('fill_secret', 'fill_code')}

    async def handle(self, request):
        started = self.clock()
        target, code, request_id, attempt_id = (request.get(key) if isinstance(request, dict) else None
                                                for key in ('target', 'code', 'request_id', 'attempt_id'))
        if not (isinstance(attempt_id, str) and ATTEMPT.fullmatch(attempt_id)):
            attempt_id = None  # never echo an unchecked value
        if not (isinstance(request_id, str) and IDENT.fullmatch(request_id)):
            request_id = None
        if not (isinstance(code, str) and CODE.fullmatch(code) and request_id and isinstance(target, str)
                and attempt_id):
            return self.finish(request_id, target, None, 'failed', 'bad request', 'validate', attempt_id)
        async with self.lock:
            self.attempt_id = attempt_id
            if self.clock() - started > REPLY_WITHIN - 60:
                return self.finish(request_id, target, code, 'failed', 'approver busy, try again', 'queue',
                                   attempt_id)
            try:
                state, kind = await self.run(code, request_id, started)
            except Exception as error:
                # Never let an exception text (which could hold page content) reach the target.
                return self.finish(request_id, target, code, 'failed', 'approver error', type(error).__name__,
                                   attempt_id)
        messages = {'approved': 'approved',
                    'person_needed': f'OpenAI asked for a person check ({kind})'}
        if kind.endswith('_unanswered'):
            messages['person_needed'] = f'the person check was not completed in time ({kind[:-11]})'
        elif kind.endswith('_browser_failed'):
            messages['failed'] = f"the person's browser did not start ({kind[:-15]})"
        elif kind.endswith('_handed_off'):
            messages['person_needed'] = (f'a person took over in a plain browser ({kind[:-11]}); '
                                         'codex finishes if they approved the code')
        return self.finish(request_id, target, code, state, messages.get(state, f'stopped at {kind}'), kind,
                           attempt_id)

    async def run(self, code, request_id, started):
        page = await self.browser.open(self.procedure['start_url'])
        try:
            seen, rereads, coded, graced = [], 0, set(), set()
            for _ in range(MAX_STEPS):
                if self.clock() - started > REPLY_WITHIN:
                    return 'failed', 'timeout'
                rule = classify(self.procedure, await page.url(), await page.text(), page.present_now)
                if rule is None and rereads < REREADS:
                    # Possibly not rendered yet (a bot-check page fills in after load): look again before failing.
                    rereads += 1
                    await page.pause(REREAD_SECONDS)
                    continue
                kind = rule['kind'] if rule else 'unknown_page'
                seen.append(kind)
                if rule and rule.get('outcome') == 'approved' and not allowed(self.procedure, await page.url(),
                                                                              'approved_hosts'):
                    # A done page on a foreign host is not a success.
                    await self.keep_evidence(page, request_id, 'foreign_host')
                    return 'failed', 'foreign_host'
                if rule is None or rule.get('outcome'):
                    if rule is None or rule['outcome'] != 'approved':
                        await self.keep_evidence(page, request_id, kind)
                    if kind in PERSON_KINDS and self.person_wait:
                        # The hand-off closes this page and ends the run.
                        return await self.person_page(page, code, request_id, kind)
                    return (rule['outcome'] if rule else 'failed'), kind
                if not allowed(self.procedure, await page.url()):
                    await self.keep_evidence(page, request_id, 'foreign_host')
                    return 'failed', 'foreign_host'
                if rule.get('action') == 'wait':
                    # Passive only: a check that clears by itself. Never clicked or solved; if it stays, a person decides.
                    if seen.count(kind) > rule.get('max_waits', 6):
                        await self.keep_evidence(page, request_id, kind)
                        if self.person_wait:
                            # The hand-off closes this page and ends the run.
                            return await self.person_page(page, code, request_id, kind)
                        return 'person_needed', kind
                    await page.pause(rule.get('wait_seconds', 5))
                    continue
                if seen.count(kind) > 2:
                    await self.keep_evidence(page, request_id, kind)
                    return 'failed', f'{kind}_repeated'
                if kind in coded:
                    # One value per page (password or code): the same page back means it was rejected (one short
                    # re-read). Never typed twice: repeated wrong passwords lead to lockouts.
                    if kind not in graced:
                        graced.add(kind)
                        seen.pop()
                        await page.pause(REREAD_SECONDS)
                        continue
                    await self.keep_evidence(page, request_id, kind)
                    return 'person_needed', f'{kind}_rejected'
                spec = None
                for choice in secret_specs(rule):
                    if await asyncio.to_thread(self.secrets.has, *choice):
                        spec = choice
                        break
                if secret_specs(rule) and spec is None:
                    # No stored secret for this page (e.g. 2FA on an account without a totp row): a person decides.
                    return 'person_needed', f'{kind}_no_secret'
                if spec:
                    # Which tagged secret went into which page (never the value): shows the right tag on first runs.
                    self.log({'event': 'codex_fill', 'request_id': request_id, 'page': kind,
                              'secret': f'{spec[0]}:{spec[1]}'})
                await self.act(page, rule, code, spec)
                if rule['action'] in ('fill_code', 'fill_secret'):
                    coded.add(kind)
                await page.settle(PAGE_SETTLE)
            return 'failed', 'too_many_steps'
        finally:
            if page is not None:
                try:
                    await page.close()
                except Exception:
                    pass  # already closed by a hand-off

    async def person_page(self, page, code, request_id, kind):
        """A Cloudflare check: the person finishes the sign-in in a plain browser; returns the reply (state, kind).

        The approver never goes on in its own browser after a person's check: that would carry a person-earned
        clearance into an automated browser. One hand-off and one notice per request, within person_wait.
        """
        outcome = await self.hand_off(page, code, request_id, kind)
        if outcome == 'browser_failed':
            return 'failed', f'{kind}_browser_failed'
        return 'person_needed', f'{kind}_handed_off' if outcome == 'closed' else f'{kind}_unanswered'

    async def hand_off(self, page, code, request_id, kind):
        """Close the automated browser, open a plain one for the person, and watch it only from outside.

        Nothing attached to the plain browser: no Playwright, no debugging pipe, no automation flags, and its own
        profile. It also shows the device code in a tab, on the approver's display only (the code is in no notice
        or log). Done when the person closes it ('closed'), when it exits within PLAIN_MIN_UP ('browser_failed': it
        did not start, so no person had it), or at the end of person_wait ('timeout'). The automated
        browser is back afterwards in every case, for later requests. While the person works, the person flag file
        exists (a systemd path unit opens the view tunnel on it).
        """
        from urllib.parse import urlsplit

        url = await page.url()
        if not allowed(self.procedure, url):
            url = self.procedure['start_url']
        deadline = self.clock() + self.person_wait
        await page.close()
        await self.browser.detach()
        plain, outcome, failure = None, 'timeout', None
        self.flag(True)
        try:
            plain = await asyncio.to_thread(self.browser.plain, url, code)
            self.log({'event': 'codex_handoff', 'request_id': request_id, 'page': kind,
                      'host': urlsplit(url).hostname})
            # A browser dead before the notice never reached a person: a failed start, no notice, no long wait.
            if not plain.running() or not await self.wait_for_view(request_id, plain) or not plain.running():
                outcome, failure = 'browser_failed', plain.failure()
            else:
                await self.send_notice(request_id, kind)
                noticed = self.clock()
                while self.clock() < deadline:
                    await self.sleep(PERSON_POLL)
                    if not plain.running():
                        if self.clock() - noticed < PLAIN_MIN_UP:
                            outcome, failure = 'browser_failed', plain.failure()
                        else:
                            outcome = 'closed'
                        break
        finally:
            try:
                if plain is not None:
                    await asyncio.to_thread(plain.stop)
            finally:
                self.flag(False)
                await self.browser.attach()
        record = {'event': 'codex_handoff_end', 'request_id': request_id, 'page': kind, 'outcome': outcome}
        if failure:
            record.update(failure)
        self.log(record)
        return outcome

    async def wait_for_view(self, request_id, plain):
        """Before the notice: wait (bounded) until the view tunnel is held, per --view-check; the result is logged.

        False only when the plain browser died meanwhile (checked on every poll). A view that never comes up still
        gets the notice (the person may reach it); the failed check is in the journal instead of a silent dead link.
        """
        if not self.view_check:
            return True
        started, ready, alive = self.clock(), False, True
        while True:
            ready = await asyncio.to_thread(self.view_check)
            alive = plain.running()
            if ready or not alive or self.clock() - started >= VIEW_CHECK_WAIT:
                break
            await self.sleep(VIEW_CHECK_EVERY)
        self.log({'event': 'codex_view_check', 'request_id': request_id, 'ready': ready, 'browser_alive': alive,
                  'seconds': round(self.clock() - started)})
        return alive

    def flag(self, waiting):
        """Create or remove the person flag file; a failure is logged, never fatal."""
        if not self.person_flag:
            return
        try:
            if waiting:
                Path(self.person_flag).write_text(f'{self.attempt_id}\n', encoding='ascii')
            else:
                Path(self.person_flag).unlink(missing_ok=True)
        except OSError as error:
            self.log({'event': 'codex_person_flag', 'waiting': waiting, 'error': type(error).__name__})

    async def send_notice(self, request_id, kind):
        """One notice through csl-secrets, which relays it to the requester's inbox; the outcome is logged."""
        self.log({'event': 'codex_person_check', 'request_id': request_id, 'page': kind,
                  'wait_seconds': self.person_wait})
        if not self.notify:
            return
        notice = {'request_id': request_id, 'attempt_id': self.attempt_id, 'page': kind,
                  'wait_seconds': self.person_wait}
        try:
            notice['account'] = await asyncio.to_thread(self.secrets.account)
        except Exception:
            pass  # the notice still goes out without the account
        try:
            await asyncio.to_thread(self.notify, notice)
            self.log({'event': 'codex_person_notice', 'request_id': request_id, 'delivered': True})
        except Exception as error:
            self.log({'event': 'codex_person_notice', 'request_id': request_id, 'delivered': False,
                      'error': getattr(error, 'code', None) or type(error).__name__})

    async def act(self, page, rule, code, spec=None):
        selector = next((s for s in rule.get('selector_any', []) if page.present_now(s)), None)
        action = rule['action']
        if action == 'click':
            await page.click_text(rule['submit_text'])
            return
        if action == 'click_account':
            await page.click_account(await asyncio.to_thread(self.secrets.account))
            return
        if selector is None:
            raise BridgeError(f'No input on {rule["kind"]}')
        if action == 'fill_device_code':
            await page.fill(selector, bytearray(code.encode('ascii')))
        elif action == 'fill_account':
            await page.fill(selector, bytearray((await asyncio.to_thread(self.secrets.account)).encode('utf-8')))
        elif action in ('fill_secret', 'fill_code'):
            value = await asyncio.to_thread(self.secrets.value, *spec)
            try:
                await page.fill(selector, value)
            finally:
                for index in range(len(value)):
                    value[index] = 0
        await page.click_text(rule['submit_text'])

    async def keep_evidence(self, page, request_id, kind):
        # Never screenshot the pages where the password or code is typed.
        if self.evidence and kind.removesuffix('_rejected') not in self.secret_kinds:
            try:
                await page.screenshot(Path(self.evidence) / f'{self.attempt_id}-{kind}.png')
            except Exception:
                pass

    def finish(self, request_id, target, code, state, message, kind, attempt_id=None):
        self.log({'event': 'codex_approval', 'request_id': request_id, 'attempt_id': attempt_id, 'target': target,
                  'code_sha8': code_tag(code) if code else None, 'state': state, 'page': kind,
                  'procedure': self.procedure.get('version')})
        reply = {'state': state, 'message': message}
        if attempt_id:
            reply['attempt_id'] = attempt_id
        return reply


class PlaywrightPage:
    """One page; selector presence is refreshed with each text read so classify() stays synchronous."""

    def __init__(self, page, selectors):
        self.page, self.selectors, self.present_cache = page, selectors, {}

    async def url(self):
        return self.page.url

    async def text(self):
        body = (await self.page.title()) + '\n' + await self.page.locator('body').inner_text(timeout=5000)
        self.present_cache = {selector: await self.page.locator(selector).first.is_visible()
                              for selector in self.selectors}
        return body

    def present_now(self, selector):
        return self.present_cache.get(selector, False)

    async def fill(self, selector, value):
        try:
            await self.page.locator(selector).first.fill(bytes(value).decode('utf-8'))
        finally:
            for index in range(len(value)):
                value[index] = 0

    async def click_text(self, labels):
        for label in labels:
            button = self.page.get_by_role('button', name=re.compile(rf'^\s*{re.escape(label)}\s*$', re.I))
            if await button.count():
                await button.first.click()
                return
        raise BridgeError('No matching button')

    async def click_account(self, email):
        """Pick the configured account in Google's chooser (exact match only)."""
        quoted = json.dumps(email)
        entry = self.page.locator(f'[data-identifier={quoted}], [data-email={quoted}]')
        if not await entry.count():
            entry = self.page.get_by_text(email, exact=True)
        if not await entry.count():
            raise BridgeError('The configured account is not in the chooser')
        await entry.first.click()

    async def pause(self, seconds):
        await self.page.wait_for_timeout(seconds * 1000)

    async def settle(self, seconds):
        try:
            await self.page.wait_for_load_state('networkidle', timeout=seconds * 1000)
        except Exception:
            pass

    async def screenshot(self, path):
        await self.page.screenshot(path=str(path))
        os.chmod(path, 0o600)

    async def close(self):
        await self.page.close()


class PlainChromium:
    """A plain Chromium for a person: no automation flags, no debugging pipe, nothing attached to it.

    Opens the check's page and a local tab showing the device code (a 0600 file, created exclusively in a fresh
    0700 directory inside the person profile, both removed on stop: the code never goes on the command line, into
    a notice or a log). The approver only watches it from
    outside: is the process running.
    """

    def __init__(self, executable, profile, url, code):
        import html
        import subprocess
        import tempfile

        # mkdtemp: a new, unpredictable 0700 directory; O_EXCL | O_NOFOLLOW: never an existing file or a symlink.
        self.code_dir = Path(os.path.abspath(tempfile.mkdtemp(prefix='codex-code-', dir=profile)))
        self.code_page, self.errors = self.code_dir / 'device-code.html', self.code_dir / 'chromium-stderr.log'
        try:
            descriptor = os.open(self.code_page, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(descriptor, 'w', encoding='utf-8') as handle:
                shown = html.escape(code)
                handle.write('<!DOCTYPE html><title>Codex device code</title>'
                             f'<p style="font: 48px monospace">{shown}</p>'
                             '<p>Enter this code on the OpenAI tab, approve, then close this browser.</p>')
            # Chromium's own messages go to a 0600 file (never a pipe it could fill), read only if it fails to start.
            errors = os.open(self.errors, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            try:
                self.process = subprocess.Popen(
                    [executable, f'--user-data-dir={profile}', '--no-first-run', '--no-default-browser-check',
                     self.code_page.as_uri(), url],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=errors, start_new_session=True)
            finally:
                os.close(errors)
        except BaseException:
            self.remove_code()
            raise

    def remove_code(self):
        self.code_page.unlink(missing_ok=True)
        self.errors.unlink(missing_ok=True)
        try:
            self.code_dir.rmdir()
        except OSError:
            pass

    def running(self):
        return self.process.poll() is None

    def failure(self):
        """Why it did not start: exit code or signal and one fixed reason (PLAIN_FAILURES); never Chromium's text."""
        try:
            with open(self.errors, 'rb') as handle:
                text = handle.read(256 * 1024).decode('utf-8', errors='replace')
        except OSError:
            text = ''
        reason = next((name for marker, name in PLAIN_FAILURES if marker in text), 'other')
        status = self.process.poll()
        result = {'reason': reason, 'exit': status if status is None or status >= 0 else None}
        if status is not None and status < 0:
            result['signal'] = -status
        return result

    def stop(self):
        """SIGTERM first, so Chromium writes its profile and unlocks it; kill only if it hangs. The code page goes."""
        import subprocess

        try:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
        finally:
            self.remove_code()


def distinct_profiles(profile, person_profile):
    """Refuse a person profile that is, aliases, contains or sits in the automated profile.

    Compares resolved paths and, for directories that exist, device and inode (a bind mount or hard alias), so a
    person-earned clearance or sign-in can never reach the automated browser.
    """
    automated, person = Path(os.path.realpath(profile)), Path(os.path.realpath(person_profile))
    same = automated == person or automated in person.parents or person in automated.parents
    if not same and automated.exists() and person.exists():
        first, second = automated.stat(), person.stat()
        same = (first.st_dev, first.st_ino) == (second.st_dev, second.st_ino)
    if same:
        raise BridgeError('--person-profile must be a separate directory from --profile')


class PlaywrightBrowser:
    """The plan account's persistent Chromium profile; plain Chromium, no stealth tooling."""

    def __init__(self, profile, executable=None, headless=True, selectors=(), person_profile=None):
        self.profile, self.executable, self.headless, self.selectors = profile, executable, headless, selectors
        # The person's plain browser always gets its own profile: whatever the person earns there (a Cloudflare
        # clearance, a sign-in) never reaches the automated browser.
        # Absolute (not resolved: distinct_profiles must still see a symlink for what it is).
        self.profile = Path(os.path.abspath(profile))
        self.person_profile = Path(os.path.abspath(person_profile or f'{profile}-person'))
        distinct_profiles(self.profile, self.person_profile)
        self.playwright = self.context = None

    async def start(self):
        from playwright.async_api import async_playwright

        self.playwright = await async_playwright().start()
        self.executable = self.executable or self.playwright.chromium.executable_path
        await self.attach()

    async def attach(self):
        if self.context is None:
            distinct_profiles(self.profile, self.person_profile)
            self.context = await self.playwright.chromium.launch_persistent_context(
                str(self.profile), headless=self.headless, executable_path=self.executable)

    async def detach(self):
        """Close the automated browser entirely: no Playwright process holds the profile or a debugging pipe."""
        if self.context is not None:
            context, self.context = self.context, None
            await context.close()

    def plain(self, url, code):
        Path(self.person_profile).mkdir(mode=0o700, parents=True, exist_ok=True)
        distinct_profiles(self.profile, self.person_profile)
        return PlainChromium(self.executable, self.person_profile, url, code)

    async def open(self, url):
        await self.attach()
        page = PlaywrightPage(await self.context.new_page(), self.selectors)
        await page.page.goto(url, wait_until='domcontentloaded', timeout=30000)
        return page

    async def stop(self):
        await self.detach()
        await self.playwright.stop()


def command_check(argv, timeout=10):
    """A view check from --view-check: True when the command exits 0 within timeout (no shell, output dropped)."""
    import subprocess

    def check():
        try:
            return subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=timeout).returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            return False
    return check


def all_selectors(procedure):
    return sorted({selector for page in procedure['pages'] for selector in page.get('selector_any', [])})


async def serve(args):
    from csl_nats import Client, agent_name, close_best_effort, config, private_file
    from csl_secrets_kit import runtime_entries

    procedure = load_procedure(args.procedure or PROCEDURE)
    name = agent_name(args.name, registration=True)
    credentials = runtime_entries(args.nats_config).get(name)
    if credentials is None:
        raise BridgeError(f'{args.nats_config} needs an entry {name}: {{cli: none, credentials}}')
    settings = config(args.nats_config, load_agents=False)
    settings['agents'][name] = {'credentials': private_file(credentials)}
    if args.person_wait and not args.headed:
        raise BridgeError('--person-wait needs --headed (a screen the person can view)')
    if args.headed and not os.environ.get('DISPLAY'):
        raise BridgeError('--headed needs a display: run under Xvfb with DISPLAY set')
    browser = PlaywrightBrowser(args.profile, args.chromium, headless=not args.headed,
                                selectors=all_selectors(procedure), person_profile=args.person_profile)
    await browser.start()
    client = await Client.connect(settings, name, server=settings['servers'][0])
    secrets = PlanSecrets(args.nats_config, name)
    approver = Approver(browser, secrets, procedure, evidence=args.evidence,
                        person_wait=args.person_wait, notify=secrets.notice, person_flag=args.person_flag,
                        view_check=command_check(shlex.split(args.view_check)) if args.view_check else None)
    approver.flag(False)  # a flag left by a crash must not hold the view tunnel open

    async def on_request(message):
        try:
            request = json.loads(message.data)
        except ValueError:
            request = None
        result = await approver.handle(request)
        await message.respond(json.dumps(result).encode('utf-8'))

    subject = f"csl.{settings['tenant']}.{SUBJECT}"
    await client.connection.subscribe(subject, queue=QUEUE, cb=on_request)
    print(json.dumps({'event': 'codex_approver_ready', 'subject': subject,
                      'procedure': procedure['version']}), file=sys.stderr, flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await close_best_effort(client.connection)
        await browser.stop()


def execute(args):
    try:
        asyncio.run(serve(args))
    except KeyboardInterrupt:
        return 0
    except (BridgeError, OSError, ValueError) as error:
        print(f'codex approver: {error}', file=sys.stderr)
        raise SystemExit(1)
    except Exception as error:
        print(f'codex approver: failed ({type(error).__name__})', file=sys.stderr)
        raise SystemExit(1)


def add_commands(actions):
    approver = actions.add_parser('approver', help='Run the Codex device-code approver (approver VM only).')
    approver.add_argument('name', metavar='IDENTITY', help='The approver identity, e.g. codex-approver.')
    approver.add_argument('--nats-config', type=Path, required=True)
    approver.add_argument('--profile', type=Path, required=True, help='The plan account browser profile dir (0700).')
    approver.add_argument('--evidence', type=Path, help='Where challenge-page screenshots go (0600).')
    approver.add_argument('--chromium', help='Chromium executable; default: Playwright\'s.')
    approver.add_argument('--procedure', type=Path, help='L6 procedure file; default: signin/openai-codex-device.json.')
    approver.add_argument('--headed', action='store_true', help='Headful Chromium (under Xvfb on the VM).')
    approver.add_argument('--person-wait', type=int, default=0, metavar='SECONDS',
                          help='On a Cloudflare check, close the automated browser and open a plain Chromium for a '
                               'person this long (one notice via csl-secrets to the requester); 0: answer person_needed.')
    approver.add_argument('--person-flag', type=Path, metavar='PATH',
                          help='File that exists only while a person check waits (e.g. /run/csl-codex-approver/'
                               'person-wait, for a systemd path unit).')
    approver.add_argument('--view-check', metavar='COMMAND',
                          help='Run after the person flag is up (no shell; split like a shell line): exit 0 once the '
                               'view tunnel is held. Polled up to 30 s before the notice; the result is logged.')
    approver.add_argument('--person-profile', type=Path, metavar='DIR',
                          help="The person's plain-browser profile, never --profile; default: <profile>-person.")
    approver.set_defaults(func=execute)
