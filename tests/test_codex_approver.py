"""Codex approver: L6 procedure classification and the approval flow with a scripted fake browser."""
import asyncio
import os
from pathlib import Path
import unittest
import unittest.mock

import csl_codex_approver as approver

PROCEDURE = approver.load_procedure()
CANARY_PASSWORD = 'CANARY-plan-password-5e1'
CODE = 'AB12-CD345'


class FakePage:
    """Pages: list of (url, text, selectors present); each fill+click moves to the next page."""

    def __init__(self, pages, log, clock=None):
        self.pages, self.index, self.log, self.clock = pages, 0, log, clock

    async def url(self):
        return self.pages[self.index][0]

    async def text(self):
        return self.pages[self.index][1]

    def present_now(self, selector):
        return selector in self.pages[self.index][2]

    async def fill(self, selector, value):
        self.log.append(('fill', self.pages[self.index][0], bytes(value).decode()))
        for index in range(len(value)):
            value[index] = 0

    async def click_account(self, email):
        self.log.append(('click_account', email))
        self.index = min(self.index + 1, len(self.pages) - 1)

    async def click_text(self, labels):
        self.log.append(('click', labels[0]))
        self.index = min(self.index + 1, len(self.pages) - 1)

    async def settle(self, seconds):
        pass

    async def pause(self, seconds):
        self.log.append(('pause', seconds))
        if self.clock:
            self.clock.now += seconds
        self.index = min(self.index + 1, len(self.pages) - 1)

    async def screenshot(self, path):
        self.log.append(('screenshot', str(path)))

    async def close(self):
        self.log.append(('close',))


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class FakePlain:
    """The person's plain browser: the person closes it after a number of polls (None: never)."""

    def __init__(self, browser, closes_at):
        self.browser, self.closes_at, self.stopped = browser, closes_at, False

    def running(self):
        return not self.stopped and (self.closes_at is None or self.browser.polls < self.closes_at)

    def stop(self):
        self.stopped = True
        self.browser.log.append(('plain_stop',))

    def failure(self):
        return {'reason': 'no_usable_sandbox', 'exit': 1}


class FakeBrowser:
    """pages: what the automated browser shows; closes_at: polls until the person closes the plain browser."""

    def __init__(self, pages, clock=None, closes_at=None):
        self.pages, self.log, self.clock, self.closes_at, self.polls = pages, [], clock, closes_at, 0

    async def open(self, url):
        self.log.append(('open', url))
        return FakePage(self.pages, self.log, self.clock)

    async def detach(self):
        self.log.append(('detach',))

    async def attach(self):
        self.log.append(('attach',))

    def plain(self, url, code):
        self.log.append(('plain', url, code == CODE))
        return FakePlain(self, self.closes_at)

    async def sleep(self, seconds):
        self.polls += 1
        if self.clock:
            self.clock.now += seconds


class FakeSecrets:
    def __init__(self, steps=('password', 'totp')):
        # 'password' means ('openai', 'password'); pairs name other providers.
        self.asked = []
        self.steps = {step if isinstance(step, tuple) else ('openai', step) for step in steps}

    def has(self, provider, step):
        return (provider, step) in self.steps

    def account(self):
        return 'plan@example.test'

    def value(self, provider, step):
        # The real PlanSecrets runs a fresh event loop (run_cli -> asyncio.run): that fails on the approver's loop.
        asyncio.run(asyncio.sleep(0))
        self.asked.append(step if provider == 'openai' else f'{provider}:{step}')
        return bytearray((CANARY_PASSWORD if step == 'password' else '123456').encode())


DEVICE = ('https://auth.openai.com/codex/device', 'Enter the code shown in your terminal', {"input[name='code']"})
EMAIL = ('https://auth.openai.com/log-in', 'Welcome back', {"input[type='email']"})
PASSWORD = ('https://auth.openai.com/log-in/password', 'Enter your password', {"input[type='password']"})
TOTP = ('https://auth.openai.com/mfa', 'Enter the code from your authenticator app', {"input[inputmode='numeric']"})
CONSENT = ('https://auth.openai.com/codex/device/consent', 'Allow Codex CLI to access your account?', set())
CF_WAIT = ('https://auth.openai.com/codex/device', 'Performing security verification\nVerifying you are human. '
           'This may take a few seconds.', set())
CF_PAGE = ('https://auth.openai.com/codex/device', 'This website uses a security service to protect against malicious '
           'bots. This page is displayed while the website verifies you are not a bot.\nPerformance and Security by '
           'Cloudflare', set())
G_ID = ('https://accounts.google.com/v3/signin/identifier?continue=x', 'Sign in with Google\nto continue to OpenAI\n'
        'Email or phone', {"input[type='email']"})
G_PWD = ('https://accounts.google.com/v3/signin/challenge/pwd', 'Welcome\nEnter your password', {"input[type='password']"})
G_TOTP = ('https://accounts.google.com/v3/signin/challenge/totp', '2-Step Verification\nGet a verification code from '
          'the Google Authenticator app', {"input[name='totpPin']"})
G_CHOOSER = ('https://accounts.google.com/v3/signin/accountchooser', 'Choose an account\nto continue to OpenAI', set())
G_CONSENT = ('https://accounts.google.com/signin/oauth/id', "You're signing back in to OpenAI", set())
G_PHONE = ('https://accounts.google.com/v3/signin/challenge/dp', "Verify it's you\nCheck your phone", set())
OPENAI_EMAIL = ('https://auth.openai.com/log-in', 'Welcome back', {"input[type='email']"})
DONE = ('https://auth.openai.com/codex/device/done', "You're all set. Return to your terminal.", set())


ATTEMPT = '0123456789abcdef0123456789abcdef'
DEFAULT = {'target': 'cx-one', 'code': CODE, 'request_id': 'r-1', 'attempt_id': ATTEMPT}


def run(pages, request=DEFAULT, evidence='/ev', steps=('password', 'totp')):
    browser, secrets, records = FakeBrowser(pages), FakeSecrets(steps), []
    subject = approver.Approver(browser, secrets, PROCEDURE, log=records.append, evidence=evidence)
    result = asyncio.run(subject.handle(request))
    return result, browser.log, secrets.asked, records


class ApproverTests(unittest.TestCase):
    def test_full_sign_in_then_approve(self):
        result, log, asked, records = run([EMAIL, PASSWORD, TOTP, DEVICE, CONSENT, DONE])
        self.assertEqual(result, {'state': 'approved', 'message': 'approved', 'attempt_id': ATTEMPT})
        fills = [entry for entry in log if entry[0] == 'fill']
        self.assertEqual([entry[2] for entry in fills], ['plan@example.test', CANARY_PASSWORD, '123456', CODE])
        self.assertEqual(asked, ['password', 'totp'])
        self.assertEqual(log[-1], ('close',))
        self.assertEqual(records[-1]['code_sha8'], approver.code_tag(CODE))
        self.assertNotIn(CODE, str(records) + str(result))
        self.assertNotIn(CANARY_PASSWORD, str(records) + str(result))

    def test_signed_in_profile_goes_straight_to_device(self):
        result, _, asked, _ = run([DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        self.assertEqual(asked, [])

    def test_challenges_are_person_needed_never_acted_on(self):
        for page, kind in ((('https://challenges.cloudflare.com/x', 'Verify you are human', set()), 'captcha'),
                           (('https://auth.openai.com/phone', 'Verify your phone number', {"input[name='code']"}),
                            'phone_check'),
                           (('https://auth.openai.com/x', 'We detected unusual activity', set()), 'identity_check'),
                           (('https://auth.openai.com/email', 'Check your inbox for a code', set()), 'email_code')):
            result, log, asked, _ = run([EMAIL, page])
            self.assertEqual(result['state'], 'person_needed', kind)
            self.assertIn(kind, result['message'])
            self.assertEqual([e[0] for e in log if e[0] == 'fill'], ['fill'])  # only the email before it
            self.assertIn(('screenshot', f'/ev/{ATTEMPT}-{kind}.png'), log)
            self.assertEqual(asked, [])

    def test_password_only_account(self):
        result, _, asked, _ = run([EMAIL, PASSWORD, DEVICE, CONSENT, DONE], steps=('password',))
        self.assertEqual(result['state'], 'approved')
        self.assertEqual(asked, ['password'])

    def test_totp_page_without_totp_secret_is_person_needed(self):
        result, log, asked, _ = run([EMAIL, PASSWORD, TOTP, DONE], steps=('password',))
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('login_totp_no_secret', result['message'])
        self.assertEqual(asked, ['password'])
        self.assertFalse(any(entry[0] == 'screenshot' for entry in log))

    def test_security_wait_that_clears_is_only_waited_on(self):
        result, log, _, _ = run([CF_WAIT, CF_WAIT, DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        self.assertEqual([e for e in log if e[0] == 'pause'], [('pause', 5), ('pause', 5)])
        self.assertEqual(log[1], ('pause', 5))  # nothing filled or clicked on the check page

    def test_security_wait_that_persists_is_person_needed(self):
        result, log, asked, _ = run([CF_WAIT] * 10)
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('security_wait', result['message'])
        self.assertEqual([e[0] for e in log if e[0] in ('fill', 'click')], [])
        self.assertEqual(len([e for e in log if e[0] == 'pause']), 6)
        self.assertIn(('screenshot', f'/ev/{ATTEMPT}-security_wait.png'), log)

    def test_check_with_checkbox_is_captcha_not_waited(self):
        page = ('https://auth.openai.com/codex/device', 'Verify you are human by completing the action below', set())
        result, log, _, _ = run([page])
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('captcha', result['message'])
        self.assertFalse(any(e[0] == 'pause' for e in log))

    def test_page_not_yet_rendered_is_read_again(self):
        blank = ('https://auth.openai.com/codex/device', '', set())
        result, log, _, _ = run([blank, CF_PAGE, DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        self.assertEqual([e for e in log if e[0] == 'pause'], [('pause', 3), ('pause', 5)])

    def test_cloudflare_text_without_spinner_is_waited_on(self):
        result, log, _, _ = run([CF_PAGE] * 10)
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('security_wait', result['message'])
        self.assertEqual([e[0] for e in log if e[0] in ('fill', 'click')], [])

    def test_unknown_page_fails_with_evidence(self):
        result, log, _, records = run([('https://auth.openai.com/new', 'Something new', set())])
        self.assertEqual(result, {'state': 'failed', 'message': 'stopped at unknown_page', 'attempt_id': ATTEMPT})
        self.assertEqual(records[0]['page'], 'unknown_page')
        self.assertTrue(any(entry[0] == 'screenshot' for entry in log))
        self.assertEqual(len([e for e in log if e[0] == 'pause']), approver.REREADS)

    def test_repeated_page_stops(self):
        result, _, _, _ = run([EMAIL, EMAIL, EMAIL, EMAIL])
        self.assertEqual(result['state'], 'failed')
        self.assertIn('login_email_repeated', result['message'])

    def test_attempt_id_is_required_and_checked(self):
        for request, echoed in (({**DEFAULT, 'attempt_id': None}, None),
                                ({**DEFAULT, 'attempt_id': 'ABC'}, None),
                                ({**DEFAULT, 'attempt_id': ATTEMPT, 'request_id': '../../etc/x'}, ATTEMPT)):
            result, log, _, records = run([DEVICE], request)
            self.assertEqual(result['message'], 'bad request')
            self.assertEqual(result.get('attempt_id'), echoed)
            self.assertEqual(log, [])
            self.assertIsNone(records[0]['request_id'] if request['request_id'] != 'r-1' else None)

    def test_bad_request_never_opens_browser(self):
        for request in ({'target': 'cx', 'code': 'abc', 'request_id': 'r'}, {'code': CODE}, None):
            result, log, _, _ = run([DEVICE], request)
            self.assertEqual(result, {'state': 'failed', 'message': 'bad request'})
            self.assertEqual(log, [])

    def test_exception_message_never_reaches_target(self):
        class Boom(FakeSecrets):
            def value(self, provider, step):
                raise RuntimeError('page text ' + CANARY_PASSWORD)
        subject = approver.Approver(FakeBrowser([PASSWORD]), Boom(), PROCEDURE, log=lambda record: None)
        result = asyncio.run(subject.handle({'target': 'cx', 'code': CODE, 'request_id': 'r', 'attempt_id': ATTEMPT}))
        self.assertEqual(result, {'state': 'failed', 'message': 'approver error', 'attempt_id': ATTEMPT})

    def test_foreign_host_gets_nothing_typed(self):
        fake = ('https://auth.openai.com.evil.test/log-in/password', 'Enter your password', {"input[type='password']"})
        for page in (fake, ('http://auth.openai.com/log-in/password', 'Enter your password', {"input[type='password']"}),
                     ('https://user@auth.openai.com/x', 'Enter your password', {"input[type='password']"})):
            result, log, asked, _ = run([page])
            self.assertEqual(result['state'], 'failed')  # foreign_host, or no rule matches the lookalike at all
            self.assertIn(result['message'], ('stopped at foreign_host', 'stopped at unknown_page'))
            self.assertEqual([e for e in log if e[0] in ('fill', 'click')], [])
            self.assertEqual(asked, [])

    def test_foreign_done_page_is_not_success(self):
        result, _, _, _ = run([DEVICE, ('https://evil.test/done', "You're all set. Return to your terminal.", set())])
        self.assertEqual(result, {'state': 'failed', 'message': 'stopped at foreign_host', 'attempt_id': ATTEMPT})

    def test_no_screenshot_of_password_or_code_pages(self):
        result, log, _, _ = run([PASSWORD, PASSWORD, PASSWORD, PASSWORD])
        self.assertIn('login_password_rejected', result['message'])
        self.assertFalse(any(entry[0] == 'screenshot' for entry in log))

    def test_procedure_file_is_valid(self):
        kinds = [page['kind'] for page in PROCEDURE['pages']]
        self.assertEqual(len(kinds), len(set(kinds)))
        for page in PROCEDURE['pages']:
            self.assertTrue(page.get('outcome') or page.get('action'), page['kind'])
            if page.get('action', '').startswith('fill'):
                self.assertTrue(page.get('selector_any'), page['kind'])



def run_person(pages, person_wait=600, notify=True, closes_at=None, person_flag=None):
    clock, notices = FakeClock(), []
    browser, records = FakeBrowser(pages, clock, closes_at), []

    def send(notice):
        notices.append(notice)
        return {'ok': True}
    subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=records.append, evidence='/ev', clock=clock,
                                person_wait=person_wait, notify=send if notify else None, sleep=browser.sleep,
                                person_flag=person_flag)
    result = asyncio.run(subject.handle(DEFAULT))
    return result, browser.log, notices, records


CHECKBOX = ('https://auth.openai.com/codex/device', 'Performing security verification\nVerify you are human', set())


class GoogleSignInTests(unittest.TestCase):
    def test_google_sign_in_then_device_approval(self):
        result, log, asked, _ = run([OPENAI_EMAIL, G_ID, G_PWD, G_TOTP, G_CONSENT, DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        fills = [(entry[1].split('/')[2], entry[2]) for entry in log if entry[0] == 'fill']
        self.assertEqual(fills, [('auth.openai.com', 'plan@example.test'), ('accounts.google.com', 'plan@example.test'),
                                 ('accounts.google.com', CANARY_PASSWORD), ('accounts.google.com', '123456'),
                                 ('auth.openai.com', CODE)])
        self.assertEqual(asked, ['password', 'totp'])  # the stored (openai-tagged) password and code are used
        self.assertFalse(any(entry[0] == 'screenshot' for entry in log))

    def test_google_secrets_preferred_when_stored(self):
        result, _, asked, _ = run([G_ID, G_PWD, G_TOTP, DEVICE, CONSENT, DONE],
                                  steps=('password', 'totp', ('google', 'password'), ('google', 'totp')))
        self.assertEqual(result['state'], 'approved')
        self.assertEqual(asked, ['google:password', 'google:totp'])

    def test_account_chooser_picks_the_configured_account(self):
        result, log, _, _ = run([G_CHOOSER, G_CONSENT, DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        self.assertIn(('click_account', 'plan@example.test'), log)

    def test_rejected_code_goes_to_the_person_once(self):
        result, log, asked, _ = run([G_PWD, G_TOTP, G_TOTP, G_TOTP, G_TOTP])
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('google_totp_rejected', result['message'])
        self.assertEqual(asked, ['password', 'totp'])  # one code only
        self.assertFalse(any(entry[0] == 'screenshot' for entry in log))  # never on a code page

    def test_rejected_password_is_never_typed_twice(self):
        wrong = ('https://accounts.google.com/v3/signin/challenge/pwd', 'Wrong password. Try again.',
                 {"input[type='password']"})
        result, log, asked, records = run([G_PWD, wrong, wrong, wrong])
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('google_password_rejected', result['message'])
        self.assertEqual(asked, ['password'])
        self.assertEqual(len([e for e in log if e[0] == 'fill']), 1)
        fill = next(r for r in records if r['event'] == 'codex_fill')
        self.assertEqual((fill['page'], fill['secret']), ('google_password', 'openai:password'))
        self.assertNotIn(CANARY_PASSWORD, str(records))

    def test_slow_code_page_gets_one_re_read(self):
        result, _, asked, _ = run([G_TOTP, G_TOTP, DEVICE, CONSENT, DONE])
        self.assertEqual(result['state'], 'approved')
        self.assertEqual(asked, ['totp'])

    def test_google_device_check_is_person_only(self):
        result, log, asked, _ = run([G_ID, G_PWD, G_PHONE])
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('google_check', result['message'])
        self.assertIn(('screenshot', f'/ev/{ATTEMPT}-google_check.png'), log)

    def test_done_text_on_google_is_not_approval(self):
        page = ('https://accounts.google.com/x', "You're all set. Return to your terminal.", set())
        result, _, _, _ = run([page])
        self.assertEqual(result['state'], 'failed')
        self.assertIn('foreign_host', result['message'])

    def test_openai_rules_never_fire_on_google(self):
        page = ('https://accounts.google.com/v3/signin/challenge/other', 'Enter the code', {"input[name='code']"})
        result, log, asked, _ = run([page])
        self.assertEqual(result['state'], 'failed')
        self.assertEqual((asked, [e for e in log if e[0] == 'fill']), ([], []))

    def test_no_google_code_secret_goes_to_person(self):
        result, _, _, _ = run([G_PWD, G_TOTP], steps=('password',))
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('google_totp_no_secret', result['message'])


class HandOffTests(unittest.TestCase):
    """Cloudflare checks go to a person in a plain browser; the approver never drives it or goes on after it."""

    def test_person_finishes_in_the_plain_browser(self):
        result, log, notices, records = run_person([CF_WAIT] * 12, closes_at=4)
        self.assertEqual(result['state'], 'person_needed')
        self.assertIn('a person took over in a plain browser (security_wait)', result['message'])
        self.assertEqual(notices, [{'request_id': 'r-1', 'attempt_id': ATTEMPT, 'page': 'security_wait',
                                    'wait_seconds': 600, 'account': 'plan@example.test'}])
        steps = [entry for entry in log if entry[0] in ('close', 'detach', 'plain', 'plain_stop', 'attach', 'open')]
        self.assertEqual(steps, [('open', PROCEDURE['start_url']), ('close',), ('detach',),
                                 ('plain', 'https://auth.openai.com/codex/device', True), ('plain_stop',), ('attach',),
                                 ('close',)])  # the automated browser never opens a page again in this run
        self.assertFalse(any(entry[0] in ('fill', 'click') for entry in log))
        self.assertEqual([r['event'] for r in records],
                         ['codex_handoff', 'codex_person_check', 'codex_person_notice', 'codex_handoff_end',
                          'codex_approval'])
        self.assertEqual(records[3]['outcome'], 'closed')
        self.assertEqual(records[-1]['page'], 'security_wait_handed_off')
        self.assertNotIn(CODE, str(records) + str(notices) + str(result))

    def test_browser_that_dies_at_once_is_a_failed_start_not_a_person(self):
        result, log, notices, records = run_person([CHECKBOX], closes_at=1)
        self.assertEqual(result['state'], 'failed')
        self.assertIn("the person's browser did not start (captcha)", result['message'])
        end = next(r for r in records if r['event'] == 'codex_handoff_end')
        self.assertEqual((end['outcome'], end['reason'], end['exit']), ('browser_failed', 'no_usable_sandbox', 1))
        self.assertEqual(log[-3:], [('plain_stop',), ('attach',), ('close',)])

    def run_view(self, answers):
        clock, records, order = FakeClock(), [], []
        browser = FakeBrowser([CHECKBOX], clock, closes_at=20)

        def check():
            order.append('check')
            return answers.pop(0) if answers else False

        def notify(notice):
            order.append('notice')
        subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=records.append, clock=clock,
                                    person_wait=600, notify=notify, sleep=browser.sleep, view_check=check)
        result = asyncio.run(subject.handle(DEFAULT))
        return result, records, order

    def test_browser_dead_at_launch_gets_no_notice(self):
        result, log, notices, records = run_person([CHECKBOX], closes_at=0)
        self.assertEqual(result['state'], 'failed')
        self.assertEqual(notices, [])
        self.assertEqual(next(r for r in records if r['event'] == 'codex_handoff_end')['outcome'], 'browser_failed')

    def test_browser_dying_during_the_view_wait_gets_no_notice(self):
        clock, records, order = FakeClock(), [], []
        browser = FakeBrowser([CHECKBOX], clock, closes_at=3)  # dies on the third view poll (9 s)

        def check():
            order.append('check')
            return False
        subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=records.append, clock=clock,
                                    person_wait=600, notify=lambda notice: order.append('notice'),
                                    sleep=browser.sleep, view_check=check)
        result = asyncio.run(subject.handle(DEFAULT))
        self.assertEqual(result['state'], 'failed')  # not 'a person took over': the kit does not wait 10 min
        self.assertIn("the person's browser did not start", result['message'])
        self.assertNotIn('notice', order)
        self.assertEqual(order.count('check'), 4)  # stopped polling as soon as the browser was gone
        view = next(r for r in records if r['event'] == 'codex_view_check')
        self.assertEqual((view['ready'], view['browser_alive']), (False, False))
        self.assertEqual(browser.log[-3:], [('plain_stop',), ('attach',), ('close',)])

    def test_browser_closed_soon_after_the_notice_is_still_a_failed_start(self):
        result, _, notices, _ = run_person([CHECKBOX], closes_at=2)  # 10 s after the notice
        self.assertEqual((result['state'], len(notices)), ('failed', 1))

    def test_notice_waits_for_the_view_tunnel(self):
        result, records, order = self.run_view([False, False, True])
        self.assertEqual(order, ['check', 'check', 'check', 'notice'])
        view = next(r for r in records if r['event'] == 'codex_view_check')
        self.assertEqual((view['ready'], view['seconds']), (True, 6))
        self.assertIn('took over', result['message'])

    def test_notice_goes_out_when_the_view_never_comes_up(self):
        _, records, order = self.run_view([])
        self.assertEqual(order[-1], 'notice')
        self.assertEqual(order.count('check'), 11)  # every 3 s for 30 s
        view = next(r for r in records if r['event'] == 'codex_view_check')
        self.assertEqual((view['ready'], view['seconds']), (False, 30))

    def test_command_check_needs_exit_zero(self):
        self.assertTrue(approver.command_check(['true'])())
        self.assertFalse(approver.command_check(['false'])())
        self.assertFalse(approver.command_check(['/nonexistent/check'])())
        self.assertFalse(approver.command_check(['sleep', '5'], timeout=0.2)())

    def test_unanswered_window_stops_the_plain_browser(self):
        result, log, notices, records = run_person([CF_WAIT] * 12, person_wait=60)
        self.assertIn('not completed in time (security_wait)', result['message'])
        self.assertEqual(len(notices), 1)
        self.assertEqual(log[-3:], [('plain_stop',), ('attach',), ('close',)])
        self.assertEqual(records[-1]['page'], 'security_wait_unanswered')

    def test_captcha_page_is_handed_off_with_evidence(self):
        result, log, notices, _ = run_person([CHECKBOX], closes_at=4)
        self.assertEqual(notices[0]['page'], 'captcha')
        self.assertIn(('screenshot', f'/ev/{ATTEMPT}-captcha.png'), log)
        self.assertIn('captcha', result['message'])

    def test_other_person_pages_are_not_handed_off(self):
        phone = ('https://auth.openai.com/phone', 'Verify your phone number', set())
        result, log, notices, _ = run_person([phone, DEVICE])
        self.assertEqual(result['state'], 'person_needed')
        self.assertEqual((notices, [e for e in log if e[0] == 'detach']), ([], []))

    def test_without_person_wait_a_check_is_person_needed(self):
        result, log, _, _ = run_person([CHECKBOX], person_wait=0)
        self.assertEqual(result['state'], 'person_needed')
        self.assertFalse(any(entry[0] == 'detach' for entry in log))

    def test_flag_exists_only_while_the_person_works(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            flag, seen = Path(directory) / 'person-wait', []

            class Browser(FakeBrowser):
                def plain(self, url, code):
                    seen.append(flag.read_text())
                    return super().plain(url, code)
            clock = FakeClock()
            browser = Browser([CHECKBOX], clock, closes_at=4)
            subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=lambda r: None, clock=clock,
                                        person_wait=60, person_flag=flag, sleep=browser.sleep)
            self.assertEqual(asyncio.run(subject.handle(DEFAULT))['state'], 'person_needed')
            self.assertEqual((seen, flag.exists()), ([f'{ATTEMPT}\n'], False))

    def test_failed_plain_launch_removes_flag_and_reattaches(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            flag = Path(directory) / 'person-wait'

            class Browser(FakeBrowser):
                def plain(self, url, code):
                    raise OSError('no chromium')
            clock = FakeClock()
            browser = Browser([CHECKBOX], clock)
            subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=lambda r: None, clock=clock,
                                        person_wait=60, person_flag=flag, sleep=browser.sleep)
            self.assertEqual(asyncio.run(subject.handle(DEFAULT))['message'], 'approver error')
            self.assertFalse(flag.exists())
            self.assertEqual(browser.log[browser.log.index(('detach',)) + 1], ('attach',))

    def test_notice_failure_is_logged_and_the_hand_off_goes_on(self):
        clock, records = FakeClock(), []

        class Refused(Exception):
            code = 'wrong_mode'

        def refused(notice):
            raise Refused()
        browser = FakeBrowser([CHECKBOX], clock, closes_at=4)
        subject = approver.Approver(browser, FakeSecrets(), PROCEDURE, log=records.append, clock=clock,
                                    person_wait=600, notify=refused, sleep=browser.sleep)
        self.assertIn('took over', asyncio.run(subject.handle(DEFAULT))['message'])
        notice = next(r for r in records if r['event'] == 'codex_person_notice')
        self.assertEqual((notice['delivered'], notice['error']), (False, 'wrong_mode'))

    def test_plan_secrets_notice_goes_on_the_approvers_ctl_secrets(self):
        import csl_secrets_kit as kit

        sent = []

        class Session:
            def __init__(self, args):
                self.args = args

            def request(self, body, timeout=12):
                sent.append((self.args.source, body))
                return {'ok': True}
        with unittest.mock.patch.object(kit, 'Session', Session):
            approver.PlanSecrets('/c', 'codex-approver').notice({'request_id': 'r-1', 'page': 'captcha',
                                                                 'wait_seconds': 600})
        self.assertEqual(sent, [('codex-approver', {'op': 'login.codex.notice', 'request_id': 'r-1',
                                                    'page': 'captcha', 'wait_seconds': 600})])


class PlainBrowserTests(unittest.TestCase):
    def test_plain_chromium_shows_the_code_on_screen_only(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            popen.return_value.poll.return_value = 0
            plain = approver.PlainChromium('/chromium', directory, 'https://auth.openai.com/codex/device', CODE)
            argv = popen.call_args.args[0]
            page = plain.code_page
            self.assertEqual(argv, ['/chromium', f'--user-data-dir={directory}', '--no-first-run',
                                    '--no-default-browser-check', page.as_uri(), 'https://auth.openai.com/codex/device'])
            self.assertFalse(any('automation' in arg or 'remote-debugging' in arg or CODE in arg for arg in argv))
            self.assertEqual(page.parent.parent, Path(directory))
            self.assertEqual((page.stat().st_mode & 0o777, page.parent.stat().st_mode & 0o777), (0o600, 0o700))
            self.assertIn(CODE, page.read_text())
            self.assertNotIn(CODE, page.read_text().split('</title>')[0])  # not in the window title or history
            import subprocess
            self.assertEqual(popen.call_args.kwargs['stdout'], subprocess.DEVNULL)
            self.assertNotEqual(popen.call_args.kwargs['stderr'], subprocess.PIPE)  # a file, never a pipe
            plain.stop()
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_failure_logs_a_fixed_reason_never_stderr(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            plain = approver.PlainChromium('/chromium', directory, 'https://auth.openai.com/', CODE)
            self.assertEqual(plain.errors.stat().st_mode & 0o777, 0o600)
            for text, status, expected in (
                    ('[1:1:FATAL:zygote_host_impl_linux.cc(145)] No usable sandbox! CANARY-auth-marker\n', 133,
                     {'reason': 'no_usable_sandbox', 'exit': 133}),
                    ('Authorization: Bearer CANARY-auth-marker\n', -11, {'reason': 'other', 'exit': None, 'signal': 11}),
                    ('Missing X server or $DISPLAY\n', 1, {'reason': 'no_display', 'exit': 1})):
                plain.errors.write_text(text)
                popen.return_value.poll.return_value = status
                failure = plain.failure()
                self.assertEqual(failure, expected)
                self.assertNotIn('CANARY', str(failure))
            plain.stop()
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_code_page_never_follows_a_planted_link(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            target = Path(directory) / 'elsewhere'
            target.write_text('keep')
            real_mkdtemp = tempfile.mkdtemp

            def mkdtemp(**kwargs):
                made = Path(real_mkdtemp(**kwargs))
                (made / 'device-code.html').symlink_to(target)  # a link planted where the page goes
                return str(made)
            with unittest.mock.patch('tempfile.mkdtemp', mkdtemp):
                with self.assertRaises(FileExistsError):
                    approver.PlainChromium('/chromium', directory, 'https://auth.openai.com/', CODE)
            self.assertEqual(target.read_text(), 'keep')
            popen.assert_not_called()

    def test_failed_launch_removes_the_code_page(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, \
                unittest.mock.patch('subprocess.Popen', side_effect=OSError('no chromium')):
            with self.assertRaises(OSError):
                approver.PlainChromium('/chromium', directory, 'https://auth.openai.com/codex/device', CODE)
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_person_profile_is_never_the_automated_one(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            browser = approver.PlaywrightBrowser(Path(directory) / 'profile', '/chromium')
            browser.plain('https://auth.openai.com/', CODE)
            person = Path(directory) / 'profile-person'
            self.assertEqual(popen.call_args.args[0][1], f'--user-data-dir={person}')
            self.assertEqual(person.stat().st_mode & 0o777, 0o700)

    def test_same_or_aliased_profile_is_refused(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            profile = Path(directory) / 'profile'
            profile.mkdir()
            (Path(directory) / 'alias').symlink_to(profile)
            for person in (profile, Path(directory) / 'alias', Path(f'{directory}/profile/../profile'),
                           profile / 'inside', Path(directory)):
                with self.assertRaisesRegex(Exception, 'separate directory'):
                    approver.PlaywrightBrowser(profile, '/chromium', person_profile=person)
            approver.PlaywrightBrowser(profile, '/chromium', person_profile=Path(directory) / 'profile-person')

    def test_alias_made_after_start_is_refused_before_either_launch(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            profile, person = Path(directory) / 'profile', Path(directory) / 'profile-person'
            profile.mkdir()
            browser = approver.PlaywrightBrowser(profile, '/chromium')
            person.symlink_to(profile)  # swapped in later
            with self.assertRaisesRegex(Exception, 'separate directory'):
                browser.plain('https://auth.openai.com/', CODE)
            with self.assertRaisesRegex(Exception, 'separate directory'):
                asyncio.run(browser.attach())
            popen.assert_not_called()

    def test_relative_profiles_become_absolute(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory, unittest.mock.patch('subprocess.Popen') as popen:
            previous = os.getcwd()
            os.chdir(directory)
            try:
                browser = approver.PlaywrightBrowser(Path('profile'), '/chromium', person_profile=Path('person'))
                plain = browser.plain('https://auth.openai.com/', CODE)
                self.assertEqual(popen.call_args.args[0][1], f'--user-data-dir={os.path.abspath("person")}')
                self.assertTrue(popen.call_args.args[0][4].startswith('file:///'))
                plain.remove_code()
            finally:
                os.chdir(previous)

    def test_same_inode_under_another_path_is_refused(self):
        stats = unittest.mock.Mock(st_dev=1, st_ino=2)
        with unittest.mock.patch.object(Path, 'exists', return_value=True), \
                unittest.mock.patch.object(Path, 'stat', return_value=stats):
            with self.assertRaisesRegex(Exception, 'separate directory'):
                approver.distinct_profiles('/a/profile', '/b/mount')


class ServeTests(unittest.TestCase):
    def serve(self, **overrides):
        import types

        args = types.SimpleNamespace(procedure=None, name='codex-approver', nats_config='/c', person_wait=600,
                                     headed=False)
        vars(args).update(overrides)
        with unittest.mock.patch('csl_secrets_kit.runtime_entries', lambda path: {'codex-approver': '/creds'}), \
                unittest.mock.patch('csl_nats.config', lambda *a, **k: {'agents': {}, 'tenant': 'vi', 'servers': []}), \
                unittest.mock.patch('csl_nats.private_file', lambda path: path):
            asyncio.run(approver.serve(args))

    def test_person_wait_needs_a_headed_browser(self):
        with self.assertRaisesRegex(Exception, 'needs --headed'):
            self.serve()


if __name__ == '__main__':
    unittest.main()
