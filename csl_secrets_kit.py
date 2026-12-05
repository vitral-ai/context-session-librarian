"""`csl secrets`: the agent-side kit for the csl-secrets service.

Values are handed only to a child process (environment, stdin or a 0600 file
deleted afterwards); there is no stdout path, because agent harnesses capture
stdout into transcripts. Nothing here writes a value to a terminal,
a log, an error message or an exception. Codes may be printed because they
expire. PyNaCl and nats-py are imported lazily from the NATS environment so
the core CLI stays standard-library only. Wire format: docs/SECRETS_PROTOCOL.md.
"""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import tempfile

PROTOCOL = 1
INTERIM_STATES = ('person_wait',)
OPERATION = 'ctl.secrets'
NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9-]{0,126}')
ENV_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
MODES = ('use', 'code', 'admin')
TYPES = ('stored', 'totp', 'received', 'person')
TAGS = ('type', 'provider', 'account', 'step', 'usage', 'channel', 'collections')
MAX_VALUE = 64 * 1024
REASONS = {
    'not_assigned': 'no current role assignment grants this secret',
    'wrong_mode': 'your role does not allow this mode for this secret',
    'unknown_secret': 'no such secret is visible to you',
    'revoked': 'this identity is unknown to the registry or revoked',
    'wrong_type': 'this request does not apply to the secret type',
    'channel_not_connected': "the secret's code channel has no backend yet",
    'bad_request': 'the service rejected the request as malformed',
    'unavailable': 'the service could not read the vault or state; retry later',
}


class KitError(Exception):
    """A refusal or failure. Its text never contains a secret value."""

    def __init__(self, message, code='kit_error'):
        super().__init__(message)
        self.code = code


def secret_name(value):
    if not isinstance(value, str) or not NAME.fullmatch(value):
        raise KitError('Invalid secret name', 'bad_request')
    return value


def env_name(value):
    if not ENV_NAME.fullmatch(value):
        raise argparse.ArgumentTypeError('invalid environment variable name')
    return value


def wipe(buffer):
    if isinstance(buffer, bytearray):
        for index in range(len(buffer)):
            buffer[index] = 0


# --- sealing -----------------------------------------------------------------

class Ephemeral:
    """One X25519 key pair per request; the private key lives only in memory."""

    def __init__(self):
        try:
            from nacl.public import PrivateKey
        except ImportError:
            raise KitError('Install PyNaCl in the CSL NATS Python environment') from None
        self._key = PrivateKey.generate()
        self.pub = base64.b64encode(bytes(self._key.public_key)).decode('ascii')

    def open(self, reply, secret):
        """Return (kind, value bytearray, expires_at) from a sealed reply bound to this request."""
        from nacl.exceptions import CryptoError
        from nacl.public import SealedBox

        sealed = reply.get('sealed') if isinstance(reply, dict) else None
        if reply.get('secret') != secret or not isinstance(sealed, str):
            raise KitError(f'Invalid sealed reply for {secret}', 'bad_reply')
        try:
            plain = bytearray(SealedBox(self._key).decrypt(base64.b64decode(sealed, validate=True)))
        except (CryptoError, ValueError):
            raise KitError(f'Sealed reply for {secret} could not be opened', 'bad_reply') from None
        try:
            return unpack(plain, secret, self.pub)
        finally:
            wipe(plain)

    def close(self):
        self._key = None


def unpack(plain, secret, pub):
    try:
        body = json.loads(plain)
    except ValueError:
        body = None
    try:
        if (not isinstance(body, dict) or body.get('secret') != secret or body.get('pub') != pub
                or body.get('kind') not in TYPES or not isinstance(body.get('value'), str)):
            raise KitError(f'Sealed reply for {secret} is not bound to this request', 'bad_reply')
        value = bytearray(body['value'].encode('utf-8'))
        if not value or len(value) > MAX_VALUE:
            wipe(value)
            raise KitError(f'Sealed reply for {secret} has an invalid value size', 'bad_reply')
        expires = body.get('expires_at')
        return body['kind'], value, expires if isinstance(expires, str) else None
    finally:
        if isinstance(body, dict):
            body.clear()


def seal_to(pub, payload):
    """Seal an ingestion payload to the service's one-time ingestion key."""
    try:
        from nacl.public import PublicKey, SealedBox
    except ImportError:
        raise KitError('Install PyNaCl in the CSL NATS Python environment') from None
    try:
        key = PublicKey(base64.b64decode(pub, validate=True))
    except Exception:
        raise KitError('Service returned an invalid ingestion key', 'bad_reply') from None
    plain = bytearray(json.dumps(payload, separators=(',', ':')).encode('utf-8'))
    try:
        return base64.b64encode(SealedBox(key).encrypt(bytes(plain))).decode('ascii')
    finally:
        wipe(plain)


# --- transport ---------------------------------------------------------------

def resolve_route(args):
    """Return (config path, agent) the same way other `csl agents` NATS tools do."""
    path = args.nats_config
    source = args.source
    if path is None:
        from csl_agents import local_enrollment, sender_routes

        route = local_enrollment(source, sender_routes())
        if route:
            source, path = route[:2]
        elif os.environ.get('CSL_NATS_CONFIG'):
            path = Path(os.environ['CSL_NATS_CONFIG'])
    if path is None:
        raise KitError('No NATS enrollment for this agent; use --from or --nats-config')
    if not source and not os.environ.get('CSL_AGENT'):
        # Implicit only when the runtime is the config's sole agent; otherwise --from decides.
        agents, runtimes = raw_agents(path), runtime_entries(path)
        if len(agents) == 1 and len(runtimes) == 1:
            return path, next(iter(runtimes))
    from csl_agents import nats_source

    return path, nats_source(source, path)


def raw_agents(path):
    import json as _json

    from csl_nats import private_file

    try:
        agents = _json.loads(private_file(path).read_text(encoding='utf-8')).get('agents')
    except (OSError, ValueError, AttributeError):
        return {}
    return agents if isinstance(agents, dict) else {}


def runtime_entries(path):
    """{name: credentials} for runtime/machine entries, exactly {cli: none, credentials} (as in PR 286)."""
    return {name: entry['credentials'] for name, entry in raw_agents(path).items()
            if isinstance(entry, dict) and isinstance(entry.get('credentials'), str)
            and set(entry) == {'credentials', 'cli'} and entry['cli'] == 'none'}


async def runtime_requests(path, agent, credentials, operation):
    """Run operation on a connection as a runtime identity: its own inbox, no ctl.hello (runtimes have no ctl verbs)."""
    from nats.errors import Error

    from csl_bridge_store import BridgeError
    from csl_nats import Client, agent_name, close_best_effort, config, private_file

    settings = config(path, load_agents=False)
    settings['agents'][agent_name(agent, registration=True)] = {'credentials': private_file(credentials)}
    for server in settings['servers']:
        try:
            client = await Client.connect(settings, agent, server=server)
        except (Error, OSError):
            continue
        try:
            return await operation(client)
        except Error:
            raise BridgeError('Secrets outcome unconfirmed') from None
        finally:
            await close_best_effort(client.connection)
    raise BridgeError('Could not connect to NATS')


class Session:
    """Sends secrets requests over the caller's authenticated NATS connection."""

    def __init__(self, args):
        self.args = args

    def requests(self, bodies, timeout=12):
        """Send bodies in order on one connection; bodies may be callables of the previous result."""
        async def operation(client):
            results = []
            for body in bodies:
                if callable(body):
                    body = body(results[-1] if results else None)
                results.append(await client.request(OPERATION, {'v': PROTOCOL, **body}, timeout=timeout))
            return results

        return self.run(operation, bodies)

    def pending_request(self, body, request_id, timeout, on_interim=None):
        """One request whose reply may be {pending}; the final reply then arrives on <inbox>.secrets.<request_id>.

        Interim notices ({state: person_wait}) on that subject go to on_interim and the wait goes on.
        """
        import json as _json
        import time as _time

        async def operation(client):
            from csl_bridge_store import BridgeError
            from csl_nats import ControlRejected

            # Subscribe before sending: the result must not arrive before anyone listens.
            subscription = await client.connection.subscribe(f'{client.inbox}.secrets.{request_id}')
            try:
                reply = await client.request(OPERATION, {'v': PROTOCOL, **body})
                if not (isinstance(reply, dict) and reply.get('pending') is True):
                    return [reply]
                deadline = _time.monotonic() + timeout
                while True:
                    try:
                        message = await subscription.next_msg(timeout=max(0.1, deadline - _time.monotonic()))
                    except Exception as error:
                        raise BridgeError(f'No final reply in time ({type(error).__name__})') from None
                    result = _json.loads(message.data)
                    if not isinstance(result, dict):
                        raise BridgeError('Invalid final reply from the secrets service')
                    if 'error' in result:
                        raise ControlRejected(result['error'], str(result.get('message') or result['error']))
                    if result.get('state') in INTERIM_STATES:
                        if on_interim:
                            on_interim(result)
                        continue
                    return [result]
            finally:
                await subscription.unsubscribe()

        return self.run(operation, [body])[0]

    def run(self, operation, bodies):
        """Run operation(client) on the chosen route; map refusals and transport errors to safe KitErrors."""
        from csl_bridge_store import BridgeError
        from csl_nats import ControlRejected, run_cli

        owner = getattr(self.args, 'owner_creds', None)
        try:
            if owner:
                from csl_nats_enrollment import with_owner

                if self.args.nats_config is None:
                    raise KitError('--owner-creds requires --nats-config')
                return run_cli(with_owner(self.args.nats_config, owner, operation))
            from csl_nats_tools import call

            path, agent = resolve_route(self.args)
            runtime = runtime_entries(path).get(agent)
            if runtime is not None:
                return run_cli(runtime_requests(path, agent, runtime, operation))
            return call(path, agent, operation)
        except ControlRejected as error:
            raise KitError(refusal_text(error.code, str(error)), error.code) from None
        except KitError:
            raise
        except (BridgeError, OSError, ValueError, KeyError) as error:
            # Transport errors carry no values: requests never contain plaintext.
            raise KitError(f'Secrets request failed ({type(error).__name__}: {error})', 'transport') from None

    def request(self, body, timeout=12):
        return self.requests([body], timeout=timeout)[0]


def service_message(message, code):
    """The service's one-line message, printable and bounded; empty if it only repeats the code."""
    text = ''.join(ch if ch.isprintable() else ' ' for ch in str(message or '')).strip()
    text = ' '.join(text.split())[:200]
    return '' if text in ('', code) else text


def refusal_text(code, message=''):
    reason = REASONS.get(code)
    detail = service_message(message, code)
    if reason is None:
        return f'refused ({code}): {detail}' if detail else f'refused ({code})'
    # The service's message tells refusals with one code apart (e.g. runtime kind vs. missing grant).
    return f'refused ({code}): {reason} (service: {detail})' if detail else f'refused ({code}): {reason}'


# --- sinks -------------------------------------------------------------------

def run_child(command, value, *, env_var=None, use_stdin=False, use_file=False, secret=''):
    """Run command with the value injected; return its exit status."""
    if not command:
        raise KitError('Give the command after --')
    env = dict(os.environ)
    argv = list(command)
    workdir = None
    stdin = None
    state = {'child': None}

    def on_signal(number, _frame):
        # Forward to the child and keep waiting so the finally block shreds the file.
        child = state['child']
        if child is None:
            raise KitError('interrupted before the command started', 'signal')
        if number == signal.SIGINT:
            return  # a terminal Ctrl-C already reached the child's process group
        try:
            child.send_signal(number)
        except OSError:
            pass

    previous = {}
    for number in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        try:
            previous[number] = signal.signal(number, on_signal)
        except (ValueError, OSError):  # not the main thread
            pass
    try:
        if env_var:
            env[env_var] = value.decode('utf-8')
        if use_file:
            workdir = tempfile.mkdtemp(prefix='csl-secret-')
            os.chmod(workdir, 0o700)
            path = os.path.join(workdir, 'value')
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, 'wb') as handle:
                handle.write(value)
            env['CSL_SECRET_FILE'] = path
            argv = [path if part == '{}' else part for part in argv]
        if use_stdin:
            stdin = subprocess.PIPE
        try:
            child = state['child'] = subprocess.Popen(argv, env=env, stdin=stdin)
        except OSError as error:
            raise KitError(f'Could not start {argv[0]} ({error.strerror})', 'exec') from None
        if use_stdin:
            try:
                child.stdin.write(value)
                child.stdin.close()
            except BrokenPipeError:
                pass
        status = child.wait()
        return 128 - status if status < 0 else status
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)
        if env_var:
            env.pop(env_var, None)
        if workdir:
            path = os.path.join(workdir, 'value')
            try:
                size = os.path.getsize(path)
                with open(path, 'r+b') as handle:
                    handle.write(b'\0' * size)
            except OSError:
                pass
            shutil.rmtree(workdir, ignore_errors=True)


def deliver(args, value, secret, *, printable=False):
    """Hand a value to its sink; return the exit status."""
    command = args.command or []
    if command and command[0] == '--':
        command = command[1:]
    if command:
        use_stdin, use_file = getattr(args, 'stdin', False), getattr(args, 'file', False)
        env_var = getattr(args, 'env', None)
        if not (env_var or use_stdin or use_file):
            if not printable:
                raise KitError('Choose --env NAME, --stdin or --file')
            env_var = 'CSL_SECRET_CODE'
        return run_child(command, value, env_var=env_var, use_stdin=use_stdin, use_file=use_file, secret=secret)
    if printable:
        out = getattr(sys.stdout, 'buffer', sys.stdout)
        out.write(bytes(value) + b'\n')
        out.flush()
        return 0
    raise KitError('Give the command after --')


# --- commands ----------------------------------------------------------------

def cmd_list(args, session):
    result = session.request({'op': 'list'})
    rows = result.get('secrets') if isinstance(result, dict) else None
    if not isinstance(rows, list):
        raise KitError('Invalid list reply', 'bad_reply')
    if args.json:
        print(json.dumps({'secrets': rows}, indent=2, sort_keys=True))
        return 0
    if not rows:
        print('No secrets are granted to you.')
        return 0
    for row in rows:
        modes = ','.join(row.get('modes') or [])
        if row.get('rotate') == 'locked':
            modes += ',rotate-locked'
        print(f"{row.get('name')}  [{row.get('type')}/{modes}]  {row.get('provider')} {row.get('account')} "
              f"step={row.get('step')}  collections={','.join(row.get('collections') or [])}")
        if row.get('usage'):
            print(f"    {row['usage']}")
    return 0


def fetch(session, op, secret):
    key = Ephemeral()
    try:
        reply = session.request({'op': op, 'secret': secret, 'pub': key.pub})
        if isinstance(reply, dict) and reply.get('pending') is True:
            return None, reply
        return key.open(reply, secret), reply
    finally:
        key.close()


def cmd_use(args, session):
    secret = secret_name(args.secret)
    if not args.command:
        # There is no stdout path: an agent harness captures stdout into its transcript.
        raise KitError(f'refused: {secret} is never written to stdout; give the command after --', 'terminal')
    opened, _ = fetch(session, 'get', secret)
    if opened is None:
        raise KitError(f'Unexpected pending reply for {secret}', 'bad_reply')
    _, value, _ = opened
    try:
        return deliver(args, value, secret)
    finally:
        wipe(value)


LOGINS = {
    # target: (provider tag, environment variable, default command)
    'claude': ('claude', 'CLAUDE_CODE_OAUTH_TOKEN', ['claude']),
    'github': ('github', 'GH_TOKEN', None),
}


def login_secret(session, target, purpose=None):
    """The one granted stored api-token for this target (and purpose); refuse if none or ambiguous."""
    provider = LOGINS[target][0]
    result = session.request({'op': 'list'})
    rows = result.get('secrets') if isinstance(result, dict) else None
    if not isinstance(rows, list):
        raise KitError('Invalid list reply', 'bad_reply')
    names = sorted(row['name'] for row in rows
                   if isinstance(row, dict) and isinstance(row.get('name'), str)
                   and row.get('provider') == provider and row.get('type') == 'stored'
                   and row.get('step') == 'api-token' and 'use' in (row.get('modes') or [])
                   and (not purpose or purpose in row['name']))
    if not names:
        detail = f' for purpose {purpose!r}' if purpose else ''
        raise KitError(f'No {target} token is granted to you{detail}', 'not_assigned')
    if len(names) > 1:
        raise KitError(f"Several {target} tokens are granted ({', '.join(names)}); choose with --secret or --purpose")
    return names[0]


DEVICE_CODE = re.compile(r'\b([A-Z0-9]{4}-[A-Z0-9]{5})\b')
DEVICE_URL = 'https://auth.openai.com/codex/device'
ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07')
CODEX_LOGIN = ['codex', 'login', '--device-auth']
# APPROVAL_WAIT covers a person completing a Cloudflare check in the approver's browser; a little over
# csl-secrets' approver_timeout (15 min) so its final answer still arrives.
CODE_WAIT, APPROVAL_WAIT, FINISH_WAIT = 60, 960, 120
# After person_needed: a person who took over in the approver's plain browser may have approved the code already.
PERSON_GRACE = 20
# After a hand-off reply ("a person took over"): codex keeps waiting for the person's approval this long (the
# approver's person window); the device code stays valid for 15 minutes.
HANDOFF_WAIT, HANDOFF_MARK = 600, 'a person took over'


# Who gets the device code (Luis, 12-05): the requesting agent's own conversation (the kit's output) and its
# coordinators, which csl-secrets resolves from the registry and puts in the person_wait notice. Nobody else:
# a --notify recipient outside that list gets the code-free text.
AGENT = re.compile(r'[a-z0-9][a-z0-9-]{1,62}')
MAX_COORDINATORS = 4


def notice_coordinators(notice):
    """The coordinators csl-secrets named for this agent (registry), validated; [] when none or malformed."""
    names = notice.get('coordinators') if isinstance(notice, dict) else None
    if not isinstance(names, list):
        return []
    valid = [name for name in names if isinstance(name, str) and AGENT.fullmatch(name)]
    return list(dict.fromkeys(valid))[:MAX_COORDINATORS]


def person_notice_text(notice, request_id, code=None, deadline=None):
    """One line for a person_wait notice; never a credential.

    With code (only for the agent's own conversation and its coordinators), it adds the device code, URL, deadline
    and what to do, so the person can approve in the approver view or their own browser.
    """
    wait = notice.get('wait_seconds') if isinstance(notice.get('wait_seconds'), int) else 0
    parts = [f"Codex login needs Luis: OpenAI shows a Cloudflare check ({service_message(notice.get('page'), '')})",
             f"account {service_message(notice.get('account'), '')}" if notice.get('account') else '',
             f'request {request_id}']
    if code and DEVICE_CODE.fullmatch(code):
        by = f' by {deadline}' if deadline else f' within {wait // 60} min'
        parts.append(f'open {DEVICE_URL} in your own browser (or the approver view), enter code {code} and approve '
                     f'with the plan account{by}')
    else:
        parts.append(f'complete it in the approver browser within {wait // 60} min')
    hint = service_message(notice.get('hint'), '')
    if hint:
        parts.append(f'view: {hint}')
    return '; '.join(part for part in parts if part)


def send_person_notice(session, recipient, line):
    """Urgent CSL message to the coordinator (csl-secrets cannot send CSL mail); best effort, never blocks."""
    import subprocess

    try:
        path, agent = resolve_route(session.args)
        if agent in runtime_entries(path):
            return  # runtime identities have no CSL mail; the printed line is the notice
        script = Path(__file__).resolve().parent / 'codex_sessions.py'
        subprocess.Popen([sys.executable, str(script), 'send', '--from', agent, '--to', recipient,
                          '--nats-config', str(path), '--urgent', '--reason', 'approval', '--text', line],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as error:
        print(f'csl secrets: could not notify {recipient} ({type(error).__name__}); tell them yourself',
              file=sys.stderr)


def login_codex(args, session):
    """U4 Codex: run the device sign-in, have the approver approve its code, let codex finish.

    The device code is not a secret (codes may print); no plan credential reaches this machine.
    """
    import queue
    import subprocess
    import threading
    import uuid

    if args.secret or args.purpose:
        raise KitError('login codex takes no --secret or --purpose: the approver holds the plan sign-in')
    command = args.command or []
    if command and command[0] == '--':
        command = command[1:]
    command = command or CODEX_LOGIN
    child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                             text=True, errors='replace')
    lines = queue.Queue()

    def drain():
        for line in child.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            lines.put(line)
        lines.put(None)
    threading.Thread(target=drain, daemon=True).start()
    try:
        code, deadline = None, time.monotonic() + CODE_WAIT
        while code is None:
            try:
                line = lines.get(timeout=max(0.1, deadline - time.monotonic()))
            except queue.Empty:
                line = ''
            if line is None:
                raise KitError(f'codex exited before showing a device code (exit {child.wait()})')
            match = DEVICE_CODE.search(ANSI.sub('', line))
            if match:
                code = match.group(1)
            elif time.monotonic() > deadline:
                raise KitError('codex showed no device code in time')
        request_id = str(uuid.uuid4())
        print(f'csl secrets: asking the approver to approve {code} (request {request_id})', file=sys.stderr)
        def person_wait(notice):
            wait = notice.get('wait_seconds') if isinstance(notice.get('wait_seconds'), int) else 0
            deadline = time.strftime('%H:%MZ', time.gmtime(time.time() + wait)) if wait > 0 else None
            full = person_notice_text(notice, request_id, code, deadline)
            # The agent's own conversation: show it all there.
            print(f'csl secrets: {full}; waiting.', file=sys.stderr, flush=True)
            coordinators = notice_coordinators(notice)
            for coordinator in coordinators:
                send_person_notice(session, coordinator, full)
            extra = getattr(args, 'notify', None)
            if extra and extra not in coordinators:
                send_person_notice(session, extra, person_notice_text(notice, request_id))
            if not coordinators:
                print('csl secrets: the registry names no coordinator for this agent; tell them yourself.',
                      file=sys.stderr, flush=True)

        reply = session.pending_request({'op': 'login.codex', 'code': code, 'request_id': request_id},
                                        request_id, APPROVAL_WAIT, on_interim=person_wait)
        state = reply.get('state') if isinstance(reply, dict) else None
        message = service_message(reply.get('message') if isinstance(reply, dict) else '', state or '')
        if state != 'approved':
            detail = f': {message}' if message else ''
            if state == 'person_needed':
                handoff = HANDOFF_MARK in (message or '')
                if handoff:
                    print(f'csl secrets: a person took over in the approver\'s plain browser; codex keeps waiting '
                          f'for their approval (up to {HANDOFF_WAIT // 60} min).', file=sys.stderr, flush=True)
                try:
                    status = child.wait(timeout=HANDOFF_WAIT if handoff else PERSON_GRACE)
                except subprocess.TimeoutExpired:
                    status = None
                if status == 0:
                    print('csl secrets: a person approved the code; codex signed in.', file=sys.stderr)
                    return 0
                if handoff:
                    ended = 'timed out' if status is None else f'codex exited {status}'
                    raise KitError(f'Person hand-off: codex was not signed in ({ended})', 'person')
                raise KitError(f'OpenAI wants a person check; the request went to the person channel{detail}', 'person')
            raise KitError(f"Approval {state or 'failed'}{detail}")
        try:
            return child.wait(timeout=FINISH_WAIT)
        except subprocess.TimeoutExpired:
            raise KitError('Approved, but codex did not finish signing in') from None
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()


def cmd_login(args, session):
    """Run a CLI with its token in the child's environment only (U4 Claude, U5 GitHub)."""
    if args.target == 'codex':
        return login_codex(args, session)
    _, env_var, default = LOGINS[args.target]
    command = args.command or []
    if command and command[0] == '--':
        command = command[1:]
    command = command or default
    if not command:
        raise KitError(f'Give the command after -- (e.g. -- gh pr view 1); the token is never printed', 'terminal')
    secret = secret_name(args.secret) if args.secret else login_secret(session, args.target, args.purpose)
    opened, _ = fetch(session, 'get', secret)
    if opened is None:
        raise KitError(f'Unexpected pending reply for {secret}', 'bad_reply')
    kind, value, _ = opened
    try:
        if kind != 'stored':
            raise KitError(f'{secret} is not a stored token', 'wrong_type')
        return run_child(command, value, env_var=env_var, use_stdin=False, use_file=False, secret=secret)
    finally:
        wipe(value)


def cmd_code(args, session):
    secret = secret_name(args.secret)
    opened, reply = fetch(session, 'code', secret)
    if opened is None:
        request_id = reply.get('request_id')
        print(f'{secret}: code requested (request {request_id}); it is not available yet', file=sys.stderr)
        return 3
    kind, value, expires = opened
    try:
        if kind == 'stored':
            raise KitError(f'refused: {secret} is a stored value, not a code; use `csl secrets use`', 'wrong_type')
        if expires and not args.command:
            print(f'expires {expires}', file=sys.stderr)
        return deliver(args, value, secret, printable=True)
    finally:
        wipe(value)


def read_value(secret):
    """Value for put/rotate: hidden prompt on a terminal, otherwise stdin. Never argv."""
    if sys.stdin.isatty():
        import getpass

        first = getpass.getpass(f'Value for {secret} (hidden): ')
        second = getpass.getpass('Repeat: ')
        if first != second:
            raise KitError('The two entries differ', 'input')
        text = first
    else:
        text = sys.stdin.read(MAX_VALUE + 2)
        if text.endswith('\n'):
            text = text[:-1]
            if text.endswith('\r'):
                text = text[:-1]
    if not text:
        raise KitError('Empty value', 'input')
    if len(text.encode('utf-8')) > MAX_VALUE:
        raise KitError('Value exceeds 64 KiB', 'input')
    return text


def tags_from(args, *, require=False):
    tags = {}
    for key in TAGS:
        value = getattr(args, key, None)
        if value is not None:
            tags[key] = value
    if 'collections' in tags:
        names = [part.strip() for part in tags['collections'].split(',') if part.strip()]
        for name in names:
            secret_name(name)
        tags['collections'] = ','.join(names)
    if require:
        missing = [key for key in ('type', 'provider', 'account', 'step', 'usage', 'collections') if key not in tags]
        if missing:
            raise KitError('Missing tags: ' + ', '.join('--' + key for key in missing), 'input')
    if tags.get('type') in ('received', 'person') and 'channel' not in tags and require:
        raise KitError('--channel is required for received and person secrets', 'input')
    return tags


def ingest(session, op, secret, tags):
    """Two steps on one connection: a one-time service key, then the value sealed to it."""
    text = read_value(secret)
    holder = {'v': text}
    del text

    def sealed(previous):
        pub_in = previous.get('pub_in') if isinstance(previous, dict) else None
        if not isinstance(pub_in, str):
            raise KitError('Service returned no ingestion key', 'bad_reply')
        body = {'op': op, 'secret': secret, 'pub_in': pub_in,
                'sealed_in': seal_to(pub_in, {'secret': secret, 'pub_in': pub_in, 'value': holder.pop('v')})}
        if tags:
            body['tags'] = tags
        return body

    try:
        result = session.requests([{'op': 'admin.put.key', 'secret': secret}, sealed])[-1]
    finally:
        holder.clear()
    print(json.dumps(result, sort_keys=True))
    return 0


def cmd_put(args, session):
    return ingest(session, 'admin.put', secret_name(args.secret), tags_from(args, require=True))


def cmd_rotate(args, session):
    # Owner-locked secrets are refused by the service for anyone else; say so before reading a value.
    if not args.owner_creds:
        rows = session.request({'op': 'list'}).get('secrets') or []
        if any(row.get('name') == args.secret and row.get('rotate') == 'locked' for row in rows):
            raise KitError(f'refused: {args.secret} is rotate-locked; only the owner rotates it', 'wrong_mode')
    return ingest(session, 'admin.rotate', secret_name(args.secret), {})


def cmd_tag(args, session):
    if args.type is not None:
        raise KitError('A secret\'s type cannot change; put a new secret instead', 'bad_request')
    tags = tags_from(args)
    if not tags:
        raise KitError('Give at least one tag to change', 'input')
    return admin(session, {'op': 'admin.tag', 'secret': secret_name(args.secret), 'tags': tags})


def grant(value):
    collection, _, mode = value.rpartition(':')
    if not collection or mode not in MODES or not NAME.fullmatch(collection):
        raise argparse.ArgumentTypeError('use COLLECTION:MODE with mode use, code or admin')
    return {'collection': collection, 'mode': mode}


def admin(session, body):
    print(json.dumps(session.request(body), indent=2, sort_keys=True))
    return 0


def cmd_role(args, session):
    if args.role_action != 'list' and not args.owner_creds:
        raise KitError('Role changes are owner only; use --owner-creds', 'wrong_mode')
    if args.role_action == 'put':
        if not (args.grant or args.assigns_roles):
            raise KitError('A role needs --grant or --assigns-roles', 'bad_request')
        body = {'op': 'admin.role.put', 'role': secret_name(args.role), 'grants': args.grant or [],
                'coordinator_assignable': args.coordinator_assignable}
        if args.assigns_roles:
            body['assigns_roles'] = True
        return admin(session, body)
    if args.role_action == 'delete':
        return admin(session, {'op': 'admin.role.delete', 'role': secret_name(args.role)})
    return admin(session, {'op': 'admin.role.list'})


def cmd_reindex(args, session):
    return admin(session, {'op': 'admin.reindex'})


def cmd_assign(args, session):
    body = {'op': 'admin.assign.add', 'identity': args.identity, 'role': secret_name(args.role)}
    if args.until:
        body['until'] = args.until
    return admin(session, body)


def cmd_unassign(args, session):
    return admin(session, {'op': 'admin.assign.remove', 'identity': args.identity, 'role': secret_name(args.role)})


def cmd_assignments(args, session):
    body = {'op': 'admin.assign.list'}
    if args.identity:
        body['identity'] = args.identity
    return admin(session, body)


def execute(args):
    """Entry point: every failure becomes one safe line; no traceback can carry a value."""
    status = 1
    try:
        status = args.handler(args, Session(args))
    except KitError as error:
        print(f'csl secrets: {error}', file=sys.stderr)
        status = {'terminal': 2, 'person': 3}.get(error.code, 1)
    except KeyboardInterrupt:
        print('csl secrets: interrupted', file=sys.stderr)
        status = 130
    except Exception as error:
        # Never print the traceback: frames may hold a value in their locals.
        print(f'csl secrets: failed ({type(error).__name__})', file=sys.stderr)
        status = 1
    raise SystemExit(status)


# --- parser ------------------------------------------------------------------

def split_command(argv):
    """For `csl secrets ...`, return (argv before the first `--`, the command after it) or (argv, None)."""
    if '--' not in argv:
        return argv, None
    cut = argv.index('--')
    index = 0
    while index < cut and argv[index].startswith('-'):
        index += 2 if argv[index] == '--db' else 1  # the only global option that takes a value
    if index >= cut or argv[index] != 'secrets':
        return argv, None
    return argv[:cut], argv[cut + 1:]


def add_commands(sub):
    secrets = sub.add_parser('secrets', help='Use secrets granted to this agent by the csl-secrets service.')
    actions = secrets.add_subparsers(dest='secrets_action', required=True)

    def command(name, handler, help_text, *, owner=False):
        parser = actions.add_parser(name, help=help_text)
        parser.add_argument('--nats-config', type=Path)
        parser.add_argument('--from', dest='source')
        authority = parser.add_mutually_exclusive_group()
        if owner:
            authority.add_argument('--owner-creds', type=Path, help='Act with the owner credential.')
        parser.set_defaults(func=execute, handler=handler)
        return parser

    def inject(parser):
        sink = parser.add_mutually_exclusive_group()
        sink.add_argument('--env', type=env_name, metavar='NAME', help="Put the value in the child's environment.")
        sink.add_argument('--stdin', action='store_true', help="Write the value to the child's stdin.")
        sink.add_argument('--file', action='store_true',
                          help='Write a 0600 temp file, pass its path as {} and CSL_SECRET_FILE, delete it after.')
        # The command after `--` is split off before argparse runs (split_command): older argparse
        # versions cannot place a trailing nargs='*' positional after interleaved options.
        parser.set_defaults(command=[])

    parser = command('list', cmd_list, 'List the secrets granted to you, with their usage; no values.')
    parser.add_argument('--json', action='store_true')

    parser = command('use', cmd_use, 'Run a command with a secret value injected.')
    parser.add_argument('secret')
    inject(parser)

    parser = command('code', cmd_code, 'Get a current code (TOTP, received, person); printing allowed.')
    parser.add_argument('secret')
    inject(parser)

    def tag_options(parser):
        parser.add_argument('--type', choices=TYPES)
        for key in ('provider', 'account', 'step', 'usage', 'channel'):
            parser.add_argument('--' + key)
        parser.add_argument('--collections', help='Comma list of collections.')

    parser = command('put', cmd_put, 'Admin: add a secret; the value comes from a hidden prompt or stdin.', owner=True)
    parser.add_argument('secret')
    tag_options(parser)
    parser = command('rotate', cmd_rotate, 'Admin: replace a value (hidden prompt or stdin).', owner=True)
    parser.add_argument('secret')
    parser = command('tag', cmd_tag, "Admin: change a secret's tags.", owner=True)
    parser.add_argument('secret')
    tag_options(parser)

    # role list, reindex and assignments: the owner, or the caller's own credential when it holds a role
    # with assigns_roles (the service decides); there is no delegated route.
    parser = command('reindex', cmd_reindex, 'Admin: rebuild the collection index now.', owner=True)
    parser = command('role', cmd_role, 'Admin: manage roles (put/delete owner only).', owner=True)
    role_actions = parser.add_subparsers(dest='role_action', required=True)
    put = role_actions.add_parser('put')
    put.add_argument('role')
    put.add_argument('--grant', type=grant, action='append', metavar='COLLECTION:MODE')
    put.add_argument('--coordinator-assignable', action='store_true')
    put.add_argument('--assigns-roles', action='store_true',
                     help='Holders assign and remove existing roles for others (never this kind of role).')
    delete = role_actions.add_parser('delete')
    delete.add_argument('role')
    role_actions.add_parser('list')

    parser = command('assign', cmd_assign, 'Admin: assign an existing role to another identity.', owner=True)
    parser.add_argument('identity')
    parser.add_argument('role')
    parser.add_argument('--until', help='Optional RFC 3339 expiry; standing by default.')
    parser = command('unassign', cmd_unassign, 'Admin: remove a role assignment.', owner=True)
    parser.add_argument('identity')
    parser.add_argument('role')
    parser = command('assignments', cmd_assignments, 'Admin: list assignments.', owner=True)
    parser.add_argument('--identity')
    from csl_codex_approver import add_commands as add_approver
    add_approver(actions)
    parser = command('login', cmd_login, 'Run claude or gh with its token from the vault in its environment only. '
                     'Use fixed commands: anything that prints its environment would expose the token.')
    parser.add_argument('target', choices=sorted([*LOGINS, 'codex']))
    parser.add_argument('--secret', help='The token secret; default: the one granted for this target.')
    parser.add_argument('--purpose', help='Pick the granted token whose name contains this (e.g. review).')
    parser.add_argument('--notify', metavar='AGENT',
                        help="codex: also send this agent the person-check notice, without the device code (the code "
                             "goes only to this agent's registry coordinators).")
    parser.set_defaults(command=[])
    from csl_secrets_person import add_commands as add_person
    add_person(actions)
