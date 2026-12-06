"""Registry CLI and hub delivery inside the existing bridge connector process."""
import argparse
import json
import logging
import os
import sqlite3
from pathlib import Path
import shlex
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

from csl_bridge_store import BridgeError, contains_findings, decode, encode, identifier, message_header, message_selector, name


URGENT_REASONS = {
    'blocked': 'blocked',
    'approval': 'needs_approval',
    'security': 'security',
    'failure': 'operation_failed',
}


def validate_urgent_reason(args):
    reason = args.reason
    if reason is None or reason in URGENT_REASONS or reason in URGENT_REASONS.values():
        return
    retry = ['csl', 'reply' if args.is_reply else 'send']
    if args.is_reply and args.message_id:
        retry.append(args.message_id)
    for option, attr in (('from', 'source'), ('to', 'to'), ('in-reply-to', 'in_reply_to'),
                         ('id', 'id'), ('nats-config', 'nats_config'), ('hub-config', 'hub_config')):
        if (value := getattr(args, attr, None)) is not None:
            retry.append(f'--{option}={value}')
    for file_id in args.attach:
        retry.append(f'--attach={file_id}')
    if args.again:
        retry.append('--again')
    if args.text is None:
        retry.append(f'--text-file={args.text_file}')
    safe_retry = shlex.join(retry)
    for option, value in (('text', args.text), ('note', args.note)):
        if value is not None:
            safe_retry += (f' --{option}="${{CSL_RETRY_{option.upper()}:?use the original value}}"'
                           if contains_findings(value) else ' ' + shlex.quote(f'--{option}={value}'))
    raise BridgeError('Invalid --reason. Allowed values: ' + ', '.join(URGENT_REASONS) +
                      '\nRetry (set CSL_URGENT_REASON to one of those values): ' + safe_retry +
                      ' --urgent --reason "${CSL_URGENT_REASON:?choose an allowed reason}"')


def frame_message(source, task, session, text):
    # Preserve the deployed durable fingerprint, including replay after a lost Hub ACK.
    # Presentation removes this legacy header at the native/hook boundary.
    body = ''.join('> ' + line if line.lstrip().startswith('[Message ') else line
                   for line in text.splitlines(keepends=True))
    return message_header(source, task, session) + body


SENDER_ROUTES = Path.home() / '.config/csl/sender-routes.json'


def hub_config_path():
    value = os.environ.get('CSL_HUB_CONFIG')
    return Path(value).expanduser() if value else None


def config(path=None):
    from csl_bridge_claude_notify import owned_json
    path = path or hub_config_path()
    if path is None:
        raise FileNotFoundError('Legacy Hub requires an explicit configuration')
    value = owned_json(Path(path).expanduser())
    if not value['url'].startswith('https://'):
        raise BridgeError('Hub requires HTTPS')
    return value


def call(settings, request):
    token_path = Path(settings['token_file']).expanduser()
    descriptor = os.open(token_path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor) as stream:
        info = os.fstat(stream.fileno())
        import stat
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise BridgeError('Machine token must be an owned private regular file')
        token = stream.read(257).strip()
    if len(token) != 64 or any(c not in '0123456789abcdef' for c in token):
        raise BridgeError('Invalid machine token file')
    context = ssl.create_default_context(cafile=str(Path(settings['cafile']).expanduser()))
    response_limit = 65536
    if request.get('action') == 'history':
        response_limit += min(10000, max(1, request.get('last', 5))) * 60000
    request = urllib.request.Request(settings['url'].rstrip('/') + '/v1', encode(request).encode(),
                headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(request, context=context, timeout=10) as response:
            result = decode(response.read(response_limit + 1))
    except urllib.error.HTTPError as error:
        with error:
            result = decode(error.read(65537))
    except (OSError, urllib.error.URLError):
        raise BridgeError('Hub unavailable; envelope outcome may be unknown. Retry the SAME message ID or inspect its receipt.') from None
    if not result.get('ok'):
        raise BridgeError(result.get('error', 'Hub rejected request'))
    return result['data']


def bind(connector, record):
    """Owner-configured hub registration joins an existing native session only."""
    target, session = name(record['name']), identifier(record['session'])
    existing = connector.agents.get(target)
    if existing is not None and existing != session:
        raise BridgeError('Local endpoint differs from registered hub session')
    if existing is None:
        with connector.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES(?,?)', (target, session))
        connector.locks[target] = threading.RLock()
        connector.waiters[target] = 0
        connector.agents[target] = session


def deliver(connector, packet):
    """Called only over owned local IPC by this machine's hub connector."""
    settings = config()
    source, target = packet['source'], packet['target']
    if target['machine'] != settings['machine']:
        raise BridgeError('Envelope belongs to another machine')
    identifier(packet['id']); identifier(source['session']); name(source['name'])
    bind(connector, target)
    peer = 'agent-hub'
    # Hub, not a remote agent, supplies both endpoint pins and the pair decision.
    connector.peers[peer] = {'transport': 'receive-only', 'allow_agents': list(connector.agents),
                            'allow_sources': sorted(set(connector.peers.get(peer, {}).get('allow_sources', [])) | {source['name']}), 'allow_ops': ['mail', 'followup'], 'send_session': True}
    if target['cli'] == 'claude':
        from csl_bridge_mailbox import now
        request = {'version': 1, 'op': 'mail', 'message_version': 1, 'action': 'send',
                   'id': packet['id'], 'source': source['name'], 'target': target['name'],
                   'envelope': {'kind': 'message', 'body': frame_message(source['name'], packet['id'], source['session'], packet['text']),
                                'in_reply_to': None, 'grant_ref': None, 'created_at': packet['created_at'], 'expires_at': None}}
        result = connector.mailbox.incoming(peer, request)
        if result.get('state') == 'persisted':
            from csl_bridge_claude_notify import notify
            try:
                notify(connector.store.home, target['name'], packet['id'])
            except (BridgeError, OSError, ValueError, sqlite3.Error):
                # Persistence is delivery; unavailable native wake leaves hook fallback eligible.
                logging.getLogger(__name__).debug('Native wake unavailable; durable mailbox hook fallback remains eligible')
            return {'state': 'delivered', 'id': packet['id'], 'session': target['session'],
                    'delivery': 'durable mailbox and compact native preview attempted; not a read receipt'}
        return result
    if target['cli'] != 'codex' or connector.client_only:
        raise BridgeError('No native Codex runtime on this delivery home')
    agent, thread = target['name'], target['session']
    with connector.locks[agent]:
        if connector.store.agents().get(agent) != thread:
            raise BridgeError('Local endpoint differs from registered hub session')
        request = {'version': 1, 'op': 'followup', 'id': packet['id'], 'source': source['name'],
                   'session': source['session'], 'target': agent, 'text': packet['text']}
        old = connector.store.native_operation(packet['id'], thread)
        if old:
            if old['peer'] != peer:
                from csl_nats import NATIVE_PEER, ci_completion_fingerprint, same_ci_completion
                if old['peer'] != NATIVE_PEER or packet.get('in_reply_to') is not None:
                    raise BridgeError('Request ID collision; peer differs')
                same_ci_completion(old, ci_completion_fingerprint(source['name'], agent, packet['text']))
                return connector.store.native_delivery(old, packet['id'], thread) or {'state': 'queued'}
            if old['request'] != request:
                raise BridgeError('Request ID collision; content differs')
            if old['state'] != 'pending':
                return old['result'] or {'state': old['state']}
        else:
            from csl_nats import ci_completion_fingerprint, digest_ci_operation
            completion = (ci_completion_fingerprint(source['name'], agent, packet['text'])
                          if packet.get('in_reply_to') is None else None)
            member = digest_ci_operation(connector.store, packet['id'], thread, completion)
            if member:
                return member
        state = connector.current(agent)
        # Active Codex turns accept turn/steer at their next input boundary.
        # Waiting for idle starves recipients that keep working in one turn.
        if state['status'] not in ('idle', 'active'):
            return {'state': 'queued', 'reason': state['status']}
        if old:
            return connector.invoke(peer, request)
        return connector.incoming(peer, request)


def loop(connector):
    from csl_bridge_transport import local_call
    settings = config()
    failures, last_log = 0, 0
    while not connector.stop.is_set():
        try:
            packets = call(settings, {'action': 'pull'})['envelopes']
            for packet in packets:
                try:
                    target = packet['target']
                    home = Path(settings['delivery_homes'][target['cli']]).expanduser()
                    if home == connector.store.home:
                        receipt = deliver(connector, packet)
                    else:
                        receipt = local_call(home, {'local_op': '_hub_delivery', 'packet': packet})
                    if receipt.get('state') == 'delivered':
                        call(settings, {'action': 'ack', 'id': packet['id'], 'receipt': receipt})
                except (BridgeError, OSError, ValueError, KeyError):
                    # One unavailable recipient never blocks other envelopes.
                    continue
            failures = 0
        except (BridgeError, OSError, ValueError):
            failures += 1
            if time.monotonic() - last_log > 60:
                logging.getLogger(__name__).warning('Agent hub unavailable; durable envelopes remain queued')
                last_log = time.monotonic()
        connector.stop.wait(min(30, 2 ** min(failures, 5)) if failures else .5)


def nats_reply_history(nats_config, source, selector):
    from csl_nats import ControlRejected
    from csl_nats_tools import call as nats_call, history

    async def lookup(client):
        return await history(client, message_id=selector)

    try:
        return nats_call(nats_config, source, lookup)['messages']
    except ControlRejected as error:
        if error.code != 'not_found':
            raise
        return []


def reply_parent(args):
    if args.message_id and args.in_reply_to:
        raise BridgeError('Use the positional reply ID or --in-reply-to, not both')
    return message_selector(args.message_id or args.in_reply_to)


def incoming_parent(matches, source, target):
    if len(matches) != 1:
        raise BridgeError('Reply needs one matching message. Use a longer prefix, full ID, or original transport pin.')
    reply, sender, recipient = next(iter(matches))
    if recipient != source or (target and target != sender):
        raise BridgeError('Reply target does not match the original incoming message')
    return sender, identifier(reply)


def visible_parent(matches, source, target):
    if len(matches) != 1:
        raise BridgeError('Reply needs one matching message. Use a longer prefix, full ID, or original transport pin.')
    reply, sender, recipient = next(iter(matches))
    if source not in (sender, recipient):
        raise BridgeError('Reply parent is not visible to the sender')
    return target or (recipient if source == sender else sender), identifier(reply)


def reply_route(nats_config, source, selector, target, hub_ledger):
    try:
        hub = config()
    except FileNotFoundError:
        hub = None
    hub_rows = call(hub, {'action': 'history', 'source': source, 'id': selector})['messages'] if hub is not None else []
    matches = {(row['id'], row['source'], row['target']) for row in hub_rows}
    if hub_rows and len(selector) == 36:
        # The retained Hub parent is authoritative, including for archived copies.
        sender, parent = incoming_parent(matches, source, target)
        return sender, parent, 'hub'
    rows = nats_reply_history(nats_config, source, selector)
    matches.update((row['id'], row['from'], row['to']) for row in rows)
    if hub is not None and not matches and hub_ledger:
        # Explicit Hub-only replies still work after retained history is evicted.
        return target, selector, 'hub'
    if hub_rows:
        sender, parent = incoming_parent(matches, source, target)
        return sender, parent, 'hub'
    sender, parent = visible_parent(matches, source, target)
    return sender, parent, 'nats'


def sender_routes():
    from csl_bridge_claude_notify import owned_json

    try:
        routes = owned_json(SENDER_ROUTES)
    except FileNotFoundError:
        return
    except ValueError:
        raise BridgeError('Invalid CSL sender routing file') from None
    if (not isinstance(routes, dict) or not isinstance(routes.get('senders'), dict)
            or not isinstance(routes.get('nats_recipients'), list)
            or not all(isinstance(value, str) for value in routes['nats_recipients'])):
        raise BridgeError('Invalid CSL sender routing file')
    return routes


def current_claude_session(configs):
    from csl_bridge_claude_notify import owned_json

    if not configs:
        return None
    pid = os.getppid()
    while pid > 1:
        try:
            fields = Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
            parent, start = int(fields[1]), fields[19]
        except (OSError, ValueError, IndexError):
            return None
        sessions = []
        for directory in configs:
            try:
                record = owned_json(directory / 'sessions' / f'{pid}.json')
            except (OSError, ValueError, BridgeError):
                continue
            if (isinstance(record, dict) and record.get('pid') == pid
                    and record.get('procStart') == start and record.get('kind') == 'interactive'):
                sessions.append((directory, record.get('sessionId')))
        if len(sessions) > 1:
            raise BridgeError('Multiple Claude profiles match this process; set CSL_AGENT or use --from')
        if sessions:
            return sessions[0]
        pid = parent
    return None


def infer_agent(bindings, *, allow_sole=True):
    if allow_sole and len(bindings) == 1:
        return next(iter(bindings))
    claude = current_claude_session({entry['claude_config'] for entry in bindings.values()
                                    if entry.get('cli') == 'claude'})
    codex = os.environ.get('CODEX_THREAD_ID')
    matches = []
    for name, entry in bindings.items():
        if entry.get('cli') == 'claude':
            if claude == (entry['claude_config'], entry['session']):
                matches.append(name)
        elif codex is not None and codex == entry['session']:
            matches.append(name)
    if len(matches) > 1:
        raise BridgeError('Multiple NATS agents match this process; set CSL_AGENT or use --from')
    return matches[0] if matches else None


def nats_source(source, path):
    from csl_nats import config as nats_config

    source = source or os.environ.get('CSL_AGENT') or infer_agent(nats_config(path)['agents'])
    if not source:
        raise BridgeError('Set CSL_AGENT or use --from to identify your agent')
    return source


def enrollment_path(value):
    if not isinstance(value, str) or not Path(value).expanduser().is_absolute():
        raise BridgeError('CSL sender routing needs an absolute NATS configuration path')
    return Path(value).expanduser()


def local_enrollment(source, routes, *, preserve_hub_default=False):
    if routes is None:
        return
    source = source or os.environ.get('CSL_AGENT')
    if not source and routes['senders']:
        from csl_nats import config as nats_config

        bindings = {}
        settings = {}
        for name, value in routes['senders'].items():
            path = enrollment_path(value)
            if path not in settings:
                settings[path] = nats_config(path)['agents']
            if name not in settings[path]:
                raise BridgeError(f'NATS enrollment has no binding for {name}')
            bindings[name] = settings[path][name]
        source = infer_agent(bindings, allow_sole=not preserve_hub_default)
        if source is None and preserve_hub_default:
            try:
                source = config().get('agent')
            except FileNotFoundError:
                if len(bindings) == 1:
                    source = next(iter(bindings))
        if source is None:
            raise BridgeError('Set CSL_AGENT or use --from to identify your agent')
    if not source:
        try:
            source = config().get('agent')
        except FileNotFoundError:
            return
    if source not in routes['senders']:
        return
    return source, enrollment_path(routes['senders'][source]), routes['nats_recipients']


def select_sender_route(args):
    enrollment = local_enrollment(args.source, sender_routes(), preserve_hub_default=True)
    if enrollment is None:
        return
    args.source, nats_config, enrolled = enrollment
    source = args.source
    transport = 'nats' if args.to in enrolled else 'hub'
    if args.is_reply:
        hub_ledger = bool(args.in_reply_to and args.to and args.to not in enrolled)
        args.to, selector, transport = reply_route(nats_config, source, reply_parent(args),
                                                  args.to, hub_ledger)
        args.message_id, args.in_reply_to = selector, None
    elif transport == 'hub':
        try:
            config()
        except FileNotFoundError:
            # NATS-only installations let the controller resolve the target.
            transport = 'nats'
    if transport == 'nats':
        args.nats_config = nats_config
    elif args.is_reply:
        args.message_id, args.in_reply_to = None, args.message_id
    print(f'transport={transport}', file=sys.stderr)
    return True


def resolve_pinned_nats_reply(args):
    selector = reply_parent(args)
    if not args.to or len(selector) != 36:
        source = args.source or os.environ.get('CSL_AGENT')
        rows = nats_reply_history(args.nats_config, source, selector)
        matches = {(row['id'], row['from'], row['to']) for row in rows}
        args.to, selector = visible_parent(matches, source, args.to)
    args.message_id, args.in_reply_to = selector, None


def _execute(args):
    if args.hub_action == 'move':
        if args.move_config is not None:
            from csl_move_operator import execute
            return execute(args)
        if getattr(args, 'retain_secret_findings', False):
            raise BridgeError('--retain-secret-findings requires the configured direct SSH move')
        if args.owner_creds or args.delegate_creds or args.confirm_target_closed:
            raise BridgeError('Direct move credentials require --move-config')
    if args.hub_action == 'pairs' and (args.pair_action or args.mesh or args.each or args.with_):
        from csl_agents_ops import pairs_command
        return pairs_command(args)
    if args.hub_action == 'pairs' and (args.owner_creds or args.delegate_creds):
        raise BridgeError('Listing pairs uses your own enrollment; drop --owner-creds/--delegate-creds')
    if args.hub_action in ('coordinator', 'role', 'doctor', 'open'):
        import csl_agents_ops
        return getattr(csl_agents_ops, args.hub_action + '_command')(args)
    if args.hub_action in ('status', 'list') and (args.owner_creds or args.delegate_creds or args.team
                                                  or args.machine):
        from csl_agents_ops import status_command
        return status_command(args)
    if args.hub_action == 'fork':
        from csl_agents_fork import execute
        return execute(args)
    if args.hub_action in ('onboard', 'offboard', 'rebind'):
        from csl_nats_enrollment import execute
        return execute(args)
    if args.hub_action == 'check' and args.owner_creds:
        from csl_nats_check import owner_check
        return owner_check(args)
    hub_config = getattr(args, 'hub_config', None)
    if args.hub_action == 'list':
        args.hub_action = 'status'
    nats_tool = ((args.hub_action == 'status' and hub_config is None and getattr(args, 'owner', None) is None)
                 or args.hub_action in ('versions', 'close', 'complete', 'put', 'fetch', 'pairs', 'latest', 'watch',
                                        'expect', 'move', 'check', 'delivery'))
    dual_tool = args.hub_action in ('history', 'allow', 'deny')
    if nats_tool or dual_tool or args.hub_action == 'status':
        if args.nats_config is not None and hub_config is not None:
            raise BridgeError('Choose either --nats-config or --hub-config')
        if (nats_tool or dual_tool) and args.nats_config is None and hub_config is None:
            routes = sender_routes()
            if enrollment := local_enrollment(args.source, routes):
                args.source, args.nats_config, _ = enrollment
            elif nats_tool or routes is None:
                if legacy_config := os.environ.get('CSL_NATS_CONFIG'):
                    args.nats_config = Path(legacy_config)
    if nats_tool or (dual_tool and args.nats_config):
        from csl_nats_tools import command
        return command(args)
    if args.hub_action == 'history':
        if getattr(args, 'agreed', False):
            raise BridgeError('--agreed requires NATS history')
        if args.since is not None:
            raise BridgeError('--since requires NATS history')
    if args.hub_action == 'send':
        validate_urgent_reason(args)
        if args.id and not args.source and (args.nats_config is not None or hub_config is not None):
            raise BridgeError('Use --id with the original --from sender from the printed retry_from option')
        if args.nats_config is not None:
            args.source = nats_source(args.source, args.nats_config)
            if args.is_reply:
                resolve_pinned_nats_reply(args)
        if args.nats_config is None and hub_config is None:
            if args.id:
                raise BridgeError('Use --id with the original --nats-config or --hub-config path printed for the send')
            if not select_sender_route(args) and hub_config_path() is None:
                if env_config := os.environ.get('CSL_NATS_CONFIG'):
                    args.nats_config = Path(env_config)
                    args.source = nats_source(args.source, args.nats_config)
                    if args.is_reply:
                        resolve_pinned_nats_reply(args)
        flag = '--nats-config' if args.nats_config is not None else '--hub-config'
        path = args.nats_config or hub_config or hub_config_path()
        if path is None:
            raise BridgeError('No NATS enrollment for this sender; use --from or --nats-config')
        path = path.expanduser().absolute()
        print('retry_pin=' + shlex.join((flag, str(path))), file=sys.stderr)
    if getattr(args, 'nats_config', None):
        from csl_nats import send_command
        return send_command(args)
    if getattr(args, 'urgent', False) or getattr(args, 'now', False) or getattr(args, 'reason', None):
        raise BridgeError('Urgency options require --nats-config')
    if args.hub_action == 'send' and args.note is not None:
        raise BridgeError('--note requires NATS messaging')
    if args.hub_action == 'send' and (args.task or args.agreed is not None):
        raise BridgeError('Message purpose options require --nats-config')
    if getattr(args, 'attach', []):
        raise BridgeError('Attachments require --nats-config')
    settings = config(hub_config)
    request = {'action': args.hub_action}
    if args.hub_action == 'register':
        request.update({key: getattr(args, key) for key in ('name', 'session', 'cli', 'machine')})
        if args.owner is not None:
            request['owner'] = args.owner
    elif args.hub_action in ('allow', 'deny'):
        request.update(source=args.pair_a, target=args.pair_b, both=args.both)
    elif args.hub_action in ('show', 'remove'):
        request['name'] = args.name
    elif args.hub_action in ('send',):
        from csl_bridge import reviewed_text
        source = args.source or os.environ.get('CSL_AGENT') or settings.get('agent')
        if not source:
            raise BridgeError('Set CSL_AGENT or use --from to identify your sender')
        reply = getattr(args, 'message_id', None) or getattr(args, 'in_reply_to', None)
        target = args.to
        if getattr(args, 'message_id', None):
            if args.in_reply_to:
                raise BridgeError('Use the positional reply ID or --in-reply-to, not both')
            rows = call(settings, {'action': 'history', 'source': source, 'id': reply})['messages']
            if len(rows) != 1 or rows[0]['target'] != source:
                raise BridgeError('Reply requires one retained incoming message; use --to and --in-reply-to for older messages')
            if target and target != rows[0]['source']:
                raise BridgeError('Reply target does not match original sender')
            target, reply = rows[0]['source'], rows[0]['id']
        if not target or (getattr(args, 'is_reply', False) and not reply):
            raise BridgeError('Reply requires a message ID; send requires --to')
        request.update(source=source, target=target, id=args.id or str(uuid.uuid4()),
                       text=(reviewed_text(args.text_file, False) if args.text is None else args.text),
                       in_reply_to=reply)
        if args.text is not None:
            if contains_findings(args.text):
                raise BridgeError('Possible secrets detected; select redacted text before sending')
        # Print the ID before networking: unknown outcomes are retried with this ID.
        print('message_id=' + request['id'], file=sys.stderr)
        print('retry_from=' + shlex.join(('--from', source)), file=sys.stderr)
        if reply:
            print('retry_reply=' + shlex.join(('--in-reply-to', reply, '--to', target)), file=sys.stderr)
    elif args.hub_action == 'history':
        if not (args.message_id or args.partner):
            raise BridgeError('History requires --with, --id or NATS --since')
        source = args.source or os.environ.get('CSL_AGENT') or settings.get('agent')
        if not source:
            raise BridgeError('Set CSL_AGENT or use --from to identify your history endpoint')
        request.update(source=source)
        if args.last is not None:
            request['last'] = args.last
        request['id' if args.message_id else 'with'] = args.message_id or args.partner
    elif args.hub_action == 'receipt':
        request['id'] = args.id
    if args.hub_action in ('show', 'list', 'status') and args.owner is not None:
        request['owner'] = args.owner
    print(encode(call(settings, request)))


def execute(args):
    try:
        _execute(args)
    except (BridgeError, OSError, KeyError) as error:
        raise SystemExit('CSL agents: ' + str(error)) from None


def add_commands(subparsers, _):
    from csl_nats_tools import add_options
    parser = subparsers.add_parser('agents', help='Owner-approved cross-machine agent registry and directed approvals.')
    parser.add_argument('--hub-config', type=Path)
    sub = parser.add_subparsers(dest='hub_action', required=True)
    from csl_nats_enrollment import add_commands as add_enrollment
    add_enrollment(sub)
    from csl_agents_fork import add_command as add_fork
    add_fork(sub)
    register = sub.add_parser('register')
    for key in ('name', 'session', 'machine'):
        register.add_argument('--' + key, required=True)
    register.add_argument('--cli', choices=('codex', 'claude'), required=True)
    register.add_argument('--owner', help='Coordinator agent name (admin machine only).')
    for action in ('show', 'remove'):
        command = sub.add_parser(action)
        command.add_argument('name')
        if action == 'show':
            command.add_argument('--owner')
    sub.add_parser('permissions')
    for action in ('allow', 'deny'):
        pair = sub.add_parser(action)
        add_options(pair)
        pair.add_argument('pair_a', metavar='A')
        pair.add_argument('pair_b', metavar='B')
        pair.add_argument('--both', action='store_true', help='Update both directions on the legacy Hub.')
    pairs = sub.add_parser('pairs', help='List pairs you manage.')
    add_options(pairs)
    pairs.add_argument('--pending', action='store_true')
    delivery = sub.add_parser('delivery', help='Set an agent delivery mode and read it back.')
    add_options(delivery)
    delivery.add_argument('name', metavar='AGENT')
    delivery.add_argument('delivery', metavar='immediate|grouped:N')
    delivery.add_argument('--delegate-creds', type=Path)
    from csl_agents_ops import add_commands as add_ops, add_pair_shapes
    add_pair_shapes(pairs)
    add_ops(sub)
    latest = sub.add_parser('latest', help='Show the latest message for one or all counterparts.')
    add_options(latest)
    latest.add_argument('name', nargs='?', help='Show only this counterpart.')
    check = sub.add_parser('check', help='Check agent delivery without starting a model turn.')
    add_options(check)
    check.add_argument('--owner-creds', type=Path, help='Use the machine-local owner credential for fleet-wide checks.')
    selection = check.add_mutually_exclusive_group()
    selection.add_argument('--machine')
    selection.add_argument('--agent')
    move = sub.add_parser('move', help='Request approval to move an agent to another machine.')
    add_options(move)
    move.add_argument('name')
    move.add_argument('--to', required=True, metavar='MACHINE')
    move.add_argument('--now-if-idle', action='store_true')
    move.add_argument('--id', help='Reuse this operation UUID to retry the same move request.')
    move.add_argument('--move-config', type=Path, help='Use the owner-configured direct move route from the laptop.')
    move.add_argument('--confirm-target-closed', action='store_true',
                      help='Resume rollback after closing the exact owner-opened laptop target.')
    move.add_argument('--retain-secret-findings', action='store_true',
                      help='Retain scanner findings for this audited, direct SSH move only.')
    authority = move.add_mutually_exclusive_group()
    authority.add_argument('--owner-creds', type=Path)
    authority.add_argument('--delegate-creds', type=Path)
    watch = sub.add_parser('watch', help='Create, list or cancel one-shot promise reminders.')
    add_options(watch)
    mode = watch.add_mutually_exclusive_group(required=True)
    mode.add_argument('--agent')
    mode.add_argument('--list', action='store_true')
    mode.add_argument('--cancel', metavar='ID')
    watch.add_argument('--after', metavar='DURATION')
    watch.add_argument('--note')
    expect = sub.add_parser('expect', help='Temporarily omit a worker from your team status.')
    add_options(expect)
    expect.add_argument('agent')
    expectation = expect.add_mutually_exclusive_group(required=True)
    expectation.add_argument('--reason')
    expectation.add_argument('--clear', action='store_true')
    expect.add_argument('--until', metavar='RFC3339')
    for action in ('send', 'reply'):
        send = subparsers.add_parser(action, help='Send a durable envelope and wake its registered recipient.')
        send.add_argument('--from', dest='source')
        send.add_argument('--to', required=action == 'send')
        body = send.add_mutually_exclusive_group()
        body.add_argument('--text-file', type=Path, default=Path('-'))
        body.add_argument('--text')
        send.add_argument('--id', help='Message UUID. Requires the original config pin and --from sender.')
        route = send.add_mutually_exclusive_group()
        route.add_argument('--hub-config', type=Path)
        route.add_argument('--nats-config', type=Path)
        send.add_argument('--attach', action='append', default=[], metavar='FILE_ID')
        purpose = send.add_mutually_exclusive_group()
        purpose.add_argument('--urgent', action='store_true', help='Deliver immediately with an urgent reason.')
        purpose.add_argument('--dialog', '--now', dest='now', action='store_true',
                             help='Live conversation: questions, asking for something, decisions; anything needing an immediate answer. Delivers immediately in either direction.')
        purpose.add_argument('--task', action='store_true', help='Normal implementation work on a tracked task list (the default); also returns a dialog reply to task delivery.')
        send.add_argument('--agreed', metavar='SUMMARY', help='Record a one-line decision on a dialog message.')
        send.add_argument('--reason', help='Urgent reason: blocked, approval, security, or failure.')
        send.add_argument('--note', help='Include a note above the message shown to the recipient.')
        send.add_argument('--again', action='store_true', help='Send a fresh message even if the body was sent in the last minute.')
        if action == 'reply':
            send.add_argument('message_id', nargs='?',
                              help='Full message UUID or a unique prefix of 8+ characters.')
            send.add_argument('--in-reply-to')
        send.set_defaults(func=execute, hub_action='send', is_reply=action == 'reply')
    history = sub.add_parser('history', help='Read your retained pair history (CSL_AGENT identifies you).')
    selection = history.add_mutually_exclusive_group()
    selection.add_argument('--with', dest='partner')
    selection.add_argument('--id', dest='message_id')
    history.add_argument('--agreed', action='store_true', help='List decisions recorded in your dialog history.')
    add_options(history)
    history.add_argument('--hub-config', dest='hub_config', type=Path, default=argparse.SUPPRESS)
    history.add_argument('--last', type=int)
    history.add_argument('--since', help='RFC3339 timestamp or duration such as 2h or 30m.')
    subparsers.add_parser('history', parents=[history], add_help=False,
                          help='Read retained agent message history.').set_defaults(func=execute, hub_action='history')
    for action in ('status', 'versions', 'close', 'complete'):
        control = sub.add_parser(action, aliases=['list'] if action == 'status' else [])
        add_options(control)
        if action == 'status':
            control.add_argument('--owner', help='Filter current Hub agents by coordinator.')
            from csl_agents_ops import add_status_options
            add_status_options(control)
        if action in ('close', 'complete'):
            control.add_argument('--with', dest='partner', required=action == 'close')
        if action == 'complete':
            control.add_argument('--task')
    put = subparsers.add_parser('put', help='Upload a file to NATS with an explicit recipient ACL.')
    add_options(put)
    put.add_argument('path', type=Path)
    put.add_argument('--to', action='append', default=[])
    put.set_defaults(func=execute, hub_action='put')
    fetch = subparsers.add_parser('fetch', help='Fetch and verify a NATS file by its SHA-256 ID.')
    add_options(fetch)
    fetch.add_argument('id')
    fetch.add_argument('--out', type=Path)
    fetch.set_defaults(func=execute, hub_action='fetch')
    receipt = sub.add_parser('receipt'); receipt.add_argument('id')
    parser.set_defaults(func=execute)


def serve_main():
    from csl_agent_hub import Hub, server
    parser = argparse.ArgumentParser()
    for key in ('database', 'machines', 'certificate', 'key'):
        parser.add_argument('--' + key, required=True)
    parser.add_argument('--bind', default='127.0.0.1'); parser.add_argument('--port', type=int, default=443)
    parser.add_argument('--ssh-port', type=int)
    parser.add_argument('--history-retention', type=int, default=200)
    args = parser.parse_args()
    hub = Hub(args.database, json.loads(Path(args.machines).read_text()), args.history_retention)
    server(hub, (args.bind, args.port), args.certificate, args.key, args.ssh_port).serve_forever()


if __name__ == '__main__':
    serve_main()
