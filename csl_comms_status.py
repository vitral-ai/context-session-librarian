"""Delivery diagnosis and safe local rendering of recovery commands."""

import asyncio
from contextlib import closing
from datetime import datetime
import json
import shlex
import sqlite3
import time

from csl_agents_ops import printable, safe_cwd
from csl_bridge_store import BridgeError, identifier

REASONS = {
    'expired': 'credentials expired',
    'credentials_expired': 'credentials expired',
    'no_current_issuance': 'no current issuance',
    'agent_not_loaded': 'window closed',
    'duplicate_session': 'duplicate session',
    'no_live_window': 'no live window',
    'reopen_required': 'Claude turn owner unknown',
    'adapter_down': 'adapter down',
    'revoked': 'revoked',
    'hierarchy_instructions_missing': 'hierarchy instructions missing',
    'request_unconfirmed': 'check unconfirmed',
    'no_ack': 'delivery ACK missing',
    'no_reply': 'check result missing',
}


def open_command(row):
    """Use structured registration and machine-local path facts only."""
    try:
        session = identifier(row['session'])
    except (BridgeError, KeyError, TypeError, ValueError):
        return None
    cwd = safe_cwd(row.get('cwd'))
    if not cwd:
        return None
    provider = row.get('cli')
    if provider == 'codex':
        socket = safe_cwd(row.get('runtime_socket'))
        if not socket:
            return None
        from csl_move_target import target_command

        args = target_command('codex', session, cwd, runtime=socket)
    elif provider == 'claude':
        args = ['claude', '--resume', session, '--dangerously-skip-permissions']
        profile = safe_cwd(row.get('claude_config'))
        if profile:
            return (f'cd -- {shlex.quote(cwd)} && CLAUDE_CONFIG_DIR={shlex.quote(profile)} '
                    + shlex.join(args))
    else:
        return None
    return f'cd -- {shlex.quote(cwd)} && {shlex.join(args)}'


def diagnosis(row, probe, owner_options):
    """Combine trusted credential facts with native delivery checks."""
    credential = row.get('credential_state')
    if credential == 'revoked':
        reason = credential
    elif probe.get('state') == 'replied':
        return ('OK', '-', '-')
    else:
        reason = probe.get('step') or credential or 'request_unconfirmed'
    fix = shlex.join(['csl', 'comms', 'fix', row['name'], *owner_options])
    if reason in ('agent_not_loaded', 'no_live_window'):
        fix = open_command(row) or 'Open the registered session on this machine. Its folder or socket is unavailable.'
    elif reason == 'duplicate_session':
        fix = duplicate_remedy(row.get('verified_native_window'))
    elif reason == 'reopen_required':
        command = open_command(row)
        fix = ('Close all windows for this registered session, then reopen it once. '
               + (command or 'Use its configured folder and Claude profile.'))
    elif reason == 'revoked':
        fix = 'Owner approval and a new invite are required.'
    return ('failed', REASONS.get(reason, 'delivery check failed'), fix)


def duplicate_remedy(evidence):
    from csl_native_window import locator_text

    if isinstance(evidence, dict) and isinstance(evidence.get('windows'), list):
        windows = {window['pid']: label for window in evidence['windows'] if (label := locator_text(window))}
        if len(windows) >= 2:
            try:
                observed = datetime.fromisoformat(evidence['observed_at'])
                timestamp = f' at {observed.isoformat()}' if observed.utcoffset() is not None else ''
            except (KeyError, ValueError, TypeError):
                timestamp = ''
            return (f'Check the current windows and keep one open. Last observed{timestamp}: '
                    + ', '.join(windows.values()) + '.')
    return 'Keep one window open for this session and close the duplicate.'


def verified_window(row, step, local, remote):
    """Apply legacy locators only when an exact current host binding corroborates them."""
    sessions = row.get('sessions')
    sessions = {value for value in sessions if isinstance(value, str)} if isinstance(sessions, list) else set()
    binding = {source['session'] for source in (local, remote) if isinstance(source.get('session'), str)}
    if len(binding) > 1:
        return None
    candidates = row.get('native_windows')
    candidates = ([item for item in candidates if isinstance(item, dict) and item.get('legacy') is not True
                   and isinstance(item.get('session'), str) and item['session'] in sessions]
                  if isinstance(candidates, list) else [])
    legacy = row.get('legacy_native_window')
    if (len(binding) == 1 and isinstance(legacy, dict) and legacy.get('legacy') is True
            and isinstance(legacy.get('session'), str) and legacy['session'] in binding
            and legacy['session'] not in sessions):
        candidates.append(legacy)
    match = [item for item in candidates if item.get('state') == step
             and (not binding or item['session'] in binding)]
    return match[0] if len(match) == 1 else None


def credential_expiry(row, now):
    if row['credential_state'] == 'revoked':
        return '-'
    expiry = row.get('installed_credential_expiry')
    prefix = ''
    if type(expiry) is not int:
        try:
            issued = datetime.fromisoformat(row['latest_issued_expiry'])
            if issued.utcoffset() is None:
                return '-'
            expiry = issued.timestamp()
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            return '-'
        prefix = 'issued '
    remaining_hours = (expiry - now) / 3600
    if remaining_hours <= 0:
        return prefix + 'expired'
    if remaining_hours < 0.1:
        return prefix + 'expires in <0.1h'
    return prefix + f'expires in {remaining_hours:.1f}h'


def print_rows(rows):
    header = ('AGENT', 'MACHINE', 'DELIVERY', 'REASON', 'CREDENTIAL', 'FIX')
    clean = [header] + [tuple(map(printable, row)) for row in rows]
    widths = [max(len(row[index]) for row in clean) for index in range(len(header) - 1)]
    for row in clean:
        left = '  '.join(value.ljust(width) for value, width in zip(row, widths))
        print(left + '  ' + row[-1])



async def inventory(client, selected_machine):
    from csl_nats import agent_name
    from csl_nats_enrollment import machine

    request = {'action': 'comms-status'}
    if selected_machine:
        request['machine'] = machine(selected_machine)
    result = await client.request('ctl.admin', request)
    rows = result.get('agents')
    if not isinstance(rows, list):
        raise BridgeError('Invalid comms inventory')
    names = set()
    for row in rows:
        try:
            name = agent_name(row['name'], registration=True)
            label = machine(row['machine'])
            if (name in names or (selected_machine and label != selected_machine)
                    or row['credential_state'] not in ('current_issuance', 'no_current_issuance', 'revoked')):
                raise ValueError
        except (BridgeError, KeyError, TypeError, ValueError):
            raise BridgeError('Invalid comms inventory binding') from None
        names.add(name)
    return sorted(rows, key=lambda row: (row['machine'], row['name']))


def local_facts(settings, row):
    from csl_bridge_rpc import Runtime, RuntimeRejected, RuntimeUnavailable
    from csl_nats import private_file

    configured = settings['agents'].get(row['name'])
    if not configured or configured.get('cli', 'codex') != row['cli']:
        return {}
    session = configured.get('session')
    if not session:
        return {}
    facts = {'session': session}
    try:
        if row['cli'] == 'claude':
            from csl_bridge_claude_notify import endpoint, session_directory

            profile = configured['claude_config']
            facts['claude_config'] = str(profile)
            live = endpoint(profile, session, missing_ok=True)
            facts['cwd'] = live[0].get('cwd') if live else session_directory(profile, session)
        else:
            database = private_file(settings['connector_home'] / 'bridge.sqlite')
            with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as db:
                if db.execute('SELECT thread FROM agents WHERE name=?', (row['name'],)).fetchone() != (session,):
                    return {}
                entry = db.execute("SELECT value FROM config WHERE key='runtime_socket'").fetchone()
            if entry:
                socket = safe_cwd(json.loads(entry[0]))
                facts['runtime_socket'] = socket
                if socket:
                    with closing(Runtime(socket)) as runtime:
                        thread = runtime.call('thread/read', {'threadId': session, 'includeTurns': False})['thread']
                    if thread.get('id') == session:
                        facts['cwd'] = thread.get('cwd')
    except (BridgeError, OSError, KeyError, ValueError, RuntimeRejected, RuntimeUnavailable, sqlite3.Error):
        pass
    return facts


async def inspect_target(client, row):
    from csl_nats import ControlRejected

    try:
        result = await client.request('ctl.admin', {'action': 'inspect', 'name': row['name']}, timeout=8)
    except (ControlRejected, OSError, TimeoutError):
        return {}
    if (result.get('name') != row['name'] or result.get('machine') != row['machine']
            or result.get('cli') != row['cli']):
        return {}
    details = result.get('inspect')
    if not isinstance(details, dict):
        return {}
    return {key: details.get(key) for key in ('session', 'cwd', 'runtime_socket', 'claude_config')}


def verified_resume(row, local, remote):
    """Choose one complete tuple; competing sources may only corroborate it."""
    fields = ('session', 'cwd', 'runtime_socket' if row['cli'] == 'codex' else 'claude_config')
    candidates = [source for source in (local, remote) if source.get('session')]
    sessions = row.get('sessions')
    if (not isinstance(sessions, list) or not candidates
            or any(source['session'] not in sessions for source in candidates)):
        return {}
    if len(candidates) == 2 and any(
        local.get(key) and remote.get(key) and local[key] != remote[key] for key in fields
    ):
        return {}
    for source in candidates:
        if all(source.get(key) for key in fields) and open_command({**row, **source}):
            return {key: source[key] for key in fields}
    return {}


def owner_options(args):
    if delegate := getattr(args, 'delegate_creds', None):
        return ['--nats-config', str(args.nats_config), '--delegate-creds', str(delegate)]
    return ['--nats-config', str(args.nats_config), '--owner-creds', str(args.owner_creds)]


async def check_rows(client, rows, settings):
    from csl_nats_check import check
    from csl_nats_renewal import current_claims

    slots = asyncio.Semaphore(8)

    async def one(row):
        name = row['name']
        configured = settings['agents'].get(name)
        row = dict(row)
        sessions = row.get('sessions')
        local_machine_matches = False
        if (configured and row['credential_state'] != 'revoked'
                and configured.get('cli', 'codex') == row['cli']):
            try:
                claim = current_claims(configured['credentials'])
                metadata = claim.get('nats')
                tags = metadata.get('tags') if isinstance(metadata, dict) else None
                machine_tags = ([tag for tag in tags if isinstance(tag, str) and tag.startswith('machine:')]
                                if isinstance(tags, list) else [])
                if claim['name'] == name and machine_tags == ['machine:' + row['machine']]:
                    local_machine_matches = True
                    if isinstance(sessions, list) and configured.get('session') in sessions:
                        row['installed_credential_expiry'] = claim['exp']
            except (BridgeError, OSError, KeyError):
                pass
        if row['cli'] == 'none' or row['credential_state'] == 'revoked':
            return row, {}
        async with slots:
            result = await check(client, agent=name, owner=True)
            probe = result['agents'][0]
            step = probe.get('step')
            if step in ('agent_not_loaded', 'no_live_window', 'duplicate_session', 'reopen_required'):
                local, remote = await asyncio.gather(
                    asyncio.to_thread(local_facts, settings, row), inspect_target(client, row))
                if step != 'duplicate_session':
                    resume_local = {} if step == 'reopen_required' and not local_machine_matches else local
                    row.update(verified_resume(row, resume_local, remote))
                if step == 'duplicate_session':
                    row['verified_native_window'] = verified_window(
                        row, step, local if local_machine_matches else {}, remote)
        if probe.get('step') == 'adapter_down' and row['credential_state'] == 'no_current_issuance':
            probe = dict(probe, step='no_current_issuance')
        return row, probe

    return await asyncio.gather(*(one(row) for row in rows))


def status_command(args):
    from csl_comms import list_channel_requests, run_actor
    from csl_nats import config

    if not args.owner_creds:
        if args.machine:
            raise SystemExit('The machine filter requires the owner credential.')
        records = run_actor(args, list_channel_requests)
        print_channel_requests(records)
        return
    if not args.nats_config:
        raise SystemExit('Owner operations require --nats-config.')
    settings = config(args.nats_config, quarantine=True)

    async def status(client):
        channels = None
        rows = await inventory(client, args.machine)
        if getattr(client, 'comms_channel_requests_v1', False) is True:
            channels = await list_channel_requests(client, owner=True)
            if args.machine:
                names = {row['name'] for row in rows}
                channels = [item for item in channels if names.intersection((item['a'], item['b']))]
        return await check_rows(client, rows, settings), channels

    results, channels = run_actor(args, status)
    print_status(results, owner_options(args))
    if channels is not None:
        print_channel_requests(channels)


def print_channel_requests(records):
    if not records:
        print('No pending channel requests.')
        return
    print('Pending channel requests')
    for row in records:
        print(f"{row['request_id']}  {row['created_by']} -> {row['recipient']}  expires {row['expires_at']}")


def print_status(results, options):
    now = time.time()
    records = []
    for row, probe in results:
        delivery, reason, fix = (('-', 'no native receiver', '-') if row['cli'] == 'none'
                                 else diagnosis(row, probe, options))
        records.append((row['name'], row['machine'], delivery, reason, credential_expiry(row, now), fix))
    print_rows(records)


def fix_command(args):
    from csl_comms import run_owner
    from csl_comms_reissue import reissue
    from csl_nats import ControlRejected, agent_name, config

    if bool(args.name) == args.all:
        raise SystemExit('Give one agent name or --all')
    selected = agent_name(args.name, registration=True) if args.name else None
    settings = config(args.nats_config, quarantine=True)

    async def fix(client):
        rows = [row for row in await inventory(client, None) if selected is None or row['name'] == selected]
        if not rows:
            raise BridgeError('No registered agent matches the requested name')
        repaired, refused = [], set()
        for row in rows:
            name = row['name']
            local = settings['agents'].get(name)
            if local is None or row['credential_state'] == 'revoked' or row['cli'] == 'none':
                continue
            if local.get('cli', 'codex') != row['cli']:
                continue
            try:
                if await reissue(client, local['credentials'], settings['tenant'], name, row['machine']):
                    repaired.append(name)
            except (BridgeError, OSError, TimeoutError):
                refused.add(name)
        results = await check_rows(client, rows, settings)
        # The machine doctor can restart a registered receiver task through
        # its existing supervisor. It does not stop other machines or units.
        retry = []
        for row, probe in results:
            if probe.get('step') != 'adapter_down':
                continue
            try:
                await client.request('ctl.admin', {'action': 'doctor', 'name': row['name']}, timeout=12)
            except (ControlRejected, TimeoutError, OSError):
                continue
            retry.append(row)
        if retry:
            updates = {row['name']: (row, probe) for row, probe in await check_rows(client, retry, settings)}
            results = [updates.get(row['name'], (row, probe)) for row, probe in results]
        return repaired, refused, results

    if delegate := getattr(args, 'delegate_creds', None):
        from types import SimpleNamespace

        from csl_agents_ops import delegate_session
        from csl_nats import run_cli

        async def fix_delegated(client):
            async def request(operation, body, **options):
                if operation != 'ctl.admin':
                    raise BridgeError('Unsupported delegated repair operation')
                return await client.request('delegated', body, **options)

            return await fix(SimpleNamespace(request=request))

        repaired, refused, results = run_cli(delegate_session(args.nats_config, delegate, fix_delegated))
    else:
        repaired, refused, results = run_owner(args, fix)
    if repaired:
        print('reissued: ' + ', '.join(repaired))
    print_status(results, owner_options(args))
    if refused:
        print('reissue unconfirmed: ' + ', '.join(sorted(refused)))
    if refused or any(row['cli'] != 'none' and probe.get('state') != 'replied' for row, probe in results):
        raise SystemExit(3)


def add_status_and_fix(actions):
    from pathlib import Path

    from csl_comms import add_actor_options

    status = actions.add_parser('status', help='Show pending requests or check fleet delivery as owner.')
    status.add_argument('--machine')
    add_actor_options(status)
    status.set_defaults(func=status_command)
    fix = actions.add_parser('fix', help='Repair eligible communications and recheck delivery.')
    fix.add_argument('name', nargs='?', metavar='NAME')
    fix.add_argument('--all', action='store_true')
    fix.add_argument('--nats-config', type=Path, required=True)
    authority = fix.add_mutually_exclusive_group(required=True)
    authority.add_argument('--owner-creds', type=Path)
    authority.add_argument('--delegate-creds', type=Path)
    fix.set_defaults(func=fix_command)
