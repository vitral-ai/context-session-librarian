"""Slice 5 item 7: one-command comms operations (`csl agents pairs` shapes, `coordinator`).

Each command does all its steps over one control connection and prints one
result line per change. Authority, in order: `--owner-creds` (owner route),
`--delegate-creds` (comms-orchestrator's delegated route), else the caller's
own enrolled agent (a coordinator acting on its own team).
"""
from itertools import combinations
import os
from pathlib import Path

from csl_bridge_store import BridgeError, encode


def names(value):
    from csl_nats import agent_name

    items = [part.strip() for part in value.split(',') if part.strip()]
    if not items:
        raise BridgeError('Give at least one agent name')
    return [agent_name(item, registration=True) for item in items]


def pair_list(args):
    """Expand the requested shape into unique unordered pairs, in a stable order."""
    pairs = []
    if args.pair_a or args.pair_b:
        if not (args.pair_a and args.pair_b):
            raise BridgeError('Give two agents: pairs allow|deny A B')
        pairs.append((args.pair_a, args.pair_b))
    if args.mesh:
        members = names(args.mesh)
        if len(members) < 2:
            raise BridgeError('--mesh needs at least two agents')
        pairs.extend(combinations(members, 2))
    if args.each or args.with_:
        if not (args.each and args.with_):
            raise BridgeError('--each and --with go together')
        pairs.extend((a, b) for a in names(args.each) for b in names(args.with_))
    seen, unique = set(), []
    for a, b in pairs:
        from csl_nats import agent_name

        a, b = agent_name(a, registration=True), agent_name(b, registration=True)
        key = frozenset((a, b))
        if a == b or key in seen:
            continue
        seen.add(key)
        unique.append((a, b))
    if not unique:
        raise BridgeError('No pairs to change')
    return unique


async def owner_session(path, credentials, operation):
    from csl_nats_enrollment import with_owner

    return await with_owner(path, credentials, operation)


async def delegate_session(path, credentials, operation):
    from nats.errors import Error

    from csl_nats import Client, close_best_effort, config, private_file

    settings = config(path, load_agents=False)
    source = 'comms-orchestrator'
    settings['agents'][source] = {'credentials': private_file(credentials)}
    prefix = f"_INBOX.csl.{settings['tenant']}.delegated.{source}"
    for server in settings['servers']:
        try:
            client = await Client.connect(settings, source, server=server, inbox_prefix=prefix)
        except (Error, OSError):
            continue
        try:
            return await operation(client)
        finally:
            await close_best_effort(client.connection)
    raise BridgeError('Could not connect to the delegated control route')


def route(args):
    """Return (kind, runner) where runner(operation) runs operation(client, send)."""
    from csl_nats import run_cli
    from csl_nats_enrollment import OWNER_TIMEOUT

    owner, delegate = getattr(args, 'owner_creds', None), getattr(args, 'delegate_creds', None)
    if owner or delegate:
        if not args.nats_config:
            raise BridgeError('--owner-creds and --delegate-creds need --nats-config')
        if owner:
            async def run(operation):
                return await owner_session(args.nats_config, owner,
                                           lambda client: operation(client, lambda body: client.request(
                                               'ctl.admin', body, timeout=OWNER_TIMEOUT)))
            return 'owner', lambda operation: run_cli(run(operation))

        async def run(operation):
            return await delegate_session(args.nats_config, delegate,
                                          lambda client: operation(client, lambda body: client.request(
                                              'delegated', body, timeout=OWNER_TIMEOUT)))
        return 'delegate', lambda operation: run_cli(run(operation))

    from csl_agents import local_enrollment, nats_source, sender_routes
    from csl_nats_tools import call

    path, source = args.nats_config, args.source
    if path is None:
        found = local_enrollment(source, sender_routes())
        if found:
            source, path = found[:2]
        elif os.environ.get('CSL_NATS_CONFIG'):
            path = Path(os.environ['CSL_NATS_CONFIG'])
    if path is None:
        raise BridgeError('No NATS enrollment; use --from, --nats-config, --owner-creds or --delegate-creds')
    source = nats_source(source, path)
    return 'agent', lambda operation: call(path, source, lambda client: operation(client, None))


def pairs_command(args):
    from csl_nats import ControlRejected

    if not args.pair_action:
        raise BridgeError('Say allow or deny: pairs allow|deny [A B] [--mesh ...] [--each ... --with ...]')
    pairs = pair_list(args)
    kind, runner = route(args)

    async def operation(client, send):
        results = []
        for a, b in pairs:
            if kind == 'agent':
                body = {'action': args.pair_action, 'a': a, 'b': b}
                request = client.request('ctl.pairs', body)
            else:
                request = send({'action': 'pairs', 'pair_action': args.pair_action, 'a': a, 'b': b})
            try:
                await request
                results.append((a, b, None))
            except ControlRejected as error:
                results.append((a, b, f'{error.code}: {error}'))
        return results

    verb = 'allowed' if args.pair_action == 'allow' else 'denied'
    failed = 0
    for a, b, error in runner(operation):
        if error:
            failed += 1
            print(f'failed   {a} {b}  {error}')
        else:
            print(f'{verb:<8} {a} {b}')
    if failed:
        raise BridgeError(f'{failed} of {len(pairs)} pair changes failed')


def coordinator_command(args):
    from csl_nats import agent_name

    name = agent_name(args.name, registration=True)
    coordinators = [] if args.coordinators == 'none' else names(args.coordinators)
    kind, runner = route(args)
    if kind == 'agent':
        raise BridgeError('coordinator requires --owner-creds or --delegate-creds')

    async def operation(client, send):
        return await send({'action': 'set-coordinators', 'name': name, 'coordinators': coordinators})

    record = runner(operation)
    got = record.get('coordinators') or [] if isinstance(record, dict) else None
    if got != coordinators:
        raise BridgeError('Control did not confirm the coordinators: ' + encode(record))
    print(f"coordinator {name} {','.join(got) or 'none'}")


def need_authority(kind, command):
    if kind == 'agent':
        raise BridgeError(f'{command} requires --owner-creds or --delegate-creds')


def role_command(args):
    from csl_nats import agent_name

    name = agent_name(args.name, registration=True)
    kind, runner = route(args)
    need_authority(kind, 'role')

    async def operation(client, send):
        return await send({'action': 'role', 'name': name, 'role': args.role})

    record = runner(operation)
    if not isinstance(record, dict) or record.get('role') != args.role:
        raise BridgeError('Control did not confirm the role: ' + encode(record))
    print(f'role {name} {args.role}')


DOCTOR_MARK = {'ok': 'ok', 'fixed': 'fixed', 'needs_person': 'PERSON'}


def doctor_command(args):
    from csl_nats import agent_name

    name = agent_name(args.name, registration=True)
    kind, runner = route(args)
    need_authority(kind, 'doctor')

    async def operation(client, send):
        return await send({'action': 'doctor', 'name': name})

    result = runner(operation)
    findings = result.get('findings') if isinstance(result, dict) else None
    if not isinstance(findings, list):
        raise BridgeError('Invalid doctor reply: ' + encode(result))
    left = 0
    for item in findings:
        state = item.get('state')
        left += state not in ('ok', 'fixed')
        line = f"{DOCTOR_MARK.get(state, state):<7} {item.get('check')}  {item.get('detail') or ''}"
        print(printable(line).rstrip())
    print(f'doctor {name}: ' + (f'{left} left for a person' if left else 'receiving'))
    if left:
        raise SystemExit(3)


async def inspect_one(send, name):
    """Machine-side facts for one agent; None when the control plane has no inspect yet."""
    from csl_nats import ControlRejected

    try:
        result = await send({'action': 'inspect', 'name': name})
    except ControlRejected as error:
        if error.code in ('invalid', 'not_found', 'unavailable', 'forbidden'):
            return {'error': error.code}
        raise
    if not isinstance(result, dict):
        return {'error': 'invalid'}
    # Reply: {name, machine, cli, inspect: {session, cwd, process, adapter, hooks, cross_session, wrong_session?}}
    facts = result.get('inspect') if isinstance(result.get('inspect'), dict) else {}
    return dict(facts, cli=result.get('cli'))


def safe_cwd(value):
    """An absolute, printable path, or None."""
    if (not isinstance(value, str) or not value.startswith('/') or len(value) > 4096
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        return None
    return value


def build_open(cli, session, cwd):
    """Build the open command locally from validated fields; never print a remote command string."""
    import shlex

    from csl_bridge_store import identifier

    try:
        session = identifier(session)
    except (BridgeError, TypeError, ValueError):
        return None
    cwd = safe_cwd(cwd)
    if cli == 'codex':
        argv = ['codex', 'resume'] + (['--cd', cwd] if cwd else []) + [session]
    elif cli == 'claude':
        argv = ['claude', '--resume', session]
    else:
        return None
    return (f'cd -- {shlex.quote(cwd)} && ' if cwd else '') + shlex.join(argv)


def open_command(args):
    from csl_nats import agent_name

    name = agent_name(args.name, registration=True)
    kind, runner = route(args)
    need_authority(kind, 'open')

    async def operation(client, send):
        from csl_nats import ControlRejected

        facts = await inspect_one(send, name)
        if facts.get('cli') and facts.get('session'):
            return facts, None
        try:  # registry fallback; the delegated route may not answer status
            return facts, await send({'action': 'status'})
        except ControlRejected:
            return facts, None

    facts, status = runner(operation)
    row = next((agent for agent in (status or {}).get('agents', []) if agent.get('name') == name), {})
    # cli comes from the control reply (registry), never from machine-local facts; session and cwd are validated.
    command = build_open(facts.get('cli') or row.get('cli'), facts.get('session') or row.get('session'),
                         facts.get('cwd'))
    if not command:
        raise BridgeError(f'No registered thread or session for {name}')
    print(command)


def printable(value):
    """Drop control characters from remote text before it reaches the terminal."""
    return ''.join(char if char.isprintable() else '?' for char in str(value))


def cell(value, width):
    text = '-' if value in (None, '', []) else printable(value)
    return text if len(text) <= width else text[:width - 1] + '~'


def yes_no(value):
    return {True: 'yes', False: 'no'}.get(value, value)


def status_rows(agents, inspected):
    rows = []
    for agent in agents:
        facts = inspected.get(agent['name']) or {}
        session = facts.get('session') or agent.get('session')
        process = 'wrong' if facts.get('wrong_session') else yes_no(facts.get('process'))
        rows.append([agent['name'], agent.get('machine'), agent.get('cli'), agent.get('role'),
                     session[:8] if session else None, process,
                     facts.get('adapter') or ('seen ' + agent['adapter_seen'][11:16] + 'Z'
                                              if agent.get('adapter_seen') else None),
                     yes_no(facts.get('hooks')) if agent.get('cli') == 'claude' else 'n/a',
                     (agent.get('last_seen') or '')[:16].replace('T', ' ') or None])
    return rows


STATUS_HEADER = ['NAME', 'MACHINE', 'CLI', 'ROLE', 'SESSION', 'PROCESS', 'ADAPTER', 'HOOKS', 'LAST SEEN']
STATUS_WIDTH = [28, 13, 6, 12, 8, 7, 14, 5, 16]


def status_command(args):
    kind, runner = route(args)

    async def operation(client, send):
        # A coordinator reads ctl.status itself; machine inspect needs the owner or delegated route.
        result = await (send({'action': 'status'}) if send else client.request('ctl.status', {}))
        agents = [agent for agent in result.get('agents', [])
                  if (not args.machine or agent.get('machine') == args.machine)
                  and (not args.team or args.team in (agent.get('coordinators') or []) or agent['name'] == args.team)]
        inspected = {}
        for agent in agents if send else ():
            inspected[agent['name']] = await inspect_one(send, agent['name'])
        return agents, inspected

    agents, inspected = runner(operation)
    if args.json:
        print(encode({'agents': [dict(agent, inspect=inspected.get(agent['name'])) for agent in agents]}))
        return
    lines = [STATUS_HEADER] + status_rows(agents, inspected)
    for line in lines:
        print('  '.join(cell(value, width).ljust(width) for value, width in zip(line, STATUS_WIDTH)).rstrip())
    if any(facts.get('error') for facts in inspected.values()):
        print('(process/hooks unavailable: machine inspect not answered for some agents)')


def add_authority(parser):
    parser.add_argument('--nats-config', type=Path)
    parser.add_argument('--from', dest='source')
    authority = parser.add_mutually_exclusive_group()
    authority.add_argument('--owner-creds', type=Path, help='Act through the owner route.')
    authority.add_argument('--delegate-creds', type=Path, help="Act through comms-orchestrator's delegated route.")


def add_pair_shapes(parser):
    """Extend `csl agents pairs` (list) with allow|deny and team shapes."""
    parser.add_argument('pair_action', nargs='?', choices=('allow', 'deny'))
    parser.add_argument('pair_a', nargs='?', metavar='A')
    parser.add_argument('pair_b', nargs='?', metavar='B')
    parser.add_argument('--mesh', metavar='A,B,C', help='Every pair among these agents.')
    parser.add_argument('--each', metavar='A,B', help='Each of these agents ...')
    parser.add_argument('--with', dest='with_', metavar='X,Y', help='... with each of these.')
    authority = parser.add_mutually_exclusive_group()
    authority.add_argument('--owner-creds', type=Path, help='Act through the owner route.')
    authority.add_argument('--delegate-creds', type=Path, help="Act through comms-orchestrator's delegated route.")


def add_commands(sub):
    coordinator = sub.add_parser('coordinator', help="Set an agent's coordinators (owner or comms-orchestrator).")
    add_authority(coordinator)
    coordinator.add_argument('name')
    coordinator.add_argument('coordinators', metavar='X[,Y]', help='Comma list, or none.')
    role = sub.add_parser('role', help="Change an agent's role in place (owner or comms-orchestrator).")
    add_authority(role)
    role.add_argument('name')
    role.add_argument('role', choices=('worker', 'orchestrator'))
    doctor = sub.add_parser('doctor', help="Diagnose why an agent doesn't receive; fix what is safe.")
    add_authority(doctor)
    doctor.add_argument('name')
    opener = sub.add_parser('open', help="Print the exact open command for an agent's registered session.")
    add_authority(opener)
    opener.add_argument('name')


def add_status_options(parser):
    """Extend `csl agents status` with the fleet table (owner or delegated)."""
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument('--team', metavar='COORDINATOR')
    scope.add_argument('--machine')
    parser.add_argument('--json', action='store_true')
    authority = parser.add_mutually_exclusive_group()
    authority.add_argument('--owner-creds', type=Path, help='Act through the owner route.')
    authority.add_argument('--delegate-creds', type=Path, help="Act through comms-orchestrator's delegated route.")
