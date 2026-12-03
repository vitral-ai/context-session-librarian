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
