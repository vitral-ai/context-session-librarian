"""Owner and coordinator commands for NATS agent enrollment."""
from pathlib import Path
import re

from csl_bridge_store import BridgeError, encode, identifier
from csl_nats import Client, agent_name, close_best_effort, config, private_file, run_cli

OWNER_TIMEOUT = 90


def add_commands(sub):
    for action in ('onboard', 'offboard', 'rebind'):
        command = sub.add_parser(action, help={
            'onboard': 'Request or perform an agent enrollment and delivery test.',
            'offboard': 'Revoke an enrollment and remove its adapter binding.',
            'rebind': 'Move an existing enrollment after stopping and removing its old binding.',
        }[action])
        if action == 'onboard':
            command.add_argument('name', nargs='?')
            command.add_argument('--file', type=Path, help='Team JSON: onboard every agent in one call.')
        elif action == 'offboard':
            command.add_argument('name', nargs='+')
        else:
            command.add_argument('name')
        command.add_argument('--from', dest='source')
        command.add_argument('--nats-config', type=Path)
        command.add_argument('--owner-creds', type=Path, required=action != 'onboard',
                             help='Path to the machine-local owner credential.')
        if action in ('onboard', 'rebind'):
            command.add_argument('--machine', required=action == 'rebind')
            command.add_argument('--thread', required=action == 'rebind')
        if action == 'onboard':
            command.add_argument('--cli', choices=('codex', 'claude'))
            command.add_argument('--coordinator')
            command.add_argument('--pairs', type=lambda value: value.split(','), default=[])
        if action == 'rebind':
            command.add_argument('--from-machine', required=True)
            command.add_argument('--id', required=True, help='Operation UUID. Reuse it on an interrupted move.')


def machine(value):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}', value):
        raise BridgeError('Invalid NATS machine label')
    return value


def request_for(args):
    action = args.hub_action
    if action == 'onboard':
        missing = [flag for flag, value in (('NAME', args.name), ('--machine', args.machine), ('--thread', args.thread),
                                            ('--cli', args.cli), ('--coordinator', args.coordinator)) if not value]
        if missing:
            raise BridgeError('onboard needs ' + ', '.join(missing) + ' (or --file)')
    request = {'action': action, 'name': agent_name(args.name, registration=True)}
    if action in ('onboard', 'rebind'):
        request.update(machine=machine(args.machine), thread=identifier(args.thread))
    if action == 'onboard':
        request.update(cli=args.cli, coordinator=agent_name(args.coordinator, registration=True),
                       pairs=[agent_name(peer, registration=True) for peer in args.pairs])
    if action == 'rebind':
        request.update(id=identifier(args.id), from_machine=machine(args.from_machine))
        if request['from_machine'] == request['machine']:
            raise BridgeError('Rebind requires different source and destination machines')
    return request


async def with_owner(path, credentials, operation):
    try:
        from nats.errors import Error
    except ImportError:
        raise BridgeError('Install nats-py[nkeys] in the CSL Python environment') from None

    settings = config(path, load_agents=False)
    settings['agents']['owner'] = {'credentials': private_file(credentials)}
    for server in settings['servers']:
        client = None
        try:
            client = await Client.connect(settings, 'owner', server=server)
            await client.request('ctl.admin', {'action': 'versions'})
        except (Error, OSError):
            if client is not None:
                await close_best_effort(client.connection)
            continue
        except BaseException:
            if client is not None:
                await close_best_effort(client.connection)
            raise
        try:
            return await operation(client)
        finally:
            await close_best_effort(client.connection)
    raise BridgeError('No configured NATS broker answered the owner control probe')


async def call_owner(path, credentials, request):
    async def operation(client):
        return await client.request('ctl.admin', request, timeout=OWNER_TIMEOUT)

    return await with_owner(path, credentials, operation)


TEAM_KEYS = {'coordinator', 'machine', 'cli', 'pairs', 'agents', 'mesh'}
AGENT_KEYS = {'name', 'thread', 'session', 'machine', 'cli', 'coordinator', 'pairs'}


def team_requests(path):
    """Onboard requests from a team file; shared fields at the top, per-agent overrides."""
    import json

    try:
        team = json.loads(Path(path).expanduser().read_text())
    except (OSError, ValueError) as error:
        raise BridgeError(f'Cannot read team file ({type(error).__name__})') from None
    if not isinstance(team, dict) or set(team) - TEAM_KEYS or not isinstance(team.get('agents'), list) \
            or not team['agents']:
        raise BridgeError('Team file needs an agents list; top-level keys: ' + ', '.join(sorted(TEAM_KEYS)))
    requests, names = [], []
    for entry in team['agents']:
        if not isinstance(entry, dict) or set(entry) - AGENT_KEYS:
            raise BridgeError('Each agent takes: ' + ', '.join(sorted(AGENT_KEYS)))
        merged = {key: team[key] for key in ('coordinator', 'machine', 'cli', 'pairs') if key in team}
        merged.update(entry)
        args = type('TeamArgs', (), {})()
        args.hub_action = 'onboard'
        args.name, args.machine, args.cli, args.coordinator = (merged.get(key) for key in
                                                              ('name', 'machine', 'cli', 'coordinator'))
        args.thread = merged.get('thread') or merged.get('session')
        args.pairs = merged.get('pairs') or []
        if args.cli not in ('codex', 'claude'):
            raise BridgeError(f"Agent {merged.get('name')}: cli must be codex or claude")
        requests.append(request_for(args))
        names.append(requests[-1]['name'])
    if len(set(names)) != len(names):
        raise BridgeError('Team file names an agent twice')
    return requests, names if team.get('mesh') else []


def execute(args):
    if args.hub_action == 'onboard' and args.file:
        if args.name:
            raise BridgeError('Give either NAME or --file')
        requests, mesh = team_requests(args.file)
        return execute_many(args, requests, mesh)
    if args.hub_action == 'offboard' and len(args.name) > 1:
        return execute_many(args, [{'action': 'offboard', 'name': agent_name(name, registration=True)}
                                   for name in dict.fromkeys(args.name)], [])
    if args.hub_action == 'offboard':
        args.name = args.name[0]
    return execute_one(args, request_for(args))


def execute_many(args, requests, mesh):
    """Run each request in order, one result line each; ordering and waiting are the control plane's."""
    import contextlib
    import io

    failed = 0
    for request in requests:
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out):
                execute_one(args, request)
            try:
                result = __import__('json').loads(out.getvalue())
            except ValueError:
                result = None
            state = result.get('state', 'ok') if isinstance(result, dict) else 'unconfirmed'
            if state == 'unconfirmed':
                failed += 1  # outcome unknown: no mesh, nonzero exit
            print(f"{request['action']:<9} {request['name']}  {state}")
        except BridgeError as error:
            failed += 1
            print(f"failed    {request['name']}  {error}")
    if mesh and not failed:
        from itertools import combinations

        from csl_agents_ops import pairs_command

        pair_args = type('PairArgs', (), {})()
        pair_args.pair_action, pair_args.pair_a, pair_args.pair_b = 'allow', None, None
        pair_args.mesh, pair_args.each, pair_args.with_ = ','.join(mesh), None, None
        pair_args.nats_config, pair_args.source = args.nats_config, args.source
        pair_args.owner_creds, pair_args.delegate_creds = args.owner_creds, None
        if len(mesh) > 1 and list(combinations(mesh, 2)):
            pairs_command(pair_args)
    if failed:
        raise BridgeError(f'{failed} of {len(requests)} failed')
    return 0


def execute_one(args, request):
    from csl_agents import local_enrollment, nats_source, sender_routes
    from csl_nats_tools import call

    if args.owner_creds:
        if args.source or not args.nats_config:
            raise BridgeError('Owner operations require --nats-config and --owner-creds, without --from')
        try:
            result = run_cli(call_owner(args.nats_config, args.owner_creds, request))
        except BridgeError:
            raise
        except Exception as error:
            raise BridgeError(f'Owner enrollment outcome unconfirmed ({type(error).__name__})') from None
    else:
        route = None if args.nats_config else local_enrollment(args.source, sender_routes())
        source, path = route[:2] if route else (args.source, args.nats_config)
        if path is None:
            raise BridgeError('No local coordinator enrollment; use --from or --nats-config')
        source = nats_source(source, path)
        if source != request['coordinator']:
            raise BridgeError('A coordinator must request enrollment for its own team')

        async def onboard(client):
            return await client.request('ctl.onboard', request)

        result = call(path, source, onboard)
    if args.hub_action == 'onboard' and result.get('state') != 'failed':
        from csl_nats_hierarchy import HIERARCHY_PATH

        result = dict(result, hierarchy=HIERARCHY_PATH)
    print(encode(result))
    if result.get('state') == 'failed':
        raise BridgeError('Enrollment failed at ' + str(result.get('step', 'unknown')))
    return 0
