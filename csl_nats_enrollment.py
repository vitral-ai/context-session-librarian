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
        command.add_argument('name')
        command.add_argument('--from', dest='source')
        command.add_argument('--nats-config', type=Path)
        command.add_argument('--owner-creds', type=Path, required=action != 'onboard',
                             help='Path to the machine-local owner credential.')
        if action in ('onboard', 'rebind'):
            command.add_argument('--machine', required=True)
            command.add_argument('--thread', required=True)
        if action == 'onboard':
            command.add_argument('--cli', choices=('codex', 'claude'), required=True)
            command.add_argument('--coordinator', required=True)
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


def execute(args):
    from csl_agents import local_enrollment, nats_source, sender_routes
    from csl_nats_tools import call

    request = request_for(args)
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
