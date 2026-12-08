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
        command.add_argument('--owner-creds', type=Path, required=action == 'rebind',
                             help='Path to the machine-local owner credential.')
        if action in ('onboard', 'rebind'):
            command.add_argument('--machine', required=action == 'rebind')
            command.add_argument('--thread', required=action == 'rebind')
        if action == 'onboard':
            command.add_argument('--cli', choices=('codex', 'claude'))
            command.add_argument('--coordinator', help='Coordinator name or none for a new top-level agent. '
                                                       'Omit to preserve existing coordinators.')
            command.add_argument('--pairs', type=lambda value: value.split(','), default=[])
            command.add_argument('--session', help='Claude session id (same as --thread).')
            command.add_argument('--role', choices=('worker', 'orchestrator'))
            command.add_argument('--delivery', metavar='immediate|grouped:N')
            command.add_argument('--delegate-creds', type=Path,
                                 help="Use comms-orchestrator's delegated route; on a machine without provisioning "
                                      'this issues the credential and installs it here.')
            command.add_argument('--metadata', type=Path, help='Machine metadata for the local install (issue path).')
        if action == 'offboard':
            command.add_argument('--delegate-creds', type=Path,
                                 help="Use comms-orchestrator's delegated route instead of --owner-creds.")
            command.add_argument('--metadata', type=Path,
                                 help='Machine metadata of a machine without provisioning (a laptop): '
                                      'also remove the agent\'s local mapping, hooks, mailbox and credential here.')
        if action == 'rebind':
            command.add_argument('--from-machine', required=True)
            command.add_argument('--from-thread', help='Required exact source UUID for a same-machine Codex rebind.')
            command.add_argument('--id', required=True, help='Operation UUID. Reuse it on an interrupted move.')


def machine(value):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}', value):
        raise BridgeError('Invalid NATS machine label')
    return value


def request_for(args):
    action = args.hub_action
    if action == 'onboard':
        if getattr(args, 'session', None):
            if args.thread and args.thread != args.session:
                raise BridgeError('Give either --thread or --session')
            args.thread = args.session
        missing = [flag for flag, value in (('NAME', args.name), ('--machine', args.machine), ('--thread', args.thread),
                                            ('--cli', args.cli)) if not value]
        if missing:
            raise BridgeError('onboard needs ' + ', '.join(missing) + ' (or --file)')
    request = {'action': action, 'name': agent_name(args.name, registration=True)}
    if action in ('onboard', 'rebind'):
        request.update(machine=machine(args.machine), thread=identifier(args.thread))
    if action == 'onboard':
        request.update(cli=args.cli, pairs=[agent_name(peer, registration=True) for peer in args.pairs])
        if args.coordinator:
            request['coordinator'] = ('none' if args.coordinator == 'none'
                                      else agent_name(args.coordinator, registration=True))
        role = getattr(args, 'role', None)
        if role:
            if role not in ('worker', 'orchestrator'):
                raise BridgeError('role must be worker or orchestrator')
            request['role'] = role
    if action == 'rebind':
        request.update(id=identifier(args.id), from_machine=machine(args.from_machine))
        source = getattr(args, 'from_thread', None)
        if request['from_machine'] == request['machine']:
            if not source:
                raise BridgeError('Same-machine rebind requires --from-thread')
            request['from_thread'] = identifier(source)
            if request['from_thread'] == request['thread']:
                raise BridgeError('Same-machine rebind requires distinct source and target threads')
        elif source:
            raise BridgeError('--from-thread is only for a same-machine rebind')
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
            versions = await client.request('ctl.admin', {'action': 'versions'})
            client.comms_channels_v1 = versions.get('comms_channels_v1') is True
            client.comms_channel_requests_v1 = versions.get('comms_channel_requests_v1') is True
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
AGENT_KEYS = {'name', 'thread', 'session', 'machine', 'cli', 'coordinator', 'pairs', 'role'}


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
        args.role = merged.get('role')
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


ISSUE_POLL_SECONDS = 2
ISSUE_POLL_LIMIT = 120


def issue_onboard(args, request, *, ack_wait=ISSUE_POLL_LIMIT):
    """Laptop onboarding with no agent in the path: issue, install locally, wait for the test ACK.

    The credential exists only in the delegated reply and in memory until install_issued writes it 0600;
    it is never printed or returned.
    """
    import os
    import time

    from csl_agents_ops import delegate_session

    try:
        # Before issuing: a credential issued here but impossible to install would need owner cleanup.
        from csl_nats_machine import install_issued
    except ImportError:
        raise BridgeError('This CSL build cannot install issued credentials; update CSL first') from None
    if args.owner_creds or not args.nats_config:
        raise BridgeError('Issue onboarding needs --nats-config and --delegate-creds, without --owner-creds')
    if request.get('coordinator') in (None, 'none'):
        raise BridgeError('Coordinator-less enrollment requires owner onboarding')
    if request['cli'] != 'claude':
        # install_issued supports Claude only; refusing here avoids issuing an agent that cannot be installed.
        raise BridgeError('Issue onboarding supports --cli claude only for now')
    metadata = args.metadata or (Path(os.environ['CSL_NATS_MACHINE_CONFIG'])
                                 if os.environ.get('CSL_NATS_MACHINE_CONFIG') else None)
    if metadata is None or not Path(metadata).expanduser().is_file():
        # Checked before issuing: an issued agent that cannot be installed needs owner cleanup.
        raise BridgeError('Set CSL_NATS_MACHINE_CONFIG or --metadata to this machine\'s metadata file')
    try:
        from csl_nats_machine import check_launcher, read_private

        check_launcher(read_private(Path(metadata).expanduser()).get('launcher', ''))
    except ImportError:
        pass
    except BridgeError:
        raise
    except (OSError, ValueError, AttributeError) as error:
        raise BridgeError(f'Unreadable machine metadata ({type(error).__name__})') from None
    cleanup = f"owner cleanup needed: csl agents offboard {request['name']} --owner-creds <owner.creds>"
    body = {'action': 'issue', 'name': request['name'], 'cli': request['cli'], 'machine': request['machine'],
            'role': getattr(args, 'role', None) or 'worker', 'coordinator': request['coordinator'],
            'pairs': request['pairs']}
    body['session' if request['cli'] == 'claude' else 'thread'] = request['thread']
    if getattr(args, 'delivery', None):
        body['delivery'] = args.delivery
    if request.get('forked_from'):
        # A laptop fork: control records the source, and csl-secrets gives the fork no roles.
        body['forked_from'] = request['forked_from']

    async def issue(client):
        return await client.request('delegated', body, timeout=OWNER_TIMEOUT)

    issued = run_cli(delegate_session(args.nats_config, args.delegate_creds, issue))
    try:
        if not isinstance(issued, dict) or not issued.get('jwt') or not issued.get('seed') or not issued.get('test_id'):
            return {'state': 'failed', 'step': 'issue', 'name': request['name']}
        test_id = issued['test_id']
        installed = install_issued(metadata, args.nats_config, request['name'], request['cli'],
                                   request['thread'], issued['jwt'], issued['seed'])
    finally:
        if isinstance(issued, dict):
            issued.pop('jwt', None)
            issued.pop('seed', None)

    def undo(rolled_back):
        """Abort the never-ACKed issue on control once nothing is left locally."""
        if not rolled_back:
            return 'local rollback incomplete; ' + cleanup

        async def abort(client):
            return await client.request('delegated', {'action': 'issue-abort', 'name': request['name'],
                                                      'session': request['thread'], 'id': test_id},
                                        timeout=OWNER_TIMEOUT)
        try:
            aborted = run_cli(delegate_session(args.nats_config, args.delegate_creds, abort))
        except Exception:
            aborted = None
        if isinstance(aborted, dict) and aborted.get('state') == 'aborted':
            return 'rolled back here and on control; nothing left behind'
        return 'rolled back here; ' + cleanup

    if not isinstance(installed, dict) or installed.get('state') == 'failed':
        step = installed.get('step', 'install') if isinstance(installed, dict) else 'install'
        rolled_back = isinstance(installed, dict) and installed.get('rolled_back') is True
        return {'state': 'failed', 'step': step, 'name': request['name'], 'detail': undo(rolled_back)}

    async def check(client):
        return await client.request('delegated', {'action': 'issue-check', 'name': request['name'], 'id': test_id},
                                    timeout=OWNER_TIMEOUT)

    deadline = time.monotonic() + ack_wait
    while True:
        state = run_cli(delegate_session(args.nats_config, args.delegate_creds, check))
        state = state.get('state') if isinstance(state, dict) else None
        if state == 'acked':
            return {'state': 'onboarded', 'name': request['name'], 'test_id': test_id}
        if state == 'abandoned':
            from csl_nats_machine import discard_issued

            left = discard_issued(metadata, args.nats_config, request['name'])
            return {'state': 'failed', 'step': 'test_ack', 'name': request['name'], 'test_id': test_id,
                    'detail': 'abandoned; ' + undo(not left)}
        if time.monotonic() >= deadline:
            return {'state': 'failed', 'step': 'test_ack', 'name': request['name'], 'test_id': test_id,
                    'detail': f"still pending after {ack_wait}s; recheck later or do the {cleanup}"}
        time.sleep(ISSUE_POLL_SECONDS)


def offboard_here(args, request):
    """Offboard on control (owner or delegated route), then, on a machine without
    provisioning, remove the agent's local pieces: control cannot reach them."""
    import os

    from csl_nats_machine import discard_issued, machine_without_provisioning

    if not args.nats_config or bool(args.owner_creds) == bool(getattr(args, 'delegate_creds', None)):
        raise BridgeError('Offboard needs --nats-config and one of --owner-creds or --delegate-creds')
    metadata = getattr(args, 'metadata', None) or (Path(os.environ['CSL_NATS_MACHINE_CONFIG'])
                                                   if os.environ.get('CSL_NATS_MACHINE_CONFIG') else None)
    local = metadata is not None and machine_without_provisioning(metadata)
    if args.owner_creds:
        result = run_cli(call_owner(args.nats_config, args.owner_creds, request))
    else:
        from csl_agents_ops import delegate_session

        async def offboard(client):
            return await client.request('delegated', request, timeout=OWNER_TIMEOUT)
        result = run_cli(delegate_session(args.nats_config, args.delegate_creds, offboard))
    if not isinstance(result, dict) or result.get('state') != 'offboarded':
        return result if isinstance(result, dict) else {'state': 'failed', 'step': 'offboard'}
    if local:
        left = discard_issued(metadata, args.nats_config, request['name'])
        result = dict(result, local='removed' if not left else 'left: ' + ','.join(left))
    return result


def execute_one(args, request):
    from csl_agents import local_enrollment, nats_source, sender_routes
    from csl_nats_tools import call

    if request['action'] == 'offboard' and not args.owner_creds and not getattr(args, 'delegate_creds', None):
        raise BridgeError('Offboard needs --nats-config and one of --owner-creds or --delegate-creds')
    if request['action'] == 'offboard' and (getattr(args, 'delegate_creds', None) or getattr(args, 'metadata', None)):
        result = offboard_here(args, request)
        print(encode(result))
        if result.get('state') != 'offboarded' or str(result.get('local', 'removed')) != 'removed':
            raise BridgeError('Offboard failed at ' + str(result.get('step') or result.get('local', 'unknown')))
        return 0

    if request['action'] == 'onboard' and getattr(args, 'delegate_creds', None):
        result = issue_onboard(args, request)
        print(encode(result))
        if result.get('state') == 'failed':
            raise BridgeError('Enrollment failed at ' + str(result.get('step', 'unknown')))
        return 0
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
        if source != request.get('coordinator'):
            raise BridgeError('A coordinator must request enrollment for its own team')

        async def onboard(client):
            return await client.request('ctl.onboard', request)

        result = call(path, source, onboard)
    if args.hub_action == 'onboard' and result.get('state') != 'failed':
        from csl_nats_hierarchy import HIERARCHY_PATH

        result = dict(result, hierarchy=HIERARCHY_PATH)
    if request['action'] == 'rebind' and 'from_thread' in request:
        if not isinstance(result, dict) or result.get('id') != request['id']:
            raise BridgeError('Same-machine rebind receipt has an unexpected operation ID')
        if (result.get('state'), result.get('step')) != ('rebound', 'complete') and result.get('state') != 'failed':
            print(encode(result))
            raise BridgeError('Same-machine rebind outcome pending. Retry with the same --id and inputs.')
    print(encode(result))
    if result.get('state') == 'failed':
        raise BridgeError('Enrollment failed at ' + str(result.get('step', 'unknown')))
    return 0
