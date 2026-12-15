"""Drive a cross-host move over the configured SSH route and scoped control RPC."""
from pathlib import Path
import sys
import time
import uuid

from csl_bridge_store import BridgeError, encode, identifier, private_directory
from csl_move_flow import MovePreparationError, coordinate, prepare_step
from csl_move_host import endpoint
from csl_move_package import call_endpoint, package_path, pull_package, push_package
from csl_nats import Client, agent_name, close_best_effort, config, private_file, run_cli
from csl_nats_enrollment import OWNER_TIMEOUT, call_owner
from csl_nats_machine import read_private, write_private


async def call_delegate(path, credentials, body):
    from nats.errors import Error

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
            return await client.request('delegated', body, timeout=OWNER_TIMEOUT)
        except Error:
            raise BridgeError('Delegated rebind outcome unconfirmed') from None
        finally:
            await close_best_effort(client.connection)
    raise BridgeError('Could not connect to the delegated control route')


def execute(args):
    if not args.nats_config or not (args.owner_creds or args.delegate_creds):
        raise BridgeError('Direct move requires NATS config and an owner or comms-delegate credential')
    try:
        from nats.errors import Error
    except ImportError:
        raise BridgeError('Install nats-py[nkeys] in the CSL Python environment') from None
    config(args.nats_config, load_agents=False)
    private_file(args.owner_creds or args.delegate_creds)
    operation = identifier(args.id) if args.id else str(uuid.uuid4())
    name = agent_name(args.name, registration=True)
    target = args.to
    if target not in ('laptop', 'threadripper'):
        raise BridgeError('Unsupported direct move destination')
    if args.confirm_target_closed and (target != 'laptop' or not args.id):
        raise BridgeError('--confirm-target-closed requires a laptop destination and the saved operation ID')
    local = 'laptop'
    source = 'threadripper' if target == local else local
    operator = read_private(args.move_config)
    root = private_directory(operator['local_root'])
    jobs = private_directory(root / 'operations', create=True)
    alias, helper = operator['ssh_alias'], operator['remote_helper']
    retain = getattr(args, 'retain_secret_findings', False)
    retention_actor = 'owner' if args.owner_creds else 'comms-orchestrator for owner'
    print('operation_id=' + operation, file=sys.stderr)

    def host(machine, action, plan=None, **fields):
        request = {'action': action, 'name': name, 'plan': plan, **fields}
        if machine == local:
            return endpoint(root, operation, request)
        return call_endpoint(alias, helper, operation, request)

    try:
        saved = read_private(jobs / (operation + '.json'))
    except FileNotFoundError:
        if args.confirm_target_closed:
            raise BridgeError('No saved operation awaiting target cleanup') from None
        binding = host(source, 'lookup', retain_secret_findings=retain)
        if binding['machine'] != source:
            raise BridgeError('Move source is not on the expected machine')
        plan = {'name': name, 'thread': binding['thread'], 'provider': binding['provider'],
                'from_machine': source, 'machine': target, 'model': binding.get('model'),
                'permission_mode': binding.get('permission_mode')}
        if retain:
            plan.update(retain_secret_findings=True, retention_actor=retention_actor,
                        transcript=binding['transcript'])
    else:
        plan = saved['request']
        if args.confirm_target_closed and saved['phase'] not in ('rollback', 'failed'):
            raise BridgeError('--confirm-target-closed applies only to an operation awaiting rollback')
    if plan['name'] != name or plan['from_machine'] != source or plan['machine'] != target:
        raise BridgeError('Move operation ID is already bound to different inputs')
    if plan.get('retain_secret_findings', False) is not retain or (
            retain and plan.get('retention_actor') != retention_actor):
        raise BridgeError('Move operation ID is already bound to a different retention choice or actor')

    def export(op, request):
        result = prepare_step('target_preflight', host, target, 'target_preflight', request)
        if result.get('state') != 'ready':
            raise MovePreparationError('target_preflight')
        return host(source, 'export', request)

    def transfer(op, request, packet):
        marker = jobs / (op + '.transferred')
        if marker.exists():
            return
        if source == local:
            push_package(alias, helper, op, package_path(root, 'outgoing', op))
        else:
            pull_package(alias, helper, op, root)
        write_private(marker, 'transferred\n')

    def verify(op, request):
        if host(source, 'verify', request).get('state') != 'ready':
            raise BridgeError('Move source could not be verified before rebind')

    def control(body):
        try:
            if args.owner_creds:
                return run_cli(call_owner(args.nats_config, args.owner_creds, body))
            return run_cli(call_delegate(args.nats_config, args.delegate_creds, body))
        except Error:
            raise BridgeError('Move control outcome unconfirmed') from None

    def audit(op, request):
        receipt = control({'action': 'move-retain-findings', 'id': op, 'name': request['name'],
                           'from_machine': request['from_machine'], 'machine': request['machine'],
                           'thread': request['thread'], 'transcript': request['transcript']})
        expected = 'retain-secret-findings by ' + retention_actor
        if (receipt.get('id'), receipt.get('state'), receipt.get('actor'), receipt.get('audit')) != (
                op, 'recorded', retention_actor, expected):
            raise BridgeError('Move retention audit could not be confirmed')
        return expected

    def rollback(op, request):
        if host(source, 'resume', request).get('state') != 'resumed':
            return {'state': 'pending', 'step': 'source_resume'}
        return host(target, 'discard', request, target_closed=args.confirm_target_closed)

    def finish(op, request):
        result = host(source, 'finish', request)
        if result.get('state') != 'finished':
            raise BridgeError('Move destination confirmed; source cleanup is still pending')
        return result.get('warning')

    deadline = time.monotonic() + 180
    while True:
        result = coordinate(jobs, operation, plan, export=export, transfer=transfer,
                            stage=lambda op, request: host(target, 'stage', request),
                            verify=verify, rebind=control, rollback=rollback, finish=finish, audit=audit)
        busy_source = result.get('step') in ('source_idle', 'source_drain')
        if (result['state'] != 'busy' or result.get('step') in ('source_inflight', 'target_cwd_prompt', 'target_cwd_mismatch')
                or (args.now_if_idle and busy_source) or time.monotonic() >= deadline):
            break
        time.sleep(2)
    print(encode(result))
    return 0
