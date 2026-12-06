"""CSL communications and enrollment commands."""

import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path

from csl_bridge_store import BridgeError


def add_commands(sub):
    comms = sub.add_parser('comms', help='Operate CSL communications.')
    actions = comms.add_subparsers(dest='comms_action', required=True)
    channel = actions.add_parser('channel', help='Open or close a verified channel between two agents.')
    channel.add_argument('a', metavar='A')
    channel.add_argument('b', metavar='B')
    channel.add_argument('--remove', action='store_true')
    add_actor_options(channel)
    channel.set_defaults(func=channel_command)
    channels = actions.add_parser('channels', help='List channels created by an agent.')
    channels.add_argument('--created-by', required=True, metavar='NAME')
    add_actor_options(channels)
    channels.set_defaults(func=channels_command)
    from csl_comms_invite import add_invite
    add_invite(actions)
    join = actions.add_parser('join', help='Redeem an invite supplied on stdin.')
    join.add_argument('--relay', required=True)
    join.add_argument('--release-sha256', required=True)
    join.add_argument('--session', help='Adopt an existing native session UUID.')
    join.add_argument('--invite-expires-at', help='Exact UTC expiry from the owner invite.')
    join.set_defaults(func=join_command)
    uninstall = actions.add_parser('uninstall', help='Remove the locally installed communication kit.')
    uninstall.set_defaults(func=uninstall_command)
    from csl_comms_status import add_status_and_fix
    add_status_and_fix(actions)


def add_owner_options(parser):
    parser.add_argument('--nats-config', type=Path, required=True)
    parser.add_argument('--owner-creds', type=Path, required=True)


def add_actor_options(parser):
    parser.add_argument('--nats-config', type=Path, required=True)
    identity = parser.add_mutually_exclusive_group()
    identity.add_argument('--from', dest='source', help='Use this locally configured agent identity.')
    identity.add_argument('--owner-creds', type=Path, help='Use the machine-local owner credential.')


def run_owner(args, operation):
    from csl_nats import run_cli
    from csl_nats_enrollment import with_owner

    try:
        return run_cli(with_owner(args.nats_config, args.owner_creds, operation))
    except Exception as error:
        # Some control operations handle credentials. Do not print reply bodies,
        # transport errors, or paths from the remote side.
        raise SystemExit(f'CSL comms operation unconfirmed ({type(error).__name__})') from None


def run_actor(args, operation):
    from csl_nats import Client, ControlRejected, agent_name, close_best_effort, config, run_cli

    if args.owner_creds:
        return run_owner(args, operation)
    source = args.source or os.environ.get('CSL_AGENT')
    if not source:
        raise SystemExit('Supply --from NAME or set CSL_AGENT for the local agent identity.')

    async def invoke():
        client = await Client.connect_active(config(args.nats_config), agent_name(source, registration=True))
        try:
            return await operation(client)
        finally:
            await close_best_effort(client.connection)

    try:
        return run_cli(invoke())
    except ControlRejected as error:
        if error.code == 'forbidden':
            raise SystemExit('CSL refused this identity. Ask the owner to approve the operation.') from None
        raise SystemExit('CSL control refused the operation.') from None
    except BridgeError as error:
        raise SystemExit(str(error)) from None
    except Exception as error:
        raise SystemExit(f'CSL comms operation unconfirmed ({type(error).__name__})') from None


def registry_record(result):
    from csl_nats import agent_name

    try:
        record = {field: result[field] for field in ('a', 'b', 'created_by', 'opened_by', 'opened_at', 'state')}
        agent_name(record['a'], registration=True)
        agent_name(record['b'], registration=True)
        agent_name(record['created_by'])
        agent_name(record['opened_by'])
        opened_at = datetime.fromisoformat(record['opened_at'])
        if (record['a'] == record['b'] or record['state'] not in ('open', 'closed')
                or opened_at.utcoffset() != timezone.utc.utcoffset(None)):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise BridgeError('Channel registry returned an invalid record') from None
    return record


async def registry_request(client, action, *, owner=False, **fields):
    from csl_nats_enrollment import OWNER_TIMEOUT

    if getattr(client, 'comms_channels_v1', False) is not True:
        raise BridgeError('This control does not support the channel registry')
    if owner:
        return await client.request('ctl.admin', dict(action='comms-channels', channel_action=action, **fields),
                                    timeout=OWNER_TIMEOUT)
    return await client.request('ctl.channels', dict(action=action, **fields), timeout=OWNER_TIMEOUT)


async def change_registry_channel(client, a, b, *, remove, owner=False):
    wanted = 'closed' if remove else 'open'
    record = registry_record(await registry_request(client, 'remove' if remove else 'create', a=a, b=b, owner=owner))
    if {record['a'], record['b']} != {a, b} or record['state'] != wanted:
        raise BridgeError('Channel change was not confirmed for the requested pair')
    return record


async def list_registry_channels(client, created_by, *, owner=False):
    result = await registry_request(client, 'list', owner=owner, created_by=created_by)
    if not isinstance(result, dict) or not isinstance(result.get('channels'), list):
        raise BridgeError('Channel registry returned an invalid list')
    records = [registry_record(record) for record in result['channels']]
    if any(record['created_by'] != created_by for record in records):
        raise BridgeError('Channel registry returned records outside the creator filter')
    return records


def channels_command(args):
    from csl_bridge_store import encode
    from csl_nats import agent_name

    try:
        created_by = agent_name(args.created_by)
    except BridgeError:
        raise SystemExit('Give a valid channel creator name') from None
    records = run_actor(args, lambda client: list_registry_channels(client, created_by, owner=bool(args.owner_creds)))
    print(encode({'channels': records}))


async def channel(client, a, b, *, remove):
    from csl_nats_check import check
    from csl_nats_enrollment import OWNER_TIMEOUT

    allowed = not remove
    if getattr(client, 'comms_channels_v1', False) is True:
        await change_registry_channel(client, a, b, remove=remove, owner=True)
    else:
        result = await client.request('ctl.admin', {
            'action': 'pairs', 'pair_action': 'allow' if allowed else 'deny', 'a': a, 'b': b,
        }, timeout=OWNER_TIMEOUT)
        if (not isinstance(result, dict) or (result.get('a'), result.get('b')) != (a, b)
                or result.get('allowed') is not allowed):
            raise BridgeError('Channel change was not confirmed')
    async def verify(source, target):
        if remove:
            decision = await client.request('ctl.admin', {
                'action': 'comms-channel-check', 'from': source, 'to': target,
            }, timeout=OWNER_TIMEOUT)
            return (isinstance(decision, dict) and decision.get('from') == source
                    and decision.get('to') == target and decision.get('allowed') is False
                    and decision.get('pending') is False)
        probe = await check(client, agent=target, directional_from=source)
        rows = probe.get('agents')
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            return False
        return rows[0].get('agent') == target and rows[0].get('state') == 'replied'

    return await asyncio.gather(verify(a, b), verify(b, a), return_exceptions=True)


def channel_command(args):
    from csl_nats import agent_name

    try:
        a, b = (agent_name(name, registration=True) for name in (args.a, args.b))
    except BridgeError:
        raise SystemExit('Give two registered agent names') from None
    if a == b:
        raise SystemExit('Give two distinct agent names')
    if not args.owner_creds:
        record = run_actor(args, lambda client: change_registry_channel(client, a, b, remove=args.remove))
        print(f"channel {record['state']}: {record['a']} <-> {record['b']}")
        return
    ready = run_owner(args, lambda client: channel(client, a, b, remove=args.remove))
    print(f'channel {"closed" if args.remove else "open"}: {a} <-> {b}')
    for (source, target), confirmed in zip(((a, b), (b, a)), ready):
        outcome = ('denied' if args.remove else 'delivery OK') if confirmed is True else 'unconfirmed'
        print(f'{source} -> {target}: {outcome}')
    if any(confirmed is not True for confirmed in ready):
        raise SystemExit(3)


def join_command(args):
    from csl_comms_bootstrap import main

    options = ['--relay', args.relay, '--release-sha256', args.release_sha256]
    if args.session:
        options += ['--session', args.session]
    if args.invite_expires_at:
        options += ['--invite-expires-at', args.invite_expires_at]
    if code := main(options):
        raise SystemExit(code)


def uninstall_command(args):
    from csl_comms_join import main

    if code := main(['--uninstall']):
        raise SystemExit(code)
