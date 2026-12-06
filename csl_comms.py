"""CSL communications and enrollment commands."""

import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path

from csl_bridge_store import BridgeError


def add_commands(sub):
    comms = sub.add_parser('comms', help='Operate CSL communications.')
    actions = comms.add_subparsers(dest='comms_action', required=True)
    channel = actions.add_parser('channel', help='Open or close a channel, or accept or decline a request.')
    channel.add_argument('a', metavar='A|accept|decline')
    channel.add_argument('b', metavar='B|REQUEST_ID')
    channel.add_argument('--remove', action='store_true')
    add_actor_options(channel)
    channel.set_defaults(func=channel_command)
    channels = actions.add_parser('channels', help='List channels created by an agent.')
    channels.add_argument('--created-by', required=True, metavar='NAME')
    add_actor_options(channels)
    channels.set_defaults(func=channels_command)
    from csl_comms_settle import add_settle
    add_settle(actions)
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
    parser.add_argument('--nats-config', type=Path)
    identity = parser.add_mutually_exclusive_group()
    identity.add_argument('--from', dest='source', help='Use this locally configured agent identity.')
    identity.add_argument('--owner-creds', type=Path, help='Use the machine-local owner credential.')


def run_owner(args, operation):
    from csl_nats import run_cli
    from csl_nats_enrollment import with_owner

    if not args.nats_config:
        raise SystemExit('Owner operations require --nats-config.')
    try:
        return run_cli(with_owner(args.nats_config, args.owner_creds, operation))
    except Exception as error:
        # Some control operations handle credentials. Do not print reply bodies,
        # transport errors, or paths from the remote side.
        raise SystemExit(f'CSL comms operation unconfirmed ({type(error).__name__})') from None


def run_actor(args, operation):
    from csl_agents import local_enrollment, nats_source, sender_routes
    from csl_nats import Client, ControlRejected, agent_name, close_best_effort, config, run_cli

    if args.owner_creds:
        return run_owner(args, operation)
    async def invoke():
        path, source = args.nats_config, args.source
        if path is None:
            if enrollment := local_enrollment(source, sender_routes()):
                source, path, _ = enrollment
            elif fallback := os.environ.get('CSL_NATS_CONFIG'):
                path = Path(fallback)
            else:
                raise BridgeError('No local NATS enrollment found. Supply --from and --nats-config.')
        source = agent_name(nats_source(source, path), registration=True)
        client = await Client.connect_active(config(path), source)
        try:
            return await operation(client)
        finally:
            await close_best_effort(client.connection)

    try:
        return run_cli(invoke())
    except ControlRejected as error:
        if error.code == 'forbidden':
            raise SystemExit('CSL refused this operation for the selected identity.') from None
        if error.code == 'not_found':
            raise SystemExit('CSL could not find this request or resource. Check whether it expired.') from None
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
    needs_consent = action in ('accept', 'decline', 'requests') or (action == 'create' and not owner)
    if needs_consent and getattr(client, 'comms_channel_requests_v1', False) is not True:
        raise BridgeError('This control does not support channel consent requests')
    if owner:
        return await client.request('ctl.admin', dict(action='comms-channels', channel_action=action, **fields),
                                    timeout=OWNER_TIMEOUT)
    return await client.request('ctl.channels', dict(action=action, **fields), timeout=OWNER_TIMEOUT)


async def change_registry_channel(client, a, b, *, remove, owner=False):
    wanted = 'closed' if remove else 'open'
    raw = await registry_request(client, 'remove' if remove else 'create', a=a, b=b, owner=owner)
    pending = isinstance(raw, dict) and raw.get('state') == 'pending' and not (owner or remove)
    record = request_record(raw, 'pending') if pending else registry_record(raw)
    if ({record['a'], record['b']} != {a, b}
            or (record['created_by'] != client.agent if pending else record['state'] != wanted)):
        raise BridgeError('Channel change was not confirmed for the requested pair')
    return record


def request_id(value):
    if not isinstance(value, str) or not value or not value.isprintable() or any(c.isspace() for c in value):
        raise BridgeError('Give a valid channel request ID')
    return value


def request_record(raw, state):
    from csl_nats import agent_name

    try:
        record = {field: raw[field] for field in (
            'request_id', 'a', 'b', 'created_by', 'recipient', 'requested_at', 'expires_at', 'state',
        )}
        request_id(record['request_id'])
        for field in ('a', 'b', 'created_by', 'recipient'):
            agent_name(record[field], registration=True)
        requested, expires = (datetime.fromisoformat(record[field]) for field in ('requested_at', 'expires_at'))
        if (record['state'] != state or record['a'] == record['b']
                or {record['a'], record['b']} != {record['created_by'], record['recipient']}
                or requested.utcoffset() is None or expires.utcoffset() is None or expires <= requested):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise BridgeError('Channel registry returned an invalid consent request') from None
    return record


async def decide_channel_request(client, action, identifier):
    raw = await registry_request(client, action, request_id=request_id(identifier))
    if action == 'accept':
        record = registry_record(raw)
        if (record['state'] != 'open' or record['opened_by'] != client.agent
                or client.agent not in (record['a'], record['b'])):
            raise BridgeError('Channel acceptance was not confirmed for this recipient')
    else:
        record = request_record(raw, 'declined')
        if record['request_id'] != identifier or record['recipient'] != client.agent:
            raise BridgeError('Channel decline was not confirmed for this request')
    return record


async def list_channel_requests(client, *, owner=False):
    raw = await registry_request(client, 'requests', owner=owner)
    if not isinstance(raw, dict) or not isinstance(raw.get('requests'), list):
        raise BridgeError('Channel registry returned an invalid consent list')
    records = [request_record(row, 'pending') for row in raw['requests']]
    if not owner and any(client.agent not in (row['a'], row['b']) for row in records):
        raise BridgeError('Channel registry returned requests outside the caller scope')
    return records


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

    if args.a in ('accept', 'decline'):
        if args.owner_creds or args.remove:
            raise SystemExit('Accept or decline using the requested recipient’s agent identity.')
        record = run_actor(args, lambda client: decide_channel_request(client, args.a, args.b))
        print(f"channel {record['state']}: {record['a']} <-> {record['b']}")
        return
    try:
        a, b = (agent_name(name, registration=True) for name in (args.a, args.b))
    except BridgeError:
        raise SystemExit('Give two registered agent names') from None
    if a == b:
        raise SystemExit('Give two distinct agent names')
    if not args.owner_creds:
        record = run_actor(args, lambda client: change_registry_channel(client, a, b, remove=args.remove))
        if record['state'] == 'pending':
            print(f"channel pending: {record['request_id']} awaits {record['recipient']} until {record['expires_at']}")
        else:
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
