"""Owner-operated CSL communications and enrollment commands."""

import asyncio
from pathlib import Path

from csl_bridge_store import BridgeError


def add_commands(sub):
    comms = sub.add_parser('comms', help='Operate CSL communications.')
    actions = comms.add_subparsers(dest='comms_action', required=True)
    channel = actions.add_parser('channel', help='Open or close a verified channel between two agents.')
    channel.add_argument('a', metavar='A')
    channel.add_argument('b', metavar='B')
    channel.add_argument('--remove', action='store_true')
    add_owner_options(channel)
    channel.set_defaults(func=channel_command)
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


def run_owner(args, operation):
    from csl_nats import run_cli
    from csl_nats_enrollment import with_owner

    try:
        return run_cli(with_owner(args.nats_config, args.owner_creds, operation))
    except Exception as error:
        # Some control operations handle credentials. Do not print reply bodies,
        # transport errors, or paths from the remote side.
        raise SystemExit(f'CSL comms operation unconfirmed ({type(error).__name__})') from None


async def channel(client, a, b, *, remove):
    from csl_nats_check import check
    from csl_nats_enrollment import OWNER_TIMEOUT

    allowed = not remove
    result = await client.request('ctl.admin', {
        'action': 'pairs', 'pair_action': 'allow' if allowed else 'deny', 'a': a, 'b': b,
    }, timeout=OWNER_TIMEOUT)
    # The owner pair endpoint only responds after checking both directional
    # records locally and on the mirror.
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
