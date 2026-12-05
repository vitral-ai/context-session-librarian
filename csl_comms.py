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
    join.add_argument('--session', help='Adopt an existing native session UUID.')
    join.set_defaults(func=join_command)
    uninstall = actions.add_parser('uninstall', help='Remove the locally installed communication kit.')
    uninstall.set_defaults(func=uninstall_command)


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
    probes = await asyncio.gather(*(check(client, agent=name, owner=True) for name in (a, b)),
                                  return_exceptions=True)
    ready = []
    for name, probe in zip((a, b), probes):
        if isinstance(probe, dict):
            rows = probe.get('agents')
            if isinstance(rows, list) and len(rows) == 1:
                row = rows[0]
                if isinstance(row, dict) and row.get('agent') == name and row.get('state') == 'replied':
                    ready.append(name)
    return ready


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
    print('delivery: ' + ', '.join(f'{name} {"OK" if name in ready else "failed"}' for name in (a, b)))
    if len(ready) != 2:
        raise SystemExit(3)


def join_command(args):
    from csl_comms_bootstrap import main

    options = ['--relay', args.relay]
    if args.session:
        options += ['--session', args.session]
    if code := main(options):
        raise SystemExit(code)


def uninstall_command(args):
    from csl_comms_join import main

    if code := main(['--uninstall']):
        raise SystemExit(code)
