"""Manage centrally held messages by channel creator and exact pair."""

import re

from csl_bridge_store import BridgeError, encode, identifier
from csl_nats import agent_name
from csl_nats_enrollment import OWNER_TIMEOUT


def duration(value):
    match = re.fullmatch(r'([1-9][0-9]{0,8})([smhd])', value)
    if not match:
        raise ValueError('Use a positive duration such as 2h or 30m.')
    count, unit = match.groups()
    return int(count) * {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}[unit]


def select_channels(records, selectors):
    pairs = []
    for selector in selectors:
        matches = set()
        for record in records:
            a, b = record['a'], record['b']
            if selector in (f'{a}-{b}', f'{b}-{a}', f'{a}:{b}', f'{b}:{a}'):
                matches.add(tuple(sorted((a, b))))
        if len(matches) != 1:
            raise BridgeError('Each channel must match one listed pair. Use A:B to disambiguate names.')
        a, b = matches.pop()
        if {'a': a, 'b': b} in pairs:
            raise BridgeError('Specify each channel at most once.')
        pairs.append({'a': a, 'b': b})
    return pairs


def add_settle(actions):
    from csl_comms import add_actor_options

    settle = actions.add_parser('settle', help='Hold traffic on an agent’s channels or inspect its hold.')
    settle.add_argument('view', nargs='?', choices=('status', 'held'))
    settle.add_argument('--for', dest='duration', type=duration, metavar='DURATION')
    settle.add_argument('--renew', action='store_true')
    settle.set_defaults(func=settle_command)
    resume = actions.add_parser('resume', help='Resume held channels or select exact messages to deliver or drop.')
    resume.add_argument('--all', action='store_true', help='Release all held messages in order.')
    resume.add_argument('--deliver', action='append', default=[], type=identifier, metavar='UUID')
    resume.add_argument('--drop', action='append', default=[], type=identifier, metavar='UUID')
    resume.set_defaults(func=resume_command)
    for parser in (settle, resume):
        parser.add_argument('--created-by', required=True, metavar='NAME')
        parser.add_argument('--channel', action='append', default=[], metavar='A-B')
        add_actor_options(parser)


async def settle_request(client, action, creator, selectors, *, owner=False, **fields):
    from csl_comms import list_registry_channels

    if not owner and getattr(client, 'comms_settle_v1', False) is not True:
        raise BridgeError('This control does not support channel holds')
    body = {'created_by': creator, **fields}
    if selectors:
        records = await list_registry_channels(client, creator, owner=owner)
        if action in ('settle', 'renew'):
            records = [record for record in records if record['state'] == 'open']
        body['channels'] = select_channels(records, selectors)
    if owner:
        result = await client.request('ctl.admin', dict(action='comms-settle', settle_action=action, **body),
                                      timeout=OWNER_TIMEOUT)
    else:
        result = await client.request('ctl.settle', dict(action=action, **body), timeout=OWNER_TIMEOUT)
    if not isinstance(result, dict):
        raise BridgeError('Channel hold result was not confirmed')
    return result


def run_settle(args, action, **fields):
    from csl_comms import run_actor

    try:
        creator = agent_name(args.created_by)
    except BridgeError:
        raise SystemExit('Give a valid channel creator name') from None
    result = run_actor(args, lambda client: settle_request(
        client, action, creator, args.channel, owner=bool(args.owner_creds), **fields))
    print(encode(result))


def settle_command(args):
    if args.view and (args.renew or args.duration is not None):
        raise SystemExit('Use --renew and --for only when setting a hold.')
    fields = {} if args.duration is None else {'ttl_seconds': args.duration}
    run_settle(args, args.view or ('renew' if args.renew else 'settle'), **fields)


def resume_command(args):
    selected = args.deliver + args.drop
    if args.all == bool(selected):
        raise SystemExit('Use --all or select message IDs with --deliver and --drop.')
    if len(set(selected)) != len(selected):
        raise SystemExit('Specify each held message ID exactly once.')
    if args.all:
        run_settle(args, 'resume', mode='all')
        return
    run_settle(args, 'resume', mode='select', deliver_ids=args.deliver, drop_ids=args.drop)
