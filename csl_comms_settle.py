"""Manage centrally held messages by channel creator and exact pair."""

import re
from datetime import datetime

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


def held_count(value):
    if type(value) is not int or value < 0:
        raise ValueError('Invalid held count')
    return value


def timestamp(value):
    if datetime.fromisoformat(value).utcoffset() is None:
        raise ValueError('Hold timestamps must include a time zone')
    return value


def response_rows(result, key, read_row, *, scoped_pairs):
    rows = result.get(key, [])
    if not isinstance(rows, list):
        raise ValueError('Invalid hold list')
    output = []
    for row in rows:
        a, b = (agent_name(row[field], registration=True) for field in ('a', 'b'))
        if a == b or scoped_pairs and frozenset((a, b)) not in scoped_pairs:
            raise ValueError('Hold row is outside the requested channel scope')
        output.append(dict(a=a, b=b, **read_row(row)))
    return output


def channel_hold(row):
    result = {'settled_at': timestamp(row['settled_at']), 'held_count': held_count(row['held_count'])}
    if 'expires_at' in row:
        result['expires_at'] = timestamp(row['expires_at'])
    return result


def held_message(row):
    return {'id': identifier(row['id']), 'from': agent_name(row['from']),
            'to': agent_name(row['to']), 'accepted_at': timestamp(row['accepted_at'])}


def status_update(row):
    if not isinstance(row['text'], str):
        raise ValueError('Invalid status text')
    return {'agent': agent_name(row['agent'], registration=True), 'id': identifier(row['id']),
            'accepted_at': timestamp(row['accepted_at']), 'text': row['text']}


def settle_response(result, action, body, *, show_latest):
    """Validate the requested scope and return only fields for that view."""
    pairs = {frozenset((pair['a'], pair['b'])) for pair in body.get('channels', ())}
    try:
        if not isinstance(result, dict) or result.get('created_by') != body['created_by']:
            raise ValueError
        if 'channels' not in result:
            raise ValueError
        output = {
            'created_by': body['created_by'],
            'held_count': held_count(result['held_count']),
            'channels': response_rows(result, 'channels', channel_hold, scoped_pairs=pairs),
        }
        if action == 'held':
            output['held'] = response_rows(result, 'held', held_message, scoped_pairs=pairs)
        if action == 'status' and show_latest:
            output['latest_status'] = response_rows(result, 'latest_status', status_update, scoped_pairs=pairs)
        if action == 'resume':
            for label, request_field in (('delivered', 'deliver_ids'), ('dropped', 'drop_ids')):
                if label not in result:
                    continue
                returned = result[label]
                if not isinstance(returned, list):
                    raise ValueError
                ids = [identifier(value) for value in returned]
                selected = set(body.get(request_field, ()))
                limited = label == 'dropped' or body['mode'] == 'select'
                if len(ids) != len(set(ids)) or (limited and not set(ids) <= selected):
                    raise ValueError
                output[label] = ids
    except (KeyError, TypeError, ValueError):
        raise BridgeError('Control returned an invalid or out-of-scope channel hold result') from None
    return output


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
    creator_authenticated = not owner and client.agent == creator
    return settle_response(result, action, body, show_latest=creator_authenticated)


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
