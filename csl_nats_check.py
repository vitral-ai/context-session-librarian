"""Authenticated, model-free delivery checks over the existing recipient adapter."""
import asyncio
import uuid

from csl_bridge_rpc import RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, encode, identifier

CHECK_BODY = 'CSL delivery check.'
WAIT_SECONDS = 20


def readiness(connector, agent, endpoint, *, claude=None):
    from csl_nats_hierarchy import has_instructions, instruction_path, read_instructions

    try:
        if not has_instructions(read_instructions(instruction_path())[0]):
            return 'hierarchy_instructions_missing'
    except (BridgeError, OSError):
        return 'hierarchy_instructions_missing'
    session = endpoint['session']
    if endpoint.get('cli') == 'claude':
        from csl_bridge_claude_notify import NativeWindowError, endpoint as live_endpoint
        try:
            live_endpoint(endpoint['claude_config'], session)
        except NativeWindowError as error:
            return error.state
        except (BridgeError, OSError):
            return 'agent_not_loaded'
        if claude is not None and claude.reopen_required():
            return 'reopen_required'
        return None
    if (connector.client_only or connector.agents.get(agent) != session
            or connector.store.agents().get(agent) != session
            or (connector.attached_threads is not None and session not in connector.attached_threads)):
        return 'agent_not_loaded'
    try:
        thread = connector.ready().call('thread/read', {'threadId': session, 'includeTurns': False})['thread']
        if thread['id'] == session and thread['status']['type'] in ('active', 'idle'):
            return None
    except (RuntimeUnavailable, RuntimeRejected, KeyError):
        pass
    return 'agent_not_loaded'


async def answer(client, ledger, message, envelope, subject, probe):
    from csl_nats import confirm_acked, delivery_fingerprint

    if (type(envelope.get('v')) is not int or envelope['v'] != 1
            or envelope.get('from') != 'csl-control' or envelope.get('to') != client.agent
            or envelope.get('body') != CHECK_BODY or envelope.get('urgency') != 'normal'
            or envelope.get('reply_to') is not None or envelope.get('attachments') or envelope.get('items')):
        raise BridgeError('Invalid NATS delivery check')
    check_id = identifier(envelope.get('id'))
    fingerprint = delivery_fingerprint(envelope)
    row = ledger.get(check_id, fingerprint)
    if row is not None and row['check_step'] is None:
        raise BridgeError('NATS delivery check collides with a non-check receipt')
    if row is not None and row['ack_state'] == 'acked' and row['ack_broker'] == client.broker:
        await message.ack_sync(timeout=3)
        return True
    if row is None:
        # NULL identifies ordinary deliveries. An empty step is a successful check.
        step = await asyncio.to_thread(probe) or ''
        ledger.delivered(check_id, fingerprint, ledger.thread, check_step=step)
    else:
        step = row['check_step']
    if row is not None and row['ack_broker'] == client.broker and row['ack_state'] == 'broker_acked':
        await confirm_acked(client, ledger, check_id, check_step=step)
        return True
    await client.receipt(check_id, 'delivered')
    ledger.mark(check_id, 'ack_intent', client.broker, subject,
                consumer=getattr(client, 'consumer_created', None))
    await message.ack_sync(timeout=3)
    ledger.mark(check_id, 'broker_acked', client.broker)
    await confirm_acked(client, ledger, check_id, check_step=step)
    return True


async def confirm(client, check_id, step):
    from csl_native_window import PROBLEMS

    if (step in PROBLEMS or step == 'reopen_required') and getattr(client, 'native_window_v1', False) is not True:
        step = 'agent_not_loaded'
    if step == 'queue_stalled' and getattr(client, 'queue_stalled_v1', False) is not True:
        step = 'no_reply'
    result = {'id': check_id, 'state': 'failed' if step else 'replied'}
    if step:
        result['step'] = step
    confirmed = await client.request('ctl.check_result', result)
    if confirmed.get('id') != check_id or confirmed.get('state') != result['state']:
        raise BridgeError('Unexpected NATS delivery check receipt')


def owner_check(args):
    from csl_nats import run_cli
    from csl_nats_enrollment import with_owner

    if args.source or args.hub_config or not args.nats_config:
        raise BridgeError('Owner checks require --nats-config without --from or --hub-config')

    async def operation(client):
        return await check(client, agent=args.agent, machine=args.machine, owner=True)

    try:
        result = run_cli(with_owner(args.nats_config, args.owner_creds, operation))
    except BridgeError:
        raise
    except Exception as error:
        raise BridgeError(f'Owner check outcome unconfirmed ({type(error).__name__})') from None
    print(encode(result))
    return 0


async def check(client, *, agent=None, machine=None, owner=False, directional_from=None):
    from csl_nats import ControlRejected, agent_name
    from csl_nats_enrollment import machine as machine_name
    from nats.errors import TimeoutError as NatsTimeout

    async def dispatch(body, **options):
        if directional_from is not None:
            return await client.request('ctl.admin', {**body, 'action': 'comms-channel-check', 'from': directional_from, 'to': agent},
                **options)
        if owner:
            return await client.request('ctl.admin', dict(body, action='check'), **options)
        return await client.request('ctl.check', body, **options)

    if agent:
        names = [agent_name(agent, registration=True)]
    else:
        selector = {'machine': machine_name(machine)} if machine else {}
        discovery = await dispatch(selector)
        names = sorted({agent_name(row['name'], registration=True) for row in discovery['agents']})
    loop = asyncio.get_running_loop()
    deadline = loop.time() + WAIT_SECONDS
    concurrency = asyncio.Semaphore(8)

    async def request(body):
        async with concurrency:
            return await dispatch(body, timeout=2)

    async def one(target):
        check_id = str(uuid.uuid4())
        result = {'id': check_id, 'state': 'unconfirmed', 'times': {}}
        create = {'id': check_id, 'to': target}
        lookup = {'id': check_id}
        query = create
        try:
            async with asyncio.timeout_at(deadline):
                while result['state'] not in ('replied', 'failed'):
                    try:
                        response = await request(query)
                    except ControlRejected as error:
                        if query is lookup and error.code == 'not_found':
                            query = create
                        else:
                            return {'agent': target, 'id': check_id, 'state': 'failed', 'step': error.code,
                                    'times': result.get('times', {})}
                    except (NatsTimeout, OSError):
                        # The create may have landed. Read the same ID first, then
                        # replay that exact create if control has no record.
                        query = lookup
                    else:
                        if response.get('id') != check_id:
                            raise BridgeError('NATS check receipt has a different ID')
                        result = dict(response, times={**result.get('times', {}), **response.get('times', {})})
                        query = lookup
                    if result['state'] not in ('replied', 'failed'):
                        await asyncio.sleep(0.5)
        except TimeoutError:
            pass
        times = result.get('times', {})
        step = result.get('step')
        if result['state'] not in ('replied', 'failed'):
            step = ('request_unconfirmed' if result['state'] == 'unconfirmed'
                    else 'adapter_down' if not times.get('delivered')
                    else 'no_reply' if times.get('acked') else 'no_ack')
        return {'agent': target, 'id': check_id, 'state': result['state'], 'step': step, 'times': times}

    return {'agents': await asyncio.gather(*(one(name) for name in names))}
