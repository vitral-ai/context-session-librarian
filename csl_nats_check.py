"""Authenticated, model-free delivery checks over the existing recipient adapter."""
import asyncio
import uuid

from csl_bridge_rpc import RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, identifier

CHECK_BODY = 'CSL delivery check.'
WAIT_SECONDS = 20


def readiness(connector, agent, endpoint):
    session = endpoint['session']
    if endpoint.get('cli') == 'claude':
        from csl_bridge_claude_notify import endpoint as live_endpoint
        try:
            live_endpoint(endpoint['claude_config'], session)
        except (BridgeError, OSError):
            return 'agent_not_loaded'
        return None
    if connector.agents.get(agent) != session or connector.store.agents().get(agent) != session:
        return 'agent_not_loaded'
    try:
        current = connector.current(agent)
    except (RuntimeUnavailable, RuntimeRejected, KeyError):
        return 'agent_not_loaded'
    if current['thread_id'] != session or current['status'] not in ('active', 'idle'):
        return 'agent_not_loaded'
    return None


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
    ledger.mark(check_id, 'ack_intent', client.broker, subject)
    await message.ack_sync(timeout=3)
    ledger.mark(check_id, 'broker_acked', client.broker)
    await confirm_acked(client, ledger, check_id, check_step=step)
    return True


async def confirm(client, check_id, step):
    result = {'id': check_id, 'state': 'failed' if step else 'replied'}
    if step:
        result['step'] = step
    confirmed = await client.request('ctl.check_result', result)
    if confirmed.get('id') != check_id or confirmed.get('state') != result['state']:
        raise BridgeError('Unexpected NATS delivery check receipt')


async def check(client, *, agent=None, machine=None):
    from csl_nats import ControlRejected, agent_name
    from csl_nats_enrollment import machine as machine_name
    from nats.errors import TimeoutError as NatsTimeout

    if agent:
        names = [agent_name(agent, registration=True)]
    else:
        selector = {'machine': machine_name(machine)} if machine else {}
        discovery = await client.request('ctl.check', selector)
        names = sorted({agent_name(row['name'], registration=True) for row in discovery['agents']})
    loop = asyncio.get_running_loop()
    deadline = loop.time() + WAIT_SECONDS
    concurrency = asyncio.Semaphore(8)

    async def request(body):
        async with concurrency:
            return await client.request('ctl.check', body, timeout=2)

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
