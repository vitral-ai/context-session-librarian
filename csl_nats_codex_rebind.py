"""Durable provisioning journal for an exact, same-host Codex rebind."""
from csl_bridge_store import BridgeError, encode, identifier


ACTIONS = {'rebind-prepare', 'rebind-commit', 'rebind-abort'}


def prepare_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS nats_codex_rebinds (
        id TEXT PRIMARY KEY, name TEXT NOT NULL, source TEXT NOT NULL,
        target TEXT NOT NULL, phase TEXT NOT NULL, failure_step TEXT)''')
    db.execute('''CREATE UNIQUE INDEX IF NOT EXISTS nats_codex_rebind_name
        ON nats_codex_rebinds(name) WHERE phase IN ('preparing','prepared','committing')''')
    db.execute('''CREATE UNIQUE INDEX IF NOT EXISTS nats_codex_rebind_target
        ON nats_codex_rebinds(target) WHERE phase IN ('preparing','prepared','committing')''')


def protected(store, name, session=None):
    return bool(store.rows('''SELECT 1 FROM nats_codex_rebinds
        WHERE phase IN ('preparing','prepared','committing') AND (name=? OR target=?)''', (name, session)))


def apply(machine, name, request):
    from csl_nats import config
    from csl_nats_machine import APPLY_ERRORS, read_private, write_private

    if (set(request) != {'action', 'name', 'cli', 'operation_id', 'from_thread', 'thread'}
            or request['cli'] != 'codex'):
        raise BridgeError('Invalid Codex rebind request')
    action = request['action']
    operation, source, target = map(identifier, (request['operation_id'], request['from_thread'], request['thread']))
    if source == target:
        raise BridgeError('Choose a distinct target thread')
    store = machine.connector.store
    reply = lambda state, step: {'operation_id': operation, 'state': state, 'step': step}
    machine.step = 'rebind_preflight'
    rows = store.rows('SELECT name,source,target,phase,failure_step FROM nats_codex_rebinds WHERE id=?', (operation,))
    record = rows[0] if rows else None
    if record and (record['name'], record['source'], record['target']) != (name, source, target):
        raise BridgeError('Rebind operation is bound to another mapping')
    phase = record['phase'] if record else None
    if phase == 'aborted':
        if action == 'rebind-prepare' and record['failure_step']:
            return reply('failed', record['failure_step'])
        return reply('aborted', 'complete')
    if phase == 'committed' and action == 'rebind-abort':
        return reply('failed', 'already_committed')

    def saved(phase, failure_step=None):
        with store.transaction() as db:
            db.execute('UPDATE nats_codex_rebinds SET phase=?,failure_step=? WHERE id=?',
                       (phase, failure_step, operation))

    receivers = machine.receivers
    reserved = phase == 'preparing'

    def ready(raw):
        machine.step = 'receiver_ready'
        configured = config(receivers.path, excluded_agents=set(raw['agents']) - {name})
        if not receivers.start(configured, name, configured['agents'][name]).wait(1):
            return reply('failed', 'receiver_ready')
        return reply('ready', 'complete')

    try:
        raw = read_private(receivers.path)
        endpoint = raw['agents'].get(name)
        if not endpoint or endpoint.get('cli', 'codex') != 'codex':
            return reply('failed', 'source_binding')
        allowed = {source, target} if phase == 'committing' else {target if phase == 'committed' else source}
        local = store.agents()
        if endpoint['session'] not in allowed or local.get(name) not in allowed:
            return reply('failed', 'source_binding')
        if (any(other != name and row['session'] == target for other, row in raw['agents'].items())
                or any(other != name and session == target for other, session in local.items())):
            return reply('failed', 'target_conflict')
        if action == 'rebind-abort':
            if phase not in ('preparing', 'prepared'):
                return reply('failed', 'already_committing' if phase else 'unknown_operation')
            if pause := receivers.paused(name):
                if (pause['session'], pause['operation']) != (source, operation):
                    return reply('failed', 'source_busy')
                if receivers.move_pause(name, source, operation, resume=True)['state'] != 'resumed':
                    return reply('failed', 'source_resume')
            saved('aborted')
            return reply('aborted', 'complete')
        if phase == 'committed':
            machine.step = 'native_attachment'
            if not machine.connector.attach_loaded_thread(target):
                return reply('pending', 'native_thread_not_loaded')
            return ready(raw)
        if action == 'rebind-prepare':
            if phase == 'prepared':
                return reply('prepared', 'complete')
            if phase == 'committing':
                return reply('failed', 'already_committing')
            if phase is None:
                if protected(store, name, target) or receivers.paused(name):
                    return reply('failed', 'source_busy')
                with store.transaction() as db:
                    db.execute("INSERT INTO nats_codex_rebinds VALUES(?,?,?,?,'preparing',NULL)",
                               (operation, name, source, target))
                reserved = True
            machine.step = 'native_attachment'
            if not machine.connector.attach_loaded_thread(target):
                saved('aborted', 'native_thread_not_loaded')
                return reply('failed', 'native_thread_not_loaded')
            saved('prepared')
            return reply('prepared', 'complete')
        if phase not in ('prepared', 'committing'):
            return reply('failed', 'not_prepared')
        machine.step = 'native_attachment'
        if not machine.connector.attach_loaded_thread(target):
            # Once the source is paused, the same operation must retry. A
            # terminal failure here would invite control to abort its claim.
            return reply('pending' if phase == 'committing' else 'failed', 'native_thread_not_loaded')
        if phase == 'prepared':
            machine.step = 'source_drain'
            if receivers.move_pause(name, source, operation)['state'] != 'paused':
                return reply('failed', 'source_busy')
            saved('committing')
        # A lost response can leave either disk representation ahead. The exact
        # persistent move pause keeps both possible bindings from consuming
        # until the ordered commit below has made them agree.
        machine.step = 'local_binding'
        with receivers.lock, machine.connector.locks[name], store.transaction() as db:
            pause = receivers.paused(name)
            if not pause or (pause['session'], pause['operation'], pause['state']) != (source, operation, 'paused'):
                raise BridgeError('Exact source pause is missing')
            if db.execute('UPDATE agents SET thread=? WHERE name=? AND thread IN (?,?)',
                          (target, name, source, target)).rowcount != 1:
                raise BridgeError('Exact Codex source mapping is missing')
            endpoint['session'] = target
            write_private(receivers.path, encode(raw))
            machine.connector.agents[name] = target
            db.execute('DELETE FROM nats_move_pauses WHERE agent=? AND session=? AND operation=?',
                       (name, source, operation))
            db.execute("UPDATE nats_codex_rebinds SET phase='committed' WHERE id=?", (operation,))
        return ready(raw)
    except APPLY_ERRORS:
        if action == 'rebind-prepare' and reserved:
            try:
                saved('aborted', machine.step)
            except APPLY_ERRORS:
                return reply('pending', 'rebind_prepare')
        return reply('failed', machine.step)
