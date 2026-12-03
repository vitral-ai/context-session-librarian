"""Persist native turn transitions for the existing NATS receiver to report."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import time
import uuid


TOOL_ITEMS = frozenset({
    'functionCallOutput', 'plan', 'commandExecution', 'fileChange', 'mcpToolCall',
    'dynamicToolCall', 'collabAgentToolCall', 'subAgentActivity', 'webSearch',
    'imageView', 'imageGeneration', 'sleep',
})
NON_TOOL_ITEMS = frozenset({
    'userMessage', 'hookPrompt', 'agentMessage', 'reasoning', 'contextCompaction',
    'enteredReviewMode', 'exitedReviewMode',
})


@dataclass(frozen=True)
class CausalStart:
    tenant: str
    runtime: object
    turn_id: str
    handoff_id: str
    incoming_id: str


def causal_original(envelope):
    items = envelope['items'] if envelope['kind'] == 'digest' else [envelope]
    # A single native input can contain several independent messages. Never
    # assign one turn's answer to an arbitrary member of that cohort.
    if len(items) != 1:
        return None
    item = items[0]
    purpose = item.get('message_kind')
    if item['kind'] in ('message', 'reply') and (
            purpose in ('task', 'dialog') or purpose is None and item.get('urgency') in ('normal', 'now')):
        return item['id']
    return None


def codex_completion(turn, handoff_id, incoming_id):
    from csl_bridge_store import contains_findings

    if turn.get('status') != 'completed' or turn.get('itemsView') != 'full':
        return None
    items = turn.get('items')
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        return None
    # Native history supplies the exact client input ID. A second input,
    # including an unidentifiable manual steer, invalidates attribution.
    user_inputs = [item.get('clientId') for item in items if item.get('type') == 'userMessage']
    if user_inputs != [handoff_id]:
        return None
    started = turn.get('startedAt')
    if type(started) is not int or started <= 0:
        return None
    try:
        started_at = datetime.fromtimestamp(started, timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        return None
    result = {'provider': 'codex', 'turn_id': turn['id'], 'handoff_id': handoff_id,
              'incoming_ids': [incoming_id], 'started_at': started_at}
    if type(duration := turn.get('durationMs')) is int and duration >= 0:
        result['duration_ms'] = duration
    types = [item.get('type') for item in items]
    if any(isinstance(kind, str) and kind in TOOL_ITEMS for kind in types):
        result['tool_activity'] = True
    elif all(isinstance(kind, str) and kind in NON_TOOL_ITEMS for kind in types):
        result['tool_activity'] = False
    final = next((item.get('text') for item in reversed(items)
                  if item.get('type') == 'agentMessage' and item.get('phase') == 'final_answer'), None)
    if isinstance(final, str) and final and not contains_findings(final):
        result['final_text'] = final.encode('utf-8', errors='replace')[:1024].decode('utf-8', errors='ignore')
    return result


def next_time(previous, observed):
    return max(observed, datetime.fromisoformat(previous) + timedelta(microseconds=1)) if previous else observed


def save_time(db, key, at):
    db.execute('''INSERT INTO nats_turn_clock(tenant,agent,at) VALUES (?,?,?)
        ON CONFLICT(tenant,agent) DO UPDATE SET at=excluded.at''', (*key, at))


def prepare(db):
    db.execute('''CREATE TABLE IF NOT EXISTS nats_turn_events (
        seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
        id TEXT NOT NULL UNIQUE, state TEXT NOT NULL, at TEXT NOT NULL, options TEXT, failure TEXT)''')
    columns = {row['name'] for row in db.execute('PRAGMA table_info(nats_turn_events)')}
    if 'options' not in columns:
        db.execute('ALTER TABLE nats_turn_events ADD COLUMN options TEXT')
    if 'failure' not in columns:
        db.execute('ALTER TABLE nats_turn_events ADD COLUMN failure TEXT')
    db.execute('''CREATE INDEX IF NOT EXISTS nats_turn_route
        ON nats_turn_events(tenant, agent, session, seq)''')
    db.execute('''CREATE TABLE IF NOT EXISTS nats_native_turn (
        tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
        state TEXT NOT NULL, native_id TEXT, PRIMARY KEY(tenant,agent,session))''')
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='nats_turn_clock' AND type='table'").fetchone():
        return
    db.execute('''CREATE TABLE nats_turn_clock (
        tenant TEXT NOT NULL, agent TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY (tenant,agent))''')
    latest = {}
    for row in db.execute('SELECT seq,tenant,agent,at FROM nats_turn_events ORDER BY seq'):
        key = (row['tenant'], row['agent'])
        at = next_time(latest.get(key), datetime.fromisoformat(row['at'])).isoformat()
        if at != row['at']:
            db.execute('UPDATE nats_turn_events SET at=? WHERE seq=?', (at, row['seq']))
        latest[key] = at
    for key, at in latest.items():
        save_time(db, key, at)


def record(db, route, state, options=None):
    key = route[:2]
    row = db.execute('SELECT at FROM nats_turn_clock WHERE tenant=? AND agent=?', key).fetchone()
    at = next_time(row['at'] if row else None, datetime.now(timezone.utc)).isoformat()
    event_id = str(uuid.uuid4())
    db.execute('''INSERT INTO nats_turn_events(tenant,agent,session,id,state,at,options)
        VALUES (?,?,?,?,?,?,?)''', (*route, event_id, state, at, None if options is None else json.dumps(options)))
    save_time(db, key, at)
    return event_id


def observe(db, route, state, native_id=None, *, snapshot=False, completion=None):
    previous = db.execute('''SELECT state,native_id FROM nats_native_turn
        WHERE tenant=? AND agent=? AND session=?''', route).fetchone()
    if previous is not None and previous['state'] == state == 'running':
        if snapshot and native_id is None:
            return
        if native_id is not None and previous['native_id'] is None:
            # Adopt the exact ID when an event follows a metadata-only start.
            db.execute('UPDATE nats_native_turn SET native_id=? WHERE tenant=? AND agent=? AND session=?',
                       (native_id, *route))
            return
    if snapshot and state == 'idle':
        if previous is None:
            # A pre-upgrade FIFO may still contain a running event. Reconcile
            # after the entire FIFO, including any ordered complete.
            queued = db.execute('''SELECT state FROM nats_turn_events WHERE tenant=? AND agent=? AND session=?
                AND state IN ('running','idle') ORDER BY seq DESC LIMIT 1''', route).fetchone()
            if queued is None or queued['state'] == 'idle':
                return
        elif previous['state'] == 'idle':
            return
        else:
            native_id = previous['native_id']
    if previous is not None and previous['native_id'] == native_id:
        # A Codex turn can start and end once. Claude can only dedupe snapshots
        # because its hooks report state without a native turn ID.
        if (native_id is not None and (previous['state'] == state or previous['state'] == 'idle')
                or snapshot and previous['state'] == state):
            return
    record(db, route, state, completion)
    db.execute('''INSERT INTO nats_native_turn VALUES (?,?,?,?,?)
        ON CONFLICT(tenant,agent,session) DO UPDATE SET state=excluded.state,native_id=excluded.native_id''',
               (*route, state, native_id))


def complete(settings, agent, options):
    from csl_bridge_store import BridgeError, Store

    if options.get('with') == agent:
        raise BridgeError('Completion requires a different agent for --with')
    endpoint = settings['agents'][agent]
    home = endpoint['mailbox_home'] if endpoint.get('cli') == 'claude' else settings['connector_home']
    route = (settings['tenant'], agent, endpoint['session'])
    store = Store(home)
    try:
        with store.transaction() as db:
            binding = db.execute('SELECT thread FROM agents WHERE name=?', (agent,)).fetchone()
            if not binding or binding['thread'] != route[2]:
                raise BridgeError('Local completion does not match the enrolled session')
            prepare(db)
            event_id = record(db, route, 'complete', options)
        deadline = time.monotonic() + 20
        while rows := store.rows('SELECT failure FROM nats_turn_events WHERE id=?', (event_id,)):
            if failure := rows[0]['failure']:
                with store.transaction() as db:
                    db.execute('DELETE FROM nats_turn_events WHERE id=?', (event_id,))
                return {'id': event_id, 'state': 'failed', 'reason': failure}
            if time.monotonic() >= deadline:
                return {'id': event_id, 'state': 'pending'}
            time.sleep(0.1)
        return {'id': event_id, 'state': 'complete'}
    finally:
        store.close()


async def report(client, store, route):
    from csl_nats import ControlRejected
    from csl_bridge_store import BridgeError

    events = store.rows('''SELECT id,state,at,options FROM nats_turn_events
        WHERE tenant=? AND agent=? AND session=? AND failure IS NULL ORDER BY seq LIMIT 8''', route)
    for event in events:
        options = event.pop('options')
        try:
            if event['state'] == 'complete':
                if not getattr(client, 'ordered_complete', False):
                    from csl_version import build_version
                    hello = await client.request('ctl.hello', {'client_version': build_version()}, timeout=2)
                    if hello.get('ordered_complete') is not True:
                        return False
                    client.ordered_complete = True
                body = {'id': event['id'], 'at': event['at'], **json.loads(options)}
                result = await client.request('ctl.complete', body, timeout=2)
            else:
                if event['state'] == 'idle' and options and getattr(client, 'turn_completion_v1', False):
                    event['completion'] = json.loads(options)
                result = await client.request('ctl.turn', event, timeout=2)
        except ControlRejected as error:
            if error.code == 'not_found' and str(error) == 'unknown control operation':
                return False
            if event['state'] == 'complete' and error.code in ('invalid', 'forbidden', 'not_found') and not error.uncertain:
                with store.transaction() as db:
                    db.execute('UPDATE nats_turn_events SET failure=? WHERE id=?', (error.code, event['id']))
                continue
            raise
        if result.get('id') != event['id'] or result.get('state') != event['state']:
            raise BridgeError('Unexpected NATS turn receipt')
        with store.transaction() as db:
            db.execute('DELETE FROM nats_turn_events WHERE id=?', (event['id'],))
    return True
