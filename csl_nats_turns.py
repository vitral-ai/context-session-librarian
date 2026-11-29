"""Persist native turn transitions for the existing NATS receiver to report."""
from datetime import datetime, timezone
import uuid


def prepare(db):
    db.execute('''CREATE TABLE IF NOT EXISTS nats_turn_events (
        seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
        id TEXT NOT NULL UNIQUE, state TEXT NOT NULL, at TEXT NOT NULL)''')
    db.execute('''CREATE INDEX IF NOT EXISTS nats_turn_route
        ON nats_turn_events(tenant, agent, session, seq)''')


def record(db, route, state):
    db.execute('''INSERT INTO nats_turn_events(tenant,agent,session,id,state,at)
        VALUES (?,?,?,?,?,?)''',
               (*route, str(uuid.uuid4()), state, datetime.now(timezone.utc).isoformat()))


async def report(client, store, route):
    from csl_nats import ControlRejected
    from csl_bridge_store import BridgeError

    events = store.rows('''SELECT id,state,at FROM nats_turn_events
        WHERE tenant=? AND agent=? AND session=? ORDER BY seq LIMIT 8''', route)
    for event in events:
        try:
            result = await client.request('ctl.turn', event, timeout=2)
        except ControlRejected as error:
            if error.code == 'not_found' and str(error) == 'unknown control operation':
                return False
            raise
        if result.get('id') != event['id'] or result.get('state') != event['state']:
            raise BridgeError('Unexpected NATS turn receipt')
        with store.transaction() as db:
            db.execute('DELETE FROM nats_turn_events WHERE id=?', (event['id'],))
    return True
