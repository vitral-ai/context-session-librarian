"""Persist native turn transitions for the existing NATS receiver to report."""
from datetime import datetime, timedelta, timezone
import uuid


def next_time(previous, observed):
    return max(observed, datetime.fromisoformat(previous) + timedelta(microseconds=1)) if previous else observed


def save_time(db, key, at):
    db.execute('''INSERT INTO nats_turn_clock(tenant,agent,at) VALUES (?,?,?)
        ON CONFLICT(tenant,agent) DO UPDATE SET at=excluded.at''', (*key, at))


def prepare(db):
    db.execute('''CREATE TABLE IF NOT EXISTS nats_turn_events (
        seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
        id TEXT NOT NULL UNIQUE, state TEXT NOT NULL, at TEXT NOT NULL)''')
    db.execute('''CREATE INDEX IF NOT EXISTS nats_turn_route
        ON nats_turn_events(tenant, agent, session, seq)''')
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


def record(db, route, state):
    key = route[:2]
    row = db.execute('SELECT at FROM nats_turn_clock WHERE tenant=? AND agent=?', key).fetchone()
    at = next_time(row['at'] if row else None, datetime.now(timezone.utc)).isoformat()
    db.execute('''INSERT INTO nats_turn_events(tenant,agent,session,id,state,at)
        VALUES (?,?,?,?,?,?)''', (*route, str(uuid.uuid4()), state, at))
    save_time(db, key, at)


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
