"""Owner-installed boundary notifications for local and NATS Claude inboxes."""
import argparse
import json
import sqlite3
import sys

from csl_bridge_mailbox import now, timestamp
from csl_bridge_claude_notify import WAKE_TEXT
from csl_bridge_store import BridgeError, Store, compact_message, decode, encode, identifier, name

EVENTS = ('SessionStart', 'UserPromptSubmit', 'PostToolUse', 'Stop')


def hook_session(event, payload, limit, *, ignore_reentrant_stop=True):
    if event not in EVENTS or not isinstance(payload, dict):
        raise BridgeError('Unsupported hook event or input')
    session = payload.get('session_id')
    if not isinstance(session, str) or not 1 <= len(session) <= 200:
        raise BridgeError('Hook requires a bounded session_id')
    if payload.get('hook_event_name', event) != event:
        raise BridgeError('Hook event mismatch')
    if type(limit) is not int or not 1 <= limit <= 20:
        raise BridgeError('Hook limit must be 1..20')
    if ignore_reentrant_stop and event == 'Stop' and payload.get('stop_hook_active') is True:
        return None
    return session


def hook_output(event, text):
    if event == 'PostToolUse':
        return encode({'hookSpecificOutput': {'hookEventName': event, 'additionalContext': text}})
    if event == 'Stop':
        return encode({'decision': 'block', 'reason': text})
    return text


def surface(home, agent, event, payload, include_body=False, limit=10, session_binding=None):
    """Return hook output; surfaced is an emission attempt, never proof of reading."""
    session = hook_session(event, payload, limit)
    if session is None:
        return ''
    store = Store(home)
    try:
        name(agent)
        if agent not in store.agents():
            raise BridgeError('Unknown hook endpoint')
        expected = session_binding if session_binding is not None else store.agents()[agent]
        identifier(expected)
        if session != expected:
            raise BridgeError('Hook session does not match the owner-configured endpoint binding')
        with store.transaction() as db:
            db.execute('CREATE TABLE IF NOT EXISTS mail_surfaced '
                       '(agent TEXT, session TEXT, id TEXT, surfaced_at TEXT, '
                       'PRIMARY KEY(agent,session,id))')
            rows = db.execute('SELECT m.* FROM mail_messages m WHERE direction=\'in\' '
                              'AND target=? AND acknowledged_at IS NULL AND NOT EXISTS '
                              '(SELECT 1 FROM mail_surfaced s WHERE s.agent=? AND s.session=? AND s.id=m.id) '
                              'ORDER BY seq', (agent, agent, session))
            headers = []
            for row in rows:
                envelope = decode(row['envelope'])
                if envelope['expires_at'] and timestamp(envelope['expires_at']) <= timestamp(now()):
                    continue
                item = {'id': row['id'], 'from': {'peer': row['peer'], 'agent': row['source']},
                        'kind': envelope['kind']}
                item['preview'] = compact_message(row['source'], row['id'], envelope['body'], target=agent if row['peer'] == 'agent-hub' else None)
                headers.append(item)
                if len(headers) > limit:
                    break
            if not headers:
                return ''
            more_available = len(headers) > limit
            if more_available:
                headers.pop()
            def render():
                text = '\n\n'.join(item['preview'] for item in headers)
                if more_available:
                    text += '\nMore CSL messages waiting: csl receive.'
                return hook_output(event, text)
            output = render()
            while len(output.encode('utf-8')) > 48000:
                if len(headers) > 1:
                    headers.pop()
                    more_available = True
                else:
                    raise BridgeError('Notification exceeds byte limit')
                output = render()
            db.executemany('INSERT INTO mail_surfaced VALUES(?,?,?,?)',
                           [(agent, session, item['id'], now()) for item in headers])
            return output
    finally:
        store.close()


def surface_nats(home, tenant, agent, event, payload, limit, emit, nats_config=None):
    from csl_bridge_claude_notify import live_session_records
    from csl_nats import ClaudeInbox, agent_name, tenant_name
    from csl_nats_claude_fallback import enrolled_hook, surface_offline
    from csl_native_window import locator_text, parent_window, window_identity, window_locator
    session = hook_session(event, payload, limit, ignore_reentrant_stop=False)
    store = Store(home)
    try:
        inbox = ClaudeInbox(store, tenant_name(tenant), agent_name(agent, registration=True), identifier(session))
        prompt = payload.get('prompt')
        wake_prompt = isinstance(prompt, str) and (prompt == WAKE_TEXT or prompt.startswith(
            f'Another Claude session sent a message:\n{WAKE_TEXT}\n\n'))
        enrolled = enrolled_hook(inbox, nats_config)
        profile = enrolled[2]['claude_config'] if enrolled else None

        def verify_window():
            if profile is None:
                return
            records = live_session_records(profile, session)
            if not records:
                raise HeldWindow('CSL is waiting for a verified live window for this session.')
            here = parent_window(records)
            current = next((window_identity(record) for record in records if record['pid'] == here), None)
            if len(records) > 1 or here is None:
                elsewhere = ', '.join(locator_text(window_locator(record['pid']))
                                      for record in records if record['pid'] != here)
                raise HeldWindow(f'This session is already open elsewhere: {elsewhere}. Close the duplicate window.',
                                 current)
            return current

        def checked_emit(text):
            verify_window()
            emit(text)

        def surface_boundary():
            window = verify_window()
            inbox.surface(lambda text: hook_output(event, text), checked_emit, limit,
                          event=event, wake_prompt=wake_prompt,
                          session_reopened=event == 'SessionStart' and payload.get('source') in ('startup', 'resume'),
                          window=window)

        try:
            verify_window()
            if not surface_offline(inbox, limit, surface_boundary, nats_config):
                surface_boundary()
        except HeldWindow as error:
            if event == 'Stop':
                inbox.finish_held_window_turn(error.window)
                print(str(error), file=sys.stderr)
                if inbox.reopen_required():
                    print('CSL is holding queued mail because the running turn has no recorded window. '
                          'Close all windows for this session, then reopen it once.', file=sys.stderr)
            else:
                emit(hook_output(event, str(error)))
    finally:
        store.close()


class HeldWindow(BridgeError):
    def __init__(self, message, window=None):
        super().__init__(message)
        self.window = window


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--home', required=True)
    parser.add_argument('--agent', required=True)
    parser.add_argument('--event', choices=EVENTS, required=True)
    parser.add_argument('--include-body', action='store_true',
                        help='Compatibility option; compact body previews are now always included')
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--session-binding', help='Explicit owner-only harness-session binding override for this profile')
    parser.add_argument('--nats-hook-session', help='Ignore other sessions in a shared Claude profile')
    parser.add_argument('--nats-tenant', help='Use the registered NATS Claude inbox for this tenant')
    parser.add_argument('--nats-config', help='Explicit local NATS configuration for Claude inbox fallback')
    args = parser.parse_args(argv)
    try:
        raw = sys.stdin.buffer.read(65537)
        if len(raw) > 65536:
            raise BridgeError('Hook input exceeds limit')
        payload = json.loads(raw)
        if (args.nats_hook_session or args.nats_config) and args.nats_tenant is None:
            raise BridgeError('NATS hook settings require --nats-tenant')
        if args.nats_tenant is not None:
            if args.session_binding:
                raise BridgeError('NATS hook requires the exact registered session')
            if args.nats_hook_session and isinstance(payload, dict) and payload.get('session_id') != identifier(args.nats_hook_session):
                return 0
            surface_nats(args.home, args.nats_tenant, args.agent, args.event, payload, args.limit,
                         lambda text: print(text, flush=True), args.nats_config)
            return 0
        output = surface(args.home, args.agent, args.event, payload, args.include_body, args.limit, args.session_binding)
        if output:
            print(output)
        return 0
    except (BridgeError, ValueError, UnicodeError, OSError, sqlite3.Error, RecursionError):
        # Do not leak stdin, transcript paths, bodies or authentication into logs.
        print('CSL boundary notification unavailable; inspect inbox explicitly.', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
