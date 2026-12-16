"""Opt-in CSL NATS transport. The core CLI does not import nats-py at startup."""
import asyncio
from collections import UserString
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shlex
import sqlite3
import ssl
import stat
import sys
import time
from urllib.parse import urlsplit
import uuid

from csl_bridge_rpc import RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, NativeOperationThreadMismatch, Store, contains_findings, encode, frame_message, identifier
import csl_nats_turns
from csl_version import build_version

ENROLLMENT_TEST_BODY = 'CSL onboarding delivery test.'
NATIVE_PEER = '_nats'  # Outside the public bridge peer namespace.
CI_SOURCE = 'ci-notices'
RESERVED_AGENTS = {'owner', 'csl-control', 'csl-ci', CI_SOURCE, 'hub-notifier'}
MAX_BODY = 48 * 1024
MAX_DIGEST = 512 * 1024
CLAUDE_PENDING_LIMIT = 32
CLAUDE_PROGRESS_INTERVAL = 60
CODEX_PENDING_LIMIT = 32
CODEX_EXPIRY_INTERVAL = 15
CODEX_PROGRESS_INTERVAL = 60
CLAUDE_WAKE_TIMEOUT = 60
MESSAGE_KINDS = ('message', 'reply', 'ci', 'system', 'reminder')
STREAM = 'CSL_MSG'
JS_CONSUMER_NOT_FOUND = 10014
OUTBOX_SECONDS = 15 * 60
LOG = logging.getLogger(__name__)
CONNECTION_CLOSE_TIMEOUT = 5
CLOSING_CONNECTION = ContextVar('nats_closing_connection', default=False)


async def report_nats_error(error):
    if (CLOSING_CONNECTION.get() and isinstance(error, ssl.SSLError)
            and getattr(error, 'reason', None) == 'APPLICATION_DATA_AFTER_CLOSE_NOTIFY'):
        LOG.debug('NATS TLS shutdown reported trailing application data')
        return
    logging.getLogger('nats.aio.client').error('nats: encountered error', exc_info=error)


async def close_best_effort(connection):
    closing = CLOSING_CONNECTION.set(True)
    try:
        try:
            async with asyncio.timeout(CONNECTION_CLOSE_TIMEOUT):
                await connection.close()
        except (TimeoutError, asyncio.CancelledError):
            # nats-py marks the client closed before flushing and closing the
            # transport. Another Client.close() would return without closing it.
            transport = getattr(connection, '_transport', None)
            if transport is not None:
                transport.close()
            raise
    except Exception as error:
        # Cleanup must preserve the control result or the error that led here.
        LOG.debug('NATS connection close failed (%s)', type(error).__name__)
    finally:
        CLOSING_CONNECTION.reset(closing)


class ControlRejected(BridgeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.uncertain = code == 'invalid' and message == 'control operation unavailable'
        self.reply_parent_missing = code == 'not_found' and message == 'reply target does not belong to this pair'


def agent_name(value, *, registration=False):
    if (not isinstance(value, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{1,62}', value)
            or registration and value in RESERVED_AGENTS):
        raise BridgeError('Invalid NATS agent name')
    return value


def tenant_name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,62}', value):
        raise BridgeError('Invalid NATS tenant')
    return value


def private_file(path):
    path = Path(path).expanduser()
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise BridgeError('NATS configuration and credentials must be owned private files')
    return path


def config(path, *, load_agents=True, excluded_agents=(), quarantine=False):
    try:
        settings = json.loads(private_file(path).read_text(encoding='utf-8'))
        if set(settings) != {'tenant', 'servers', 'cafile', 'connector_home', 'agents'}:
            raise ValueError
        tenant_name(settings['tenant'])
        if not isinstance(settings['servers'], list) or not settings['servers']:
            raise ValueError
        for server in settings['servers']:
            url = urlsplit(server)
            if (url.scheme not in ('tls', 'wss') or not url.hostname or url.username or url.password or
                    url.query or url.fragment or (url.scheme == 'tls' and url.path not in ('', '/'))):
                raise ValueError
        settings['connector_home'] = Path(settings['connector_home']).expanduser().absolute()
        agents = settings['agents']
        settings['agents'] = {}
        if not isinstance(agents, dict):
            raise ValueError
        if load_agents:
            for agent, endpoint in agents.items():
                if agent in excluded_agents:
                    continue
                try:
                    validate_endpoint(agent, endpoint)
                except (BridgeError, OSError, AttributeError, KeyError, ValueError, TypeError) as error:
                    if not quarantine:
                        raise
                    LOG.warning('Quarantined invalid NATS receiver configuration for %r (%s)',
                                agent, type(error).__name__)
                    continue
                settings['agents'][agent] = endpoint
        return settings
    except (AttributeError, KeyError, ValueError, TypeError) as error:
        raise BridgeError('Invalid NATS adapter configuration') from error


def validate_endpoint(agent, endpoint):
    agent_name(agent, registration=True)
    if endpoint.get('cli') == 'none':
        # A runtime or machine identity: a credential to make control requests
        # with, and no native session, mailbox or receiver.
        if set(endpoint) != {'cli', 'credentials'}:
            raise ValueError
        endpoint['credentials'] = private_file(endpoint['credentials'])
        return
    fields = {'credentials', 'session'}
    if endpoint.get('cli', 'codex') == 'claude':
        fields |= {'cli', 'mailbox_home', 'claude_config'}
        for key in ('mailbox_home', 'claude_config'):
            endpoint[key] = Path(endpoint[key]).expanduser().absolute()
    elif endpoint.get('cli') == 'codex':
        fields.add('cli')
    if set(endpoint) != fields:
        raise ValueError
    identifier(endpoint['session'])
    endpoint['credentials'] = private_file(endpoint['credentials'])


def body_text(value):
    try:
        if isinstance(value, str) and len(value.encode('utf-8')) <= MAX_BODY:
            return value
    except UnicodeError:
        pass
    raise BridgeError('NATS message body must be UTF-8 text of at most 48 KiB')


def validate_envelope(envelope, agent):
    if (not isinstance(envelope, dict) or type(envelope.get('v')) is not int or envelope['v'] != 1
            or envelope.get('to') != agent):
        raise BridgeError('Invalid NATS inbox envelope')
    identifier(envelope.get('id'))
    agent_name(envelope.get('from'))
    body_text(envelope.get('body'))
    if envelope.get('kind') not in MESSAGE_KINDS or envelope.get('items'):
        raise BridgeError('Unsupported NATS inbox envelope')
    from csl_nats_tools import attachments
    attachments(envelope.get('attachments', []))


def delivery_members(envelope, agent, size):
    if not isinstance(envelope, dict) or envelope.get('kind') != 'digest':
        validate_envelope(envelope, agent)
        return []
    items = envelope.get('items')
    if (size > MAX_DIGEST or envelope.get('from') != 'csl-control' or envelope.get('body') != ''
            or not isinstance(items, list) or not items):
        raise BridgeError('Invalid NATS digest')
    validate_envelope(dict(envelope, kind='system', items=[]), agent)
    seen = {envelope['id']}
    members = []
    for item in items:
        validate_envelope(item, agent)
        message_id = item['id']
        if message_id in seen:
            raise BridgeError('Duplicate message in NATS digest')
        seen.add(message_id)
        members.append(message_id)
    return members


def message_text(item, config_path):
    text = frame_message(item['from'], item['id'], None, item['body'])
    for file in item.get('attachments', []):
        command = shlex.join(['csl', 'fetch', file['id'], '--from', item['to'],
                              '--nats-config', str(config_path)])
        text += f"\nFile ({file['size']} bytes): {file['name']!r} — {command}"
    if item['from'] in RESERVED_AGENTS or item['from'] == item['to']:
        return text
    command = shlex.join(['csl', 'reply', item['id'], '--from', item['to'], '--to', item['from'],
                          '--nats-config', str(config_path), '--text', '...'])
    return text + '\nReply via NATS: ' + command


def delivery_parts(envelope, config_path):
    if envelope.get('kind') == 'digest':
        return [message_text(item, config_path) for item in envelope['items']]
    return [message_text(envelope, config_path)]


def raw_fingerprint(envelope):
    return hashlib.sha256(encode(envelope).encode('utf-8')).hexdigest()


def delivery_fingerprint(envelope):
    semantic = {key: value for key, value in envelope.items() if key != 'session_id'}
    if semantic['kind'] == 'digest':
        semantic.pop('created_at', None)
        semantic.pop('part', None)
        semantic['items'] = [delivery_fingerprint(item) for item in semantic['items']]
    return raw_fingerprint(semantic)


def claude_wake_clock():
    boot = Path('/proc/sys/kernel/random/boot_id').read_text(encoding='ascii').strip()
    return boot, time.clock_gettime(time.CLOCK_BOOTTIME)


class ClaudeInbox:
    def __init__(self, store, tenant, agent, session):
        self.store = store
        self.route = (tenant, agent, session)
        with store.transaction() as db:
            self.require_session(db)
            csl_nats_turns.prepare(db)
            db.execute('''CREATE TABLE IF NOT EXISTS nats_claude_inbox (
                seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
                id TEXT NOT NULL, fingerprint TEXT NOT NULL, body TEXT NOT NULL,
                woke INTEGER NOT NULL DEFAULT 0, surfaced INTEGER NOT NULL DEFAULT 0,
                UNIQUE (tenant, agent, id))''')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(nats_claude_inbox)')}
            if 'wake_sent' not in columns:
                db.execute('ALTER TABLE nats_claude_inbox ADD COLUMN wake_sent INTEGER NOT NULL DEFAULT 0')
                db.execute('UPDATE nats_claude_inbox SET wake_sent=1 WHERE woke!=0')
            if 'move_unshown' not in columns:
                db.execute('ALTER TABLE nats_claude_inbox ADD COLUMN move_unshown INTEGER NOT NULL DEFAULT 0')
            db.execute('''CREATE TABLE IF NOT EXISTS nats_claude_turns (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
                running INTEGER NOT NULL DEFAULT 0, wake_pending INTEGER NOT NULL DEFAULT 0,
                wake_incarnation TEXT, wake_sent_at REAL NOT NULL DEFAULT 0, wake_boot TEXT,
                PRIMARY KEY (tenant,agent,session))''')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(nats_claude_turns)')}
            boot, now = claude_wake_clock()
            if 'wake_sent_at' not in columns:
                db.execute('ALTER TABLE nats_claude_turns ADD COLUMN wake_sent_at REAL NOT NULL DEFAULT 0')
            if 'wake_boot' not in columns:
                db.execute('ALTER TABLE nats_claude_turns ADD COLUMN wake_boot TEXT')
                db.execute('''UPDATE nats_claude_turns SET wake_sent_at=?,wake_boot=?
                    WHERE wake_pending=1''', (now, boot))
            if 'move_operation' not in columns:
                db.execute('ALTER TABLE nats_claude_turns ADD COLUMN move_operation TEXT')
            if 'running_window' not in columns:
                db.execute('ALTER TABLE nats_claude_turns ADD COLUMN running_window TEXT')
            db.execute('''INSERT OR IGNORE INTO nats_claude_turns(tenant,agent,session,wake_pending,wake_sent_at,wake_boot)
                VALUES (?,?,?,EXISTS(SELECT 1 FROM nats_claude_inbox
                    WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND body!='' AND woke!=0),?,?)''',
                       (*self.route, *self.route, now, boot))
            db.execute('''CREATE TABLE IF NOT EXISTS nats_claude_digests (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
                id TEXT NOT NULL, fingerprint TEXT NOT NULL,
                PRIMARY KEY (tenant, agent, id))''')

    def require_session(self, db):
        row = db.execute('SELECT thread FROM agents WHERE name=?', (self.route[1],)).fetchone()
        if not row or row['thread'] != self.route[2]:
            raise BridgeError('NATS Claude inbox does not match the registered session')

    def move_guard(self, operation, *, pause):
        with self.store.transaction() as db:
            self.require_session(db)
            if pause:
                return db.execute('''UPDATE nats_claude_turns SET move_operation=?
                    WHERE tenant=? AND agent=? AND session=? AND running=0 AND wake_pending=0
                    AND (move_operation IS NULL OR move_operation=?)''',
                                  (operation, *self.route, operation)).rowcount == 1
            db.execute('''UPDATE nats_claude_turns SET move_operation=NULL
                WHERE tenant=? AND agent=? AND session=? AND move_operation=?''', (*self.route, operation))
            return True

    def move_paused(self):
        with self.store.transaction() as db:
            self.require_session(db)
            row = db.execute('''SELECT move_operation FROM nats_claude_turns
                WHERE tenant=? AND agent=? AND session=?''', self.route).fetchone()
            return bool(row['move_operation'])

    def retire(self, envelope):
        with self.store.transaction() as db:
            self.require_session(db)
            # An empty body on an unsurfaced row is an abandoned witness. Keep
            # its ID and fingerprint, and leave already surfaced history intact.
            db.execute('''UPDATE nats_claude_inbox SET body='',woke=0,wake_sent=0
                WHERE tenant=? AND agent=? AND session=? AND id=? AND surfaced=0
                AND fingerprint IN (?,?)''',
                       (*self.route, envelope['id'], delivery_fingerprint(envelope), raw_fingerprint(envelope)))

    def stage(self, envelope, fingerprint, *, config_path):
        with self.store.transaction() as db:
            self.require_session(db)
            row = db.execute('''SELECT session,fingerprint,surfaced,body FROM nats_claude_inbox
                WHERE tenant=? AND agent=? AND id=?''', (*self.route[:2], envelope['id'])).fetchone()
            is_digest = envelope['kind'] == 'digest'
            if row:
                if row['session'] != self.route[2] or row['fingerprint'] not in (delivery_fingerprint(envelope), raw_fingerprint(envelope)):
                    raise BridgeError('NATS Claude inbox ID collision')
                if not is_digest:
                    self.verify_unshown(db, row, envelope, config_path)
                return self.route[2] if row['surfaced'] else None
            digest = db.execute('''SELECT session,fingerprint FROM nats_claude_digests
                WHERE tenant=? AND agent=? AND id=?''', (*self.route[:2], envelope['id'])).fetchone()
            if digest and (not is_digest or (digest['session'], digest['fingerprint']) != (self.route[2], fingerprint)):
                raise BridgeError('NATS Claude digest ID collision')
            if is_digest and not digest:
                db.execute('INSERT INTO nats_claude_digests VALUES (?,?,?,?,?)', (*self.route, envelope['id'], fingerprint))
            surfaced = True
            for item in envelope['items'] if is_digest else [envelope]:
                member_id = item['id']
                member_fingerprint = delivery_fingerprint(item)
                prior = db.execute('''SELECT session,fingerprint,surfaced,body FROM nats_claude_inbox
                    WHERE tenant=? AND agent=? AND id=?''', (*self.route[:2], member_id)).fetchone()
                if prior:
                    if prior['session'] != self.route[2] or prior['fingerprint'] not in (member_fingerprint, raw_fingerprint(item)):
                        raise BridgeError('NATS Claude inbox member ID collision')
                    self.verify_unshown(db, prior, item, config_path)
                    surfaced = surfaced and bool(prior['surfaced'])
                    continue
                if db.execute('SELECT 1 FROM nats_claude_digests WHERE tenant=? AND agent=? AND id=?',
                              (*self.route[:2], member_id)).fetchone():
                    raise BridgeError('NATS Claude digest ID collision')
                part = message_text(item, config_path)
                db.execute('''INSERT INTO nats_claude_inbox
                    (tenant,agent,session,id,fingerprint,body,move_unshown) VALUES (?,?,?,?,?,?,1)''',
                           (*self.route, member_id, member_fingerprint, encode([part])))
                surfaced = False
            return self.route[2] if surfaced else None

    def verify_unshown(self, db, row, item, config_path):
        # Replayed exact broker envelopes can establish provenance for older
        # per-message rows; matching rendered headers alone cannot.
        if not row['surfaced'] and row['body'] == encode([message_text(item, config_path)]):
            db.execute('''UPDATE nats_claude_inbox SET move_unshown=1
                WHERE tenant=? AND agent=? AND session=? AND id=?''', (*self.route, item['id']))

    def wake_waiting(self, claude_config):
        from csl_bridge_claude_notify import wake, wake_incarnation
        from csl_native_window import window_departed
        with self.store.transaction() as db:
            self.require_session(db)
            turn = db.execute('''SELECT running,running_window,wake_pending,wake_incarnation,wake_sent_at,wake_boot,move_operation
                FROM nats_claude_turns
                WHERE tenant=? AND agent=? AND session=?''', self.route).fetchone()
            if turn['move_operation']:
                return
            if turn['running']:
                owner = turn['running_window']
                if not owner or not window_departed(owner):
                    return
                self.finish_window_turn(db, owner)
            waiting = db.execute('''SELECT 1 FROM nats_claude_inbox
                WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND body!='' LIMIT 1''', self.route).fetchone()
            boot, now = claude_wake_clock()
            fresh = (turn['wake_pending'] and turn['wake_boot'] == boot
                     and 0 <= now - turn['wake_sent_at'] < CLAUDE_WAKE_TIMEOUT)
            if fresh and (not waiting or turn['wake_incarnation'] is None or
                          turn['wake_incarnation'] == wake_incarnation(self.route[2], claude_config)):
                return
            if not waiting:
                if turn['wake_pending']:
                    db.execute('''UPDATE nats_claude_turns SET wake_pending=0
                        WHERE tenant=? AND agent=? AND session=?''', self.route)
                return
            # A successful native socket write may never reach UserPromptSubmit.
            # Keep the current attempt through adapter restarts, then retry only
            # while idle and while there is still unsurfaced mail.
            incarnation = wake(self.route[2], claude_config)
            db.execute('''UPDATE nats_claude_inbox SET wake_sent=1
                WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND body!='' ''', self.route)
            db.execute('''UPDATE nats_claude_turns SET wake_pending=1,wake_incarnation=?,wake_sent_at=?,wake_boot=?
                WHERE tenant=? AND agent=? AND session=?''', (incarnation, now, boot, *self.route))

    def waiting_for_window(self):
        return bool(self.store.rows('''SELECT 1 FROM nats_claude_inbox
            WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND body!='' LIMIT 1''', self.route))

    def reopen_required(self):
        return bool(self.store.rows('''SELECT 1 FROM nats_claude_turns
            WHERE (tenant,agent,session)=(?,?,?) AND running=1
            AND running_window IS NULL AND move_operation IS NULL
            AND EXISTS (SELECT 1 FROM agents WHERE name=agent AND thread=session)
            AND EXISTS (SELECT 1 FROM nats_claude_inbox AS inbox
                WHERE (inbox.tenant,inbox.agent,inbox.session)=
                      (nats_claude_turns.tenant,nats_claude_turns.agent,nats_claude_turns.session)
                AND surfaced=0 AND body!='')''', self.route))

    def woken_ids(self, envelope):
        members = envelope['items'] if envelope['kind'] == 'digest' else [envelope]
        rows = self.store.rows('''SELECT id FROM nats_claude_inbox
            WHERE tenant=? AND agent=? AND session=? AND wake_sent=1
            AND id IN (SELECT value FROM json_each(?)) ORDER BY seq''',
                               (*self.route, encode([item['id'] for item in members])))
        ids = [row['id'] for row in rows]
        if ids and envelope['kind'] == 'digest':
            ids.append(envelope['id'])
        return ids

    def surfaced(self, envelope):
        members = envelope['items'] if envelope['kind'] == 'digest' else [envelope]
        rows = self.store.rows('''SELECT count(*) AS surfaced FROM nats_claude_inbox
            WHERE tenant=? AND agent=? AND session=? AND surfaced=1
            AND id IN (SELECT value FROM json_each(?))''',
                               (*self.route, encode([item['id'] for item in members])))
        return rows[0]['surfaced'] == len(members)

    def unstaged_ids(self, envelope, ids):
        rows = self.store.rows('''SELECT id FROM nats_claude_inbox
            WHERE tenant=? AND agent=? AND session=?
            AND (id=? OR id IN (SELECT value FROM json_each(?)))''',
                               (*self.route, envelope['id'], encode(ids)))
        staged = {row['id'] for row in rows}
        # Older mailbox layouts staged the entire digest under its own ID.
        return [] if envelope['id'] in staged else [item for item in ids if item not in staged]

    def reconcile_turn(self):
        with self.store.transaction() as db:
            self.require_session(db)
            row = db.execute('''SELECT running FROM nats_claude_turns
                WHERE tenant=? AND agent=? AND session=?''', self.route).fetchone()
            csl_nats_turns.observe(db, self.route, 'running' if row['running'] else 'idle', snapshot=True)

    def finish_window_turn(self, db, window, *, allow_unowned=False):
        transitioned = db.execute('''UPDATE nats_claude_turns SET running=0,running_window=NULL
            WHERE tenant=? AND agent=? AND session=? AND running=1
            AND (running_window=? OR (? AND running_window IS NULL))''',
                                  (*self.route, window, allow_unowned)).rowcount
        if transitioned:
            csl_nats_turns.observe(db, self.route, 'idle')

    def finish_held_window_turn(self, window):
        if window is not None:
            with self.store.transaction() as db:
                self.require_session(db)
                self.finish_window_turn(db, window)

    def surface(self, render, emit, limit, *, event=None, wake_prompt=False, session_reopened=False, window=None):
        if event == 'UserPromptSubmit':
            with self.store.transaction() as db:
                self.require_session(db)
                db.execute('''UPDATE nats_claude_turns SET running=1,running_window=?
                    WHERE tenant=? AND agent=? AND session=?''', (window, *self.route))
                csl_nats_turns.observe(db, self.route, 'running')
        with self.store.transaction() as db:
            self.require_session(db)
            rows = db.execute('''SELECT seq,body FROM nats_claude_inbox
                WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND body!=''
                AND NOT EXISTS(SELECT 1 FROM nats_claude_turns
                    WHERE (tenant,agent,session)=(nats_claude_inbox.tenant,nats_claude_inbox.agent,nats_claude_inbox.session)
                    AND move_operation IS NOT NULL) ORDER BY seq LIMIT ?''',
                              (*self.route, limit)).fetchall()
            updates, parts, output = [], [], None
            for row in rows:
                pending = json.loads(row['body']) if row['body'].startswith('[') else [row['body']]
                count = 0
                for part in pending:
                    candidate = render('\n\n'.join([*parts, part]))
                    if len(candidate.encode('utf-8')) + 1 > MAX_DIGEST:
                        if output is None:
                            raise BridgeError('Claude inbox member exceeds the hook output budget')
                        break
                    parts.append(part)
                    output = candidate
                    count += 1
                remaining = pending[count:]
                if count:
                    updates.append((not remaining, encode(remaining) if remaining else '', row['seq']))
                if remaining:
                    break
            if output is not None:
                emit(output)
                db.executemany('UPDATE nats_claude_inbox SET surfaced=?,body=?,woke=0,move_unshown=0 WHERE seq=?',
                               updates)
            if event == 'UserPromptSubmit' and wake_prompt:
                seen_wake = db.execute('''UPDATE nats_claude_turns SET wake_pending=0
                    WHERE tenant=? AND agent=? AND session=? AND wake_pending=1''', self.route).rowcount
                if seen_wake and output is None:
                    emit('CSL: messages already shown above')
            # Legacy pending wakes have no process identity. Stop honoring them when
            # their original unsurfaced row has drained or Claude has reopened.
            if output is not None or session_reopened:
                db.execute('''UPDATE nats_claude_turns SET wake_pending=0
                    WHERE tenant=? AND agent=? AND session=? AND wake_incarnation IS NULL
                    AND (? OR NOT EXISTS(SELECT 1 FROM nats_claude_inbox
                        WHERE tenant=? AND agent=? AND session=? AND surfaced=0 AND woke!=0))''',
                           (*self.route, session_reopened, *self.route))
            if session_reopened or (event == 'Stop' and output is None):
                self.finish_window_turn(db, window, allow_unowned=True)
            return output is not None


class Client:
    def __init__(self, connection, tenant, agent, broker=None, *, sign=None):
        self.connection = connection
        self.root = f'csl.{tenant}'
        self.agent = agent
        self.inbox = f'_INBOX.csl.{tenant}.{agent}'
        self.consumer = f'agent-{agent}'
        self.broker = broker
        self.sign = sign

    @classmethod
    async def connect(cls, settings, agent, *, server=None, inbox_prefix=None):
        try:
            import nats
        except ImportError:
            raise BridgeError('Install nats-py[nkeys] in the CSL Python environment') from None
        endpoint = settings['agents'].get(agent)
        if endpoint is None:
            raise BridgeError('Sender is not configured for NATS')
        tls = ssl.create_default_context(cafile=str(Path(settings['cafile']).expanduser()))
        inbox = inbox_prefix or f"_INBOX.csl.{settings['tenant']}.{agent}"
        from csl_nats_renewal import credential_callbacks
        credential, sign = credential_callbacks(endpoint['credentials'], require_current=True)
        connection = await nats.connect(
            servers=[server] if server else settings['servers'], tls=tls, user_credentials=UserString(credential),
            inbox_prefix=inbox, connect_timeout=3, max_reconnect_attempts=2, allow_reconnect=server is None,
            error_cb=report_nats_error,
        )
        server_id = getattr(connection, '_server_info', {}).get('server_id')
        broker = f'{server} {server_id}' if server and server_id else None
        return cls(connection, settings['tenant'], agent, broker, sign=sign)

    @classmethod
    async def connect_active(cls, settings, agent):
        try:
            from nats.errors import Error
        except ImportError:
            raise BridgeError('Install nats-py[nkeys] in the CSL Python environment') from None

        for server in settings['servers']:
            client = None
            try:
                client = await cls.connect(settings, agent, server=server)
                # Hello runs through the same control queue as other requests.
                hello = await client.request('ctl.hello', {'client_version': build_version()})
                client.ordered_complete = isinstance(hello, dict) and hello.get('ordered_complete') is True
                client.message_kinds = isinstance(hello, dict) and hello.get('message_kinds') is True
                client.turn_completion_v1 = isinstance(hello, dict) and hello.get('turn_completion_v1') is True
                client.native_window_v1 = isinstance(hello, dict) and hello.get('native_window_v1') is True
                client.comms_channels_v1 = isinstance(hello, dict) and hello.get('comms_channels_v1') is True
                client.comms_channel_requests_v1 = isinstance(hello, dict) and hello.get('comms_channel_requests_v1') is True
                client.comms_settle_v1 = isinstance(hello, dict) and hello.get('comms_settle_v1') is True
                return client
            except (Error, OSError):
                if client:
                    await close_best_effort(client.connection)
            except BaseException:
                if client:
                    await close_best_effort(client.connection)
                raise
        raise OSError('No configured NATS broker answered the control hello')

    async def request(self, operation, body, *, headers=None, timeout=12):
        if operation in ('ctl.unread', 'ctl.history', 'ctl.latest', 'ctl.delivery_status',
                         'ctl.hierarchy', 'ctl.receipt', 'ctl.status', 'ctl.channels',
                         'ctl.pairs', 'ctl.settle', 'ctl.admin'):
            headers = {**(headers or {}), 'CSL-Deadline': str(int((time.time() + timeout) * 1000))}
        message = await self.connection.request(
            f'{self.root}.{operation}.{self.agent}', encode(body).encode('utf-8'), headers=headers, timeout=timeout,
        )
        if operation == 'ctl.hierarchy':
            from csl_nats_hierarchy import MAX_FRAME
            if len(message.data) > MAX_FRAME:
                raise BridgeError('Hierarchy response exceeds 64 KiB')
        result = json.loads(message.data)
        if operation == 'ctl.latest' and isinstance(result, list):
            return result
        if not isinstance(result, dict):
            raise BridgeError('Invalid response from NATS control')
        if 'error' in result:
            raise ControlRejected(result['error'], str(result.get('message') or result['error']))
        if operation == 'ctl.latest':
            raise BridgeError('Invalid NATS latest response')
        return result

    async def consumer_incarnation(self):
        from nats.errors import NoRespondersError
        from nats.js.errors import APIError, ServiceUnavailableError

        # Older nats-py versions discard created when decoding ConsumerInfo.
        # Keep the broker's exact timestamp, including fractional precision.
        subject = f'$JS.API.CONSUMER.INFO.{STREAM}.{self.consumer}'
        try:
            message = await self.connection.request(subject, b'', timeout=5)
        except NoRespondersError:
            raise ServiceUnavailableError from None
        info = json.loads(message.data)
        if not isinstance(info, dict):
            raise BridgeError('Invalid JetStream consumer metadata')
        if 'error' in info:
            raise APIError.from_error(info['error'])
        created = info.get('created')
        if (info.get('stream_name') != STREAM or info.get('name') != self.consumer
                or not isinstance(created, str)
                or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z', created)):
            raise BridgeError('JetStream consumer incarnation could not be verified')
        return created

    async def pull(self):
        from nats.js.errors import NotFoundError

        jetstream = self.connection.jetstream()
        self.consumer_created = None
        try:
            self.consumer_created = await self.consumer_incarnation()
        except NotFoundError as error:
            if error.err_code != JS_CONSUMER_NOT_FOUND:
                raise
            # The control service derives the durable and filter from our authenticated subject.
            await self.request('ctl.ensure_consumer', {})
            self.consumer_created = await self.consumer_incarnation()
        return await jetstream.pull_subscribe_bind(
            consumer=self.consumer, stream=STREAM, inbox_prefix=(self.inbox + '.').encode(),
        )

    async def receipt(self, message_id, state, *, enrollment_test=False):
        body = {'id': message_id, 'state': state}
        if enrollment_test:
            if state != 'acked' or not self.sign:
                raise BridgeError('Enrollment ACK requires the authenticated connection signer')
            body['proof'] = self.sign('csl-onboard:' + identifier(message_id)).decode('ascii')
        result = await self.request('ctl.receipt', body)
        valid_states = ('acked', 'replied') if enrollment_test else (state, 'woken', 'acked', 'replied', 'dropped')
        if result.get('id') != message_id or result.get('state') not in valid_states:
            raise BridgeError('Unexpected NATS delivery receipt')
        return result['state']

    async def send(self, envelope, *, timeout=12):
        return await self.request('send', envelope, headers={'Nats-Msg-Id': envelope['id']}, timeout=timeout)


class Ledger:
    def __init__(self, store, tenant, agent, thread):
        self.store = store
        self.key = (tenant, agent)
        self.thread = thread
        with store.transaction() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS nats_delivered (
                tenant TEXT, agent TEXT, id TEXT, thread TEXT NOT NULL,
                fingerprint TEXT NOT NULL, turn TEXT NOT NULL, ack_subject TEXT,
                ack_state TEXT NOT NULL DEFAULT 'delivered', delivered_at INTEGER NOT NULL,
                PRIMARY KEY (tenant, agent, id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS nats_digest_members (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, digest_id TEXT NOT NULL, member_id TEXT NOT NULL,
                PRIMARY KEY (tenant, agent, digest_id, member_id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS nats_handoffs (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, thread TEXT NOT NULL, id TEXT NOT NULL,
                fingerprint TEXT NOT NULL, token TEXT NOT NULL, ids TEXT NOT NULL,
                expired TEXT NOT NULL DEFAULT '[]', releasing INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (tenant, agent, thread, id))''')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(nats_delivered)')}
            if 'ack_broker' not in columns:
                db.execute('ALTER TABLE nats_delivered ADD COLUMN ack_broker TEXT')
            if 'ack_consumer' not in columns:
                db.execute('ALTER TABLE nats_delivered ADD COLUMN ack_consumer TEXT')
            if 'member_schema' not in columns:
                db.execute('ALTER TABLE nats_delivered ADD COLUMN member_schema INTEGER NOT NULL DEFAULT 0')
            if 'enrollment_test' not in columns:
                db.execute('ALTER TABLE nats_delivered ADD COLUMN enrollment_test INTEGER NOT NULL DEFAULT 0')
            if 'check_step' not in columns:
                db.execute('ALTER TABLE nats_delivered ADD COLUMN check_step TEXT')

    def get(self, message_id, fingerprint, legacy=None, members=()):
        rows = self.store.rows('SELECT * FROM nats_delivered WHERE tenant=? AND agent=? AND id=?',
                               (*self.key, message_id))
        if not rows:
            return None
        row = rows[0]
        if row['thread'] != self.thread:
            raise BridgeError('NATS receipt does not match its original thread or envelope')
        if row['fingerprint'] not in (fingerprint, legacy):
            # Earlier builds hashed the whole broker-authored digest and retained
            # only the member IDs. The IDs mark already rendered items on this thread.
            if row['member_schema'] != 0 or not members or set(self.receipt_ids(message_id)) != {*members, message_id}:
                raise BridgeError('NATS receipt does not match its original thread or envelope')
        return row

    def legacy_member_turns(self, members):
        if not members:
            return {}
        rows = self.store.rows('''SELECT m.member_id,d.turn FROM nats_digest_members m JOIN nats_delivered d
            ON (m.tenant,m.agent,m.digest_id)=(d.tenant,d.agent,d.id)
            WHERE d.tenant=? AND d.agent=? AND d.thread=? AND d.member_schema=0
            AND m.member_id IN (SELECT value FROM json_each(?)) ORDER BY d.delivered_at''',
                               (*self.key, self.thread, encode(members)))
        return {row['member_id']: row['turn'] for row in rows}

    def delivered(self, message_id, fingerprint, turn, members=(), *, enrollment_test=False, check_step=None):
        with self.store.transaction() as db:
            db.execute('''INSERT INTO nats_delivered
                (tenant,agent,id,thread,fingerprint,turn,delivered_at,member_schema,enrollment_test,check_step)
                VALUES (?,?,?,?,?,?,?,1,?,?)''',
                       (*self.key, message_id, self.thread, fingerprint, identifier(turn), int(time.time()),
                        enrollment_test, check_step))
            db.executemany('INSERT INTO nats_digest_members VALUES (?,?,?,?)',
                           ((*self.key, message_id, member) for member in members))
            db.execute('DELETE FROM nats_handoffs WHERE tenant=? AND agent=? AND thread=? AND id=?',
                       (*self.key, self.thread, message_id))

    def handoff(self, message_id, fingerprint, ids=()):
        scoped = (*self.key, self.thread, message_id)
        with self.store.transaction() as db:
            if ids:
                db.execute('''INSERT OR IGNORE INTO nats_handoffs
                    (tenant,agent,thread,id,fingerprint,token,ids) VALUES (?,?,?,?,?,?,?)''',
                           (*scoped, fingerprint, str(uuid.uuid4()), encode(ids)))
            row = db.execute('''SELECT fingerprint,token,ids,expired,releasing FROM nats_handoffs
                WHERE tenant=? AND agent=? AND thread=? AND id=?''', scoped).fetchone()
            if row and row['fingerprint'] != fingerprint:
                raise BridgeError('NATS handoff does not match its original envelope')
            return dict(row) if row else None

    def update_handoff(self, message_id, *, expired=(), releasing=False):
        with self.store.transaction() as db:
            db.execute('''UPDATE nats_handoffs SET expired=?,releasing=?
                WHERE tenant=? AND agent=? AND thread=? AND id=?''',
                       (encode(sorted(expired)), releasing, *self.key, self.thread, message_id))

    def clear_handoff(self, message_id):
        with self.store.transaction() as db:
            db.execute('DELETE FROM nats_handoffs WHERE tenant=? AND agent=? AND thread=? AND id=?',
                       (*self.key, self.thread, message_id))

    def receipt_ids(self, message_id):
        rows = self.store.rows('''SELECT member_id FROM nats_digest_members
            WHERE tenant=? AND agent=? AND digest_id=?''', (*self.key, message_id))
        return [*(row['member_id'] for row in rows), message_id]

    def mark(self, message_id, state, broker, subject=None, *, consumer=None):
        with self.store.transaction() as db:
            db.execute('''UPDATE nats_delivered SET ack_state=?,ack_subject=?,ack_broker=?,ack_consumer=?
                WHERE tenant=? AND agent=? AND id=? AND thread=?''',
                       (state, subject, broker, consumer, *self.key, message_id, self.thread))

    def broker_confirmed(self, message_id, broker):
        return bool(self.store.rows('''SELECT 1 FROM nats_delivered
            WHERE tenant=? AND agent=? AND id=? AND thread=? AND ack_broker IS ?
            AND ack_state IN ('broker_acked','acked')''', (*self.key, message_id, self.thread, broker)))

    def pending(self, broker, consumer=None):
        return self.store.rows('''SELECT id,ack_state,ack_subject,ack_broker,enrollment_test,check_step FROM nats_delivered
            WHERE tenant=? AND agent=? AND thread=?
            AND ((ack_state='ack_intent' AND ack_broker=? AND ack_consumer=?)
                OR (ack_state='broker_acked' AND (ack_broker=? OR check_step IS NOT NULL)))
            ORDER BY delivered_at LIMIT 32''', (*self.key, self.thread, broker, consumer, broker))


def drained(ledger, claude, *, carry_unsurfaced=False):
    if ledger.store.rows('''SELECT 1 FROM nats_handoffs
            WHERE tenant=? AND agent=? AND thread=? LIMIT 1''', (*ledger.key, ledger.thread)):
        return False
    rows = ledger.store.rows('''SELECT id,ack_state FROM nats_delivered
        WHERE tenant=? AND agent=? AND thread=?''', (*ledger.key, ledger.thread))
    if any(row['ack_state'] != 'acked' for row in rows):
        return False
    acked = {row['id'] for row in rows}
    if claude is None:
        native = ledger.store.rows('''SELECT o.id,o.state,o.result FROM operations o
            JOIN event_native_ids n ON n.id=o.id AND n.purpose='operation' AND n.binding=o.hash
            WHERE n.thread=? AND o.peer=?''', (ledger.thread, NATIVE_PEER))
        for row in native:
            if row['id'] in acked:
                continue
            result = {'state': 'pending', 'request_id': row['id'],
                      'reason': 'agent_not_loaded', 'activated': False}
            # Store.reserve pins the ID before the first native invocation.
            # An unloaded result proves no native delivery needs draining.
            if row['state'] != 'pending' or row['result'] != encode(result):
                return False
        return True
    members = ledger.store.rows('''SELECT member_id FROM nats_digest_members m JOIN nats_delivered d
        ON (m.tenant,m.agent,m.digest_id)=(d.tenant,d.agent,d.id)
        WHERE d.tenant=? AND d.agent=? AND d.thread=?''', (*ledger.key, ledger.thread))
    mailbox = claude.store.rows('''SELECT id,move_unshown FROM nats_claude_inbox
        WHERE tenant=? AND agent=? AND session=? AND (surfaced!=0 OR body!='')
        UNION SELECT id,0 FROM nats_claude_digests WHERE tenant=? AND agent=? AND session=? AND ?=0''',
                               (*claude.route, *claude.route, carry_unsurfaced))
    acked.update(row['member_id'] for row in members)
    return all(row['id'] in acked or (carry_unsurfaced and row['move_unshown']) for row in mailbox)


def ci_completion_fingerprint(source, target, body):
    if source == CI_SOURCE:
        return hashlib.sha256(encode([source, target, body]).encode('utf-8')).hexdigest()
    return None


def same_ci_completion(operation, expected):
    request = operation['request']
    if operation['peer'] == NATIVE_PEER:
        actual = request.get('ci_completion')
    elif operation['peer'] == 'agent-hub' and request.get('op') == 'followup':
        actual = ci_completion_fingerprint(request['source'], request['target'], request['text'])
    else:
        actual = None
    # Only CI has a shared sender identity and a canonical ID/body across transports.
    if expected is None or actual != expected:
        raise BridgeError('Native operation ID collision; CI completion does not match')


def digest_ci_operation(store, message_id, thread, expected):
    if not store.rows("SELECT 1 FROM sqlite_master WHERE name='nats_digest_ci' AND type='table'"):
        return None
    rows = store.rows('SELECT * FROM nats_digest_ci WHERE id=?', (message_id,))
    if not rows:
        return None
    alias = rows[0]
    if not expected or alias['fingerprint'] != expected:
        raise BridgeError('Native digest member ID collision; CI completion does not match')
    parent = store.native_operation(alias['digest_id'], thread)
    if not parent or message_id not in parent['request'].get('digest_items', []):
        raise BridgeError('Native digest member is missing its pinned operation')
    receipt = Store.native_delivery(parent, alias['digest_id'], thread)
    return dict(receipt, request_id=message_id) if receipt else {'state': 'queued'}


def envelope_ci(envelope):
    if envelope.get('kind') == 'ci' and not envelope.get('reply_to'):
        return ci_completion_fingerprint(envelope['from'], envelope['to'], envelope['body'])
    return None


def digest_member_operation(store, envelope, thread):
    message_id = envelope['id']
    if store.rows("SELECT 1 FROM sqlite_master WHERE name='nats_digest_native' AND type='table'"):
        rows = store.rows('SELECT * FROM nats_digest_native WHERE id=?', (message_id,))
        if rows:
            alias = rows[0]
            if alias['fingerprint'] != delivery_fingerprint(envelope):
                raise BridgeError('Native digest member ID collision; envelope differs')
            parent = store.native_operation(alias['digest_id'], thread)
            if not parent or parent['peer'] != NATIVE_PEER or message_id not in parent['request'].get('digest_items', []):
                raise BridgeError('Native digest member is missing its pinned operation')
            return Store.native_delivery(parent, alias['digest_id'], thread) or {'state': 'queued'}
    return digest_ci_operation(store, message_id, thread, envelope_ci(envelope))


def reserve_digest(store, request, thread, items):
    from csl_bridge_event_state import EventState

    selected, aliases, ci_aliases, prior_turn = [], [], [], None
    for item in items:
        item_id = item['id']
        completion = envelope_ci(item)
        old = store.native_operation(item_id, thread)
        if old:
            if old['peer'] == NATIVE_PEER:
                if old['request'].get('nats_fingerprint') not in (delivery_fingerprint(item), raw_fingerprint(item)):
                    raise BridgeError('Native digest member ID collision; envelope differs')
            else:
                same_ci_completion(old, completion)
            receipt = Store.native_delivery(old, item_id, thread)
            if receipt is None:
                return None
        else:
            receipt = digest_member_operation(store, item, thread)
            if receipt and receipt['state'] != 'delivered':
                return None
        if receipt:
            prior_turn = receipt['turn_id']
            continue
        selected.append(item_id)
        aliases.append((item_id, request['id'], delivery_fingerprint(item)))
        if completion:
            ci_aliases.append((item_id, request['id'], completion))
    request['digest_items'] = selected
    with store.transaction() as db:
        store.reserve(NATIVE_PEER, request, transaction=db)
        if aliases:
            db.execute('''CREATE TABLE IF NOT EXISTS nats_digest_native
                (id TEXT PRIMARY KEY, digest_id TEXT NOT NULL, fingerprint TEXT NOT NULL)''')
            digest_binding = hashlib.sha256(encode(request).encode()).hexdigest()
            for item_id, _, _ in aliases:
                EventState.reserve_id(db, item_id, 'operation', digest_binding, thread)
            db.executemany('INSERT INTO nats_digest_native VALUES (?,?,?)', aliases)
        if ci_aliases:
            db.execute('''CREATE TABLE IF NOT EXISTS nats_digest_ci
                (id TEXT PRIMARY KEY, digest_id TEXT NOT NULL, fingerprint TEXT NOT NULL)''')
            db.executemany('INSERT INTO nats_digest_ci VALUES (?,?,?)', ci_aliases)
        if not selected:
            result = {'state': 'delivered', 'request_id': request['id'],
                      'thread_id': thread, 'turn_id': prior_turn}
            db.execute("UPDATE operations SET state='delivered', result=? WHERE id=?",
                       (encode(result), request['id']))
    return request


def deliver_codex(connector, thread, envelope, fingerprint, *, config_path, tenant=None, recover_only=False):
    target = envelope['to']
    if connector.stop.is_set() or connector.client_only or connector.agents.get(target) != thread:
        return None
    with connector.locks[target]:
        if connector.stop.is_set() or connector.store.agents().get(target) != thread:
            return None
        request = {
            'version': 1, 'op': 'followup', 'id': envelope['id'], 'source': envelope['from'],
            'target': target, 'text': '', 'nats_fingerprint': fingerprint,
        }
        completion = envelope_ci(envelope)
        if completion:
            request['ci_completion'] = completion
        old = connector.store.native_operation(envelope['id'], thread)
        if old:
            if old['peer'] != NATIVE_PEER:
                same_ci_completion(old, completion)
            else:
                # Reuse the exact persisted request, including pre-upgrade rows.
                original = old['request']
                if original.get('nats_fingerprint') == raw_fingerprint(envelope):
                    request['nats_fingerprint'] = original['nats_fingerprint']
                if 'ci_completion' not in original:
                    request.pop('ci_completion', None)
                if 'digest_items' in original:
                    request['digest_items'] = original['digest_items']
                if request != original:
                    raise BridgeError('NATS operation ID collision; envelope differs')
                request = original
            if old['peer'] != NATIVE_PEER or old['state'] != 'pending':
                receipt = Store.native_delivery(old, envelope['id'], thread)
                return receipt['turn_id'] if receipt else None
            if recover_only:
                return None
        else:
            member = digest_member_operation(connector.store, envelope, thread)
            if member:
                return member.get('turn_id')
            if recover_only:
                return None
            if envelope.get('kind') == 'digest':
                if reserve_digest(connector.store, request, thread, envelope['items']) is None:
                    return None
                if not request['digest_items']:
                    operation = connector.store.native_operation(envelope['id'], thread)
                    return Store.native_delivery(operation, envelope['id'], thread)['turn_id']
            else:
                connector.store.reserve(NATIVE_PEER, request)
        if 'digest_items' in request:
            selected = set(request['digest_items'])
            envelope = dict(envelope, items=[item for item in envelope['items'] if item['id'] in selected])
        text = '\n\n'.join(delivery_parts(envelope, config_path))
        runtime = getattr(connector, 'runtime', None)
        result = connector.invoke(NATIVE_PEER, request, native_text=text)
        receipt = Store.native_delivery({'state': result['state'], 'result': result}, envelope['id'], thread)
        if tenant is not None and receipt and receipt.get('woken') and runtime is not None and connector.runtime is runtime:
            if incoming := csl_nats_turns.causal_original(envelope):
                connector.nats_causal_turns[target, thread] = csl_nats_turns.CausalStart(
                    tenant, runtime, receipt['turn_id'], envelope['id'], incoming)
        return receipt['turn_id'] if receipt else None


def codex_uninvoked(store, thread, envelope):
    message_id = envelope['id']
    operation = store.native_operation(message_id, thread)
    if operation is None:
        return digest_member_operation(store, envelope, thread) is None
    result = operation['result']
    return operation['state'] == 'pending' and (result is None or (
        result.get('state') == 'pending' and result.get('request_id') == message_id
        and result.get('activated') is False))


def validate_ack_subject(subject, consumer):
    pattern = rf'\$JS\.ACK\.(?:[^.\s*<>]+\.[^.\s*<>]+\.)?{STREAM}\.{re.escape(consumer)}(?:\.[0-9]+){{5}}'
    if not isinstance(subject, str) or not re.fullmatch(pattern, subject):
        raise BridgeError('Unexpected JetStream acknowledgment subject')
    return subject


async def confirm_acked(client, ledger, message_id, *, enrollment_test=False, check_step=None, ack_broker=None):
    if not enrollment_test:
        for receipt_id in ledger.receipt_ids(message_id):
            await client.receipt(receipt_id, 'acked')
    if check_step is not None:
        from csl_nats_check import confirm
        await confirm(client, message_id, check_step)
    ledger.mark(message_id, 'acked', ack_broker if ack_broker is not None else client.broker)


async def recover_acks(client, ledger, expected_errors):
    saved_consumer = getattr(client, 'consumer_created', None)
    rows = ledger.pending(client.broker, saved_consumer)
    raw_available = bool(saved_consumer)
    for row in rows:
        try:
            if row['ack_state'] == 'ack_intent':
                if not raw_available:
                    continue
                subject = validate_ack_subject(row['ack_subject'], client.consumer)
                try:
                    client.consumer_created = await client.consumer_incarnation()
                    raw_available = client.consumer_created == saved_consumer
                except expected_errors:
                    raw_available = False
                    LOG.debug('Could not verify consumer for pending JetStream ACK')
                if not raw_available:
                    continue
                await client.connection.request(subject, b'+ACK', timeout=1)
                ledger.mark(row['id'], 'broker_acked', client.broker)
            await confirm_acked(client, ledger, row['id'], enrollment_test=bool(row['enrollment_test']),
                               check_step=row['check_step'], ack_broker=row['ack_broker'])
        except expected_errors:
            LOG.debug('NATS acknowledgment still pending for %s', row['id'])


def codex_woken_ids(store, thread, envelope):
    members = envelope['items'] if envelope['kind'] == 'digest' else [envelope]
    ids = []
    for item in members:
        operation = store.native_operation(item['id'], thread)
        if operation:
            receipt = Store.native_delivery(operation, item['id'], thread)
        else:
            receipt = digest_member_operation(store, item, thread)
        if receipt and receipt.get('woken'):
            ids.append(item['id'])
    if ids and envelope['kind'] == 'digest':
        ids.append(envelope['id'])
    return ids


async def report_woken(client, ids):
    for message_id in ids:
        try:
            await client.receipt(message_id, 'woken')
        except ControlRejected as error:
            if error.code != 'invalid' or str(error) != 'invalid receipt':
                raise
            # Older control revisions do not accept woken yet.
            return


async def abandoned_enrollment_witness(client, message_id):
    try:
        # Read-only; control may queue it behind other requests for a few seconds.
        result = await client.request('ctl.enrollment_witness', {'id': message_id}, timeout=10)
    except ControlRejected as error:
        if error.code == 'not_found' and str(error) == 'unknown control operation':
            return False
        raise
    if result.get('id') != message_id or result.get('state') not in ('active', 'abandoned'):
        raise BridgeError('Unexpected NATS enrollment witness status')
    return result['state'] == 'abandoned'


def is_enrollment_test(envelope):
    return (envelope['kind'] == 'system' and envelope['from'] == 'csl-control'
            and envelope['body'] == ENROLLMENT_TEST_BODY)


class DeliveryAdmissionBusy(BridgeError):
    """Control confirmed that a competing handoff blocks this admission."""


class DeliveryReleaseBusy(BridgeError):
    """Control confirmed that a competing handoff blocks this release."""


async def expired_delivery_ids(client, ids, *, action=None, token=None):
    expired = set()
    for offset in range(0, len(ids), 128):
        batch = ids[offset:offset + 128]
        body = {'ids': batch}
        if action:
            body.update(action=action, handoff=token)
        try:
            # Admission and release can wait for control's shared mutation lock.
            result = await client.request('ctl.delivery_status', body, timeout=12 if action else 2)
        except ControlRejected as error:
            if action is None and error.code == 'not_found' and str(error) == 'unknown control operation':
                return expired
            raise
        values = result.get('expired')
        if (not isinstance(values, list) or any(value not in batch for value in values)
                or len(set(values)) != len(values)):
            raise BridgeError('Unexpected NATS delivery status')
        if action:
            busy = result.get('busy')
            if (not isinstance(busy, list) or any(value not in batch for value in busy)
                    or len(set(busy)) != len(busy) or set(busy).intersection(values)):
                raise BridgeError('Unexpected NATS delivery admission status')
            if busy:
                if action == 'admit':
                    raise DeliveryAdmissionBusy('NATS delivery admission is busy')
                if action == 'release':
                    raise DeliveryReleaseBusy('NATS delivery release is busy')
                raise BridgeError('NATS delivery release is busy or unconfirmed')
        expired.update(values)
    return expired


async def release_handoff(client, ledger, message_id, handoff):
    ledger.update_handoff(message_id, releasing=True)
    await expired_delivery_ids(client, json.loads(handoff['ids']), action='release', token=handoff['token'])
    ledger.clear_handoff(message_id)


async def receive_one(client, ledger, message, deliver, *, retry_delay=60, woken_ids=None,
                      staged=False, hold=None, retire=None, check_probe=None,
                      defer=None, check_expiry=False, native_ready=True, unstaged=None,
                      excluded=None, recover=None, uninvoked=None):
    if message.subject != f'{client.root}.agent.{client.agent}.inbox':
        raise BridgeError('Unexpected NATS inbox subject')
    subject = validate_ack_subject(message.reply, client.consumer)
    envelope = json.loads(message.data)
    if isinstance(envelope, dict) and envelope.get('kind') == 'check' and check_probe is not None:
        from csl_nats_check import answer
        return await answer(client, ledger, message, envelope, subject, check_probe)
    members = delivery_members(envelope, client.agent, len(message.data))
    message_id = envelope['id']
    enrollment_test = is_enrollment_test(envelope)
    fingerprint = delivery_fingerprint(envelope)
    row = ledger.get(message_id, fingerprint, raw_fingerprint(envelope), members)
    if row is None and defer:
        await defer(message, envelope)
        return False
    if enrollment_test and (row is None or row['ack_state'] != 'acked'):
        if await abandoned_enrollment_witness(client, message_id):
            if retire:
                retire(envelope)
            await message.ack_sync(timeout=3)
            if row is not None:
                ledger.mark(message_id, 'acked', client.broker)
            return True
    expired = excluded or set()
    if row is None:
        turn = await asyncio.to_thread(recover, envelope, fingerprint) if recover else None
        handoff = ledger.handoff(message_id, fingerprint) if check_expiry else None
        if turn is not None and handoff:
            expired = set(json.loads(handoff['expired']))
        if check_expiry and excluded is None:
            items = envelope['items'] if members else [envelope]
            eligible = [item['id'] for item in items if item['kind'] in ('message', 'reply')]
            if unstaged and eligible:
                eligible = unstaged(envelope, eligible)
            if turn is None:
                if handoff and (handoff['releasing'] or (not native_ready and uninvoked
                                and await asyncio.to_thread(uninvoked, envelope))):
                    await release_handoff(client, ledger, message_id, handoff)
                    return False
                if native_ready and eligible:
                    handoff = handoff or ledger.handoff(message_id, fingerprint, eligible)
                    expired = await expired_delivery_ids(client, eligible, action='admit', token=handoff['token'])
                    ledger.update_handoff(message_id, expired=expired)
                else:
                    expired = await expired_delivery_ids(client, eligible)
        if expired == set(members or [message_id]):
            await message.ack_sync(timeout=3)
            ledger.clear_handoff(message_id)
            return True
        if not native_ready and turn is None:
            return False
        live_members = [member for member in members if member not in expired]
        staged_envelope = envelope
        if turn is None:
            old_members = ledger.legacy_member_turns(live_members or [message_id])
            if live_members and len(old_members) < len(live_members):
                staged_envelope = dict(envelope, items=[item for item in envelope['items']
                                                        if item['id'] not in old_members and item['id'] not in expired])
                turn = await asyncio.to_thread(deliver, staged_envelope, fingerprint)
            elif old_members:
                turn = next(iter(old_members.values()))
            else:
                turn = await asyncio.to_thread(deliver, envelope, fingerprint)
        if turn is None:
            if handoff and uninvoked and await asyncio.to_thread(uninvoked, envelope):
                await release_handoff(client, ledger, message_id, handoff)
            if hold:
                if expired:
                    await hold(message, staged_envelope, [*live_members, message_id], expired=expired)
                else:
                    await hold(message, staged_envelope, [*live_members, message_id])
                return False
            if staged:
                for receipt_id in [*live_members, message_id]:
                    await client.receipt(receipt_id, 'delivered')
                await report_woken(client, woken_ids(envelope))
            await message.nak(delay=retry_delay)
            return False
        ledger.delivered(message_id, fingerprint, turn, live_members, enrollment_test=enrollment_test)
    if row is None or row['ack_state'] != 'acked' or row['ack_broker'] != client.broker or client.broker is None:
        for receipt_id in ledger.receipt_ids(message_id):
            await client.receipt(receipt_id, 'delivered')
        if woken_ids:
            receipt_ids = set(ledger.receipt_ids(message_id))
            await report_woken(client, [value for value in woken_ids(envelope) if value in receipt_ids])
        if enrollment_test:
            await client.receipt(message_id, 'acked', enrollment_test=True)
        ledger.mark(message_id, 'ack_intent', client.broker, subject,
                    consumer=getattr(client, 'consumer_created', None))
        await message.ack_sync(timeout=3)
        ledger.mark(message_id, 'broker_acked', client.broker)
        await confirm_acked(client, ledger, message_id, enrollment_test=enrollment_test)
    else:
        await message.ack_sync(timeout=3)
    return True


@dataclass
class HeldClaudeMessage:
    message: object
    envelope: dict
    delivery_receipts: list
    expired: set = field(default_factory=set)
    reported_wakes: set = field(default_factory=set)


async def refresh_delivery_progress(messages, interval, expected_errors, *, guard=None):
    async def progress(message):
        try:
            await message.in_progress()
        except expected_errors:
            LOG.debug('Could not refresh pending NATS delivery')

    # A slow control RPC must not keep another held delivery from progressing.
    while True:
        await asyncio.sleep(interval)
        try:
            if not guard or await guard():
                await asyncio.gather(*(progress(message) for message in messages()))
        except expected_errors:
            LOG.debug('Could not verify pending NATS consumer')


class ClaudePending:
    def __init__(self, inbox, *, retire=None):
        self.inbox = inbox
        self.retire = retire
        self.messages = {}

    async def hold(self, message, envelope, receipt_ids, *, expired=None):
        self.messages[envelope['id']] = HeldClaudeMessage(message, envelope, receipt_ids, expired or set())
        await message.in_progress()

    async def refresh(self, expected_errors):
        await refresh_delivery_progress(lambda: (entry.message for entry in self.messages.values()),
                                        CLAUDE_PROGRESS_INTERVAL, expected_errors)

    async def settle(self, client, ledger, deliver, expected_errors):
        for message_id, entry in list(self.messages.items()):
            try:
                if ledger.broker_confirmed(message_id, client.broker):
                    continue
                surfaced = self.inbox.surfaced(entry.envelope)
                if not surfaced and is_enrollment_test(entry.envelope) and await abandoned_enrollment_witness(
                        client, message_id):
                    if self.retire:
                        self.retire(entry.envelope)
                    await entry.message.ack_sync(timeout=3)
                    self.messages.pop(message_id, None)
                    continue
                if not (surfaced and is_enrollment_test(entry.envelope)):
                    while entry.delivery_receipts:
                        await client.receipt(entry.delivery_receipts[0], 'delivered')
                        entry.delivery_receipts.pop(0)
                    ledger.clear_handoff(message_id)
                if surfaced:
                    settled = await receive_one(client, ledger, entry.message, deliver, woken_ids=self.inbox.woken_ids,
                                                staged=True, hold=self.hold, retire=self.retire,
                                                excluded=entry.expired)
                    if settled:
                        self.messages.pop(message_id, None)
                    continue
                woken = [value for value in self.inbox.woken_ids(entry.envelope)
                         if value not in entry.reported_wakes]
                await report_woken(client, woken)
                entry.reported_wakes.update(woken)
            except expected_errors:
                LOG.debug('Staged Claude message %s still pending', message_id)
            finally:
                if ledger.broker_confirmed(message_id, client.broker):
                    # The SDK message cannot be ACKed twice. The durable ledger,
                    # rather than the held object, owns later control-ACK retries.
                    self.messages.pop(message_id, None)


@dataclass
class PendingCodexFrame:
    subject: str
    reply: str
    data: bytes
    client: Client
    consumer_created: str | None

    async def require_consumer(self):
        if not self.consumer_created or await self.client.consumer_incarnation() != self.consumer_created:
            raise BridgeError('Pending Codex message belongs to a replaced consumer')

    async def in_progress(self):
        await self.require_consumer()
        await self.client.connection.publish(self.reply, b'+WPI')

    async def ack_sync(self, *, timeout):
        await self.require_consumer()
        await self.client.connection.request(self.reply, b'+ACK', timeout=timeout)


class CodexPending:
    def __init__(self):
        self.messages = {}
        self.client = None
        self.consumer = None
        self.next_expiry = 0

    def bind(self, client):
        created = getattr(client, 'consumer_created', None)
        consumer = (client.broker, created) if client.broker and created else None
        if self.client is not None and (consumer is None or consumer != self.consumer):
            # Raw ACK subjects belong to the JetStream consumer incarnation.
            # The other broker must deliver its own copy before we can settle it.
            self.messages.clear()
        self.client = client
        self.consumer = consumer
        self.next_expiry = 0
        for frame in self.messages.values():
            frame.client = client

    async def current_consumer(self):
        if not self.messages:
            return False
        created = await self.client.consumer_incarnation()
        consumer = (self.client.broker, created) if self.client.broker and created else None
        if consumer is None or consumer != self.consumer:
            self.messages.clear()
            self.client.consumer_created = created
            self.consumer = consumer
            return False
        return True

    async def hold(self, message, envelope, *_, expired=None):
        previous = self.messages.get(envelope['id'])
        if previous is message:
            return
        if previous and delivery_fingerprint(json.loads(previous.data)) != delivery_fingerprint(envelope):
            raise BridgeError('Pending Codex message ID collision; envelope differs')
        frame = PendingCodexFrame(message.subject, message.reply, message.data, self.client,
                                  self.consumer[1] if self.consumer else None)
        self.messages[envelope['id']] = frame
        await frame.in_progress()

    async def refresh(self, expected_errors):
        await refresh_delivery_progress(self.messages.values, CODEX_PROGRESS_INTERVAL, expected_errors,
                                        guard=self.current_consumer)

    async def settle(self, client, ledger, deliver, woken_ids, probe, expected_errors, stopping, *,
                     recover=None, uninvoked=None):
        if not self.messages:
            return
        native_ready = not await asyncio.to_thread(probe)
        if not native_ready:
            now = time.monotonic()
            if now < self.next_expiry:
                return
            self.next_expiry = now + CODEX_EXPIRY_INTERVAL
        for message_id, frame in list(self.messages.items()):
            if stopping():
                return
            if not await self.current_consumer():
                return
            try:
                if not ledger.broker_confirmed(message_id, client.broker):
                    settled = await receive_one(client, ledger, frame, deliver, woken_ids=woken_ids,
                                                hold=self.hold, check_expiry=True, native_ready=native_ready,
                                                recover=recover, uninvoked=uninvoked)
                    if not settled:
                        continue
                self.messages.pop(message_id, None)
            except NativeOperationThreadMismatch:
                LOG.debug('Held Codex message %s is pinned to a different thread', message_id)
            except DeliveryAdmissionBusy:
                LOG.debug('Held Codex message %s has a competing admission', message_id)
            except DeliveryReleaseBusy:
                LOG.debug('Held Codex message %s has a competing release', message_id)
            except expected_errors:
                if ledger.broker_confirmed(message_id, client.broker):
                    self.messages.pop(message_id, None)
                else:
                    LOG.debug('Held Codex message %s still pending', message_id)
                    return


async def receive_loop(connector, settings, agent, thread, config_path, claude=None, *,
                       stop=None, ready=None, drain=None):
    from functools import partial
    from nats.errors import Error, TimeoutError as NatsTimeout
    from csl_native_window import WindowReporter
    from csl_nats_renewal import CredentialsExpired, renew_if_due
    from csl_nats_check import readiness

    from csl_nats_hierarchy import Hierarchy, HierarchySubscription

    stop = stop or connector.stop

    def stopping():
        return stop.is_set() or connector.stop.is_set()

    errors = (Error, OSError, ValueError, RuntimeRejected, RuntimeUnavailable, sqlite3.Error, CredentialsExpired)
    wake_errors = errors + (KeyError, TypeError)
    ledger = Ledger(connector.store, settings['tenant'], agent, thread)
    turn_store = claude.store if claude else connector.store
    turn_route = (settings['tenant'], agent, thread)
    with turn_store.transaction() as db:
        csl_nats_turns.prepare(db)
    delivery = claude.stage if claude else partial(deliver_codex, connector, thread, tenant=turn_route[0])
    deliver = partial(delivery, config_path=config_path)
    woken_ids = claude.woken_ids if claude else partial(codex_woken_ids, connector.store, thread)
    batch_size = 16 if claude else 1
    endpoint = settings['agents'][agent]
    credentials = endpoint['credentials']
    windows = WindowReporter(endpoint['claude_config'], thread) if claude else None
    check_probe = partial(readiness, connector, agent, endpoint, claude=claude)
    codex_pending = CodexPending() if claude is None else None
    if codex_pending:
        recover = partial(deliver, recover_only=True)
        uninvoked = partial(codex_uninvoked, connector.store, thread)
    next_renewal = 0
    prepare_outbox(connector.store)

    async def check_renewal(client):
        nonlocal next_renewal
        if time.monotonic() < next_renewal:
            return False
        try:
            renewed = await renew_if_due(client, credentials)
        except errors + (BridgeError,) as error:
            LOG.warning('NATS renewal for %s deferred (%s)', agent, type(error).__name__)
            next_renewal = time.monotonic() + 30
            return False
        next_renewal = time.monotonic() + 300
        return renewed

    def credential_stamp():
        try:
            info = os.stat(credentials)
            return info.st_dev, info.st_ino, info.st_mtime_ns
        except FileNotFoundError:
            return None

    def beat():
        if drain is not None:
            drain.beat = time.monotonic()

    while not stopping():
        beat()
        client = None
        progress = None
        try:
            # Detect atomic replacements made by independent machine renewal
            # or by a local operator while this connection is still valid.
            installed_credential = credential_stamp()
            client = await Client.connect_active(settings, agent)
            # Renewal only needs control authentication. An unavailable inbox
            # must not prevent an otherwise healthy credential from rotating.
            if await check_renewal(client):
                continue
            inbox = await client.pull()
            hierarchy = HierarchySubscription(client, Hierarchy(
                Path.home() / 'agent-notes' / 'AGENTS-HIERARCHY.md', settings['tenant']))
            if ready is not None:
                ready.set()
            pending = ClaudePending(claude, retire=claude.retire) if claude else None
            if codex_pending:
                codex_pending.bind(client)
            progress = asyncio.create_task((pending or codex_pending).refresh(errors))
            next_recovery = next_wake = 0
            while not stopping() and not client.connection.is_closed:
                beat()
                if credential_stamp() != installed_credential or await check_renewal(client):
                    break
                if codex_pending:
                    await codex_pending.settle(client, ledger, deliver, woken_ids, check_probe, errors, stopping,
                                               recover=recover, uninvoked=uninvoked)
                if time.monotonic() >= next_recovery:
                    await recover_acks(client, ledger, errors)
                    await replay_outbox(client, ledger, errors)
                    try:
                        if not hierarchy.subscribed:
                            await hierarchy.start()
                        await hierarchy.refresh(reconcile=True)
                    except errors as error:
                        LOG.debug('NATS hierarchy refresh deferred (%s)', type(error).__name__)
                    try:
                        await csl_nats_turns.report(client, turn_store, turn_route)
                    except errors as error:
                        LOG.debug('NATS turn report for %s deferred (%s)', agent, type(error).__name__)
                    next_recovery = time.monotonic() + 15
                fetch_size = batch_size
                if pending:
                    await pending.settle(client, ledger, deliver, errors)
                    fetch_size = min(fetch_size, CLAUDE_PENDING_LIMIT - len(pending.messages))
                elif codex_pending:
                    fetch_size = min(fetch_size, CODEX_PENDING_LIMIT - len(codex_pending.messages))
                if drain is not None and (request := drain.request) is not None:
                    fetch_size = 0
                    carry = claude is not None and drain.carry_claude
                    if (not request.is_set() and (carry or pending is None or not pending.messages)
                            and drained(ledger, claude, carry_unsurfaced=carry)):
                        request.set()
                if fetch_size:
                    try:
                        messages = await inbox.fetch(fetch_size, timeout=2)
                    except NatsTimeout:
                        messages = []
                else:
                    await asyncio.to_thread(stop.wait, 2)
                    messages = []
                for message in messages:
                    if stopping():
                        break
                    try:
                        await receive_one(client, ledger, message, deliver, woken_ids=woken_ids,
                                          staged=claude is not None, hold=pending.hold if pending else None,
                                          retire=pending.retire if pending else None, check_probe=check_probe,
                                          defer=codex_pending.hold if codex_pending else None,
                                          check_expiry=claude is not None,
                                          unstaged=claude.unstaged_ids if claude else None)
                    except errors as error:
                        LOG.warning('NATS inbox %s left unacknowledged (%s)', agent, type(error).__name__)
                if claude and not stopping() and time.monotonic() >= next_wake:
                    try:
                        await windows.report(client, claude.waiting_for_window())
                    except wake_errors + (BridgeError,) as error:
                        LOG.debug('NATS Claude window report for %s deferred (%s)', agent, type(error).__name__)
                    try:
                        await asyncio.to_thread(claude.wake_waiting, endpoint['claude_config'])
                    except wake_errors + (BridgeError,) as error:
                        LOG.debug('NATS Claude wake for %s unavailable (%s)', agent, type(error).__name__)
                    next_wake = time.monotonic() + 5
        except errors as error:
            LOG.warning('NATS adapter %s will reconnect (%s)', agent, type(error).__name__)
        finally:
            if ready is not None:
                ready.clear()
            if progress:
                progress.cancel()
                await asyncio.gather(progress, return_exceptions=True)
            if client:
                await close_best_effort(client.connection)
        if not stopping():
            await asyncio.to_thread(stop.wait, 5)


def local_receivers(connector, settings, *, quiet=()):
    """Configured receivers whose local binding is valid; others are quarantined."""
    healthy = {}
    for agent, endpoint in settings['agents'].items():
        if endpoint.get('cli') == 'none':
            continue  # no conversation, so no receiver
        try:
            if endpoint.get('cli') == 'claude':
                store = Store(endpoint['mailbox_home'])
                try:
                    ClaudeInbox(store, settings['tenant'], agent, endpoint['session'])
                finally:
                    store.close()
            elif connector.agents.get(agent) != endpoint['session']:
                raise BridgeError('NATS registration does not match the local thread')
        except (BridgeError, OSError, sqlite3.Error) as error:
            if agent not in quiet:
                LOG.warning('Quarantined NATS receiver %s after local binding validation (%s)',
                            agent, type(error).__name__)
            continue
        healthy[agent] = endpoint
    return healthy


def start(connector, config_path):
    from csl_nats_hierarchy import install_instructions
    from csl_nats_renewal import maintain_credentials

    config_path = Path(config_path).expanduser().absolute()
    machine_config = os.environ.get('CSL_NATS_MACHINE_CONFIG')
    settings = config(config_path, load_agents=False)
    if connector.client_only or settings['connector_home'] != connector.store.home:
        raise BridgeError('NATS adapter requires the configured native Codex connector home')
    try:
        import nats  # noqa: F401
    except ImportError:
        raise BridgeError('Install nats-py[nkeys] in the connector Python environment') from None
    from csl_nats_machine import Machine, Receivers, provision_loop

    receivers = Receivers(connector, config_path)
    connector.nats_receivers = receivers
    machine = Machine(receivers, machine_config) if machine_config else None
    failed = machine.resume_pending() if machine else ()
    settings = config(config_path, excluded_agents=failed, quarantine=True)
    healthy = local_receivers(connector, settings)
    settings['agents'] = healthy
    try:
        install_instructions()
    except (BridgeError, OSError) as error:
        LOG.warning('Could not install the CSL hierarchy instructions in Codex AGENTS.md (%s)', type(error).__name__)
    for agent, endpoint in healthy.items():
        receivers.start(settings, agent, endpoint)
    connector.spawn(maintain_credentials, connector, config_path)
    connector.spawn(receivers.supervise)
    if machine and machine.credentials:
        # Metadata without machine credentials (a laptop) has no provisioning route.
        connector.spawn(lambda: asyncio.run(provision_loop(machine, settings)))


def run_receiver(connector, settings, name, endpoint, config_path, stop, ready, drain):
    async def receive(inbox=None):
        drain.task = asyncio.current_task()
        try:
            if not stop.is_set():
                await receive_loop(connector, settings, name, endpoint['session'], config_path, inbox,
                                   stop=stop, ready=ready, drain=drain)
        except asyncio.CancelledError:
            if not stop.is_set():
                raise
        finally:
            drain.task = None

    if endpoint.get('cli') != 'claude':
        asyncio.run(receive())
        return
    store = Store(endpoint['mailbox_home'])
    try:
        inbox = ClaudeInbox(store, settings['tenant'], name, endpoint['session'])
        inbox.reconcile_turn()
        asyncio.run(receive(inbox))
    finally:
        store.close()


def prepare_outbox(store):
    with store.transaction() as db:
        db.execute('''CREATE TABLE IF NOT EXISTS nats_outbox (
            tenant TEXT, agent TEXT, id TEXT, envelope TEXT NOT NULL,
            PRIMARY KEY (tenant, agent, id))''')
        columns = {row['name'] for row in db.execute('PRAGMA table_info(nats_outbox)')}
        for name, definition in (('thread', 'TEXT'), ('saved_at', 'INTEGER'), ('retry_after', 'INTEGER NOT NULL DEFAULT 0'),
                                 ('broker', 'TEXT'), ('state', 'TEXT')):
            if name not in columns:
                db.execute(f'ALTER TABLE nats_outbox ADD COLUMN {name} {definition}')
        db.execute('UPDATE nats_outbox SET saved_at=COALESCE(unixepoch(json_extract(envelope, \'$.created_at\')), ?) '
                   'WHERE saved_at IS NULL', (int(time.time()),))


def remember_send(store, tenant, envelope, thread=None, *, guard_duplicate=False):
    """Preserve creation time and build identity when an uncertain send is retried."""
    prepare_outbox(store)
    now = int(time.time())
    with store.transaction() as db:
        db.execute('DELETE FROM nats_outbox WHERE saved_at <= ?', (now - OUTBOX_SECONDS,))
        key = (tenant, envelope['from'], envelope['id'])
        row = db.execute('SELECT envelope,thread FROM nats_outbox WHERE tenant=? AND agent=? AND id=?', key).fetchone()
        if row:
            old = json.loads(row['envelope'])
            envelope.update(created_at=old['created_at'], client_version=old['client_version'])
            if old != envelope or row['thread'] not in (None, thread):
                raise BridgeError('NATS send ID collision; reuse the original thread, target and body')
            if row['thread'] is None and thread is not None:
                db.execute('UPDATE nats_outbox SET thread=? WHERE tenant=? AND agent=? AND id=?', (thread, *key))
            return old
        if guard_duplicate:
            duplicate = db.execute('''SELECT id FROM nats_outbox WHERE tenant=? AND agent=?
                AND saved_at>? AND json_extract(envelope,'$.to')=? AND json_extract(envelope,'$.body')=?
                ORDER BY saved_at DESC,id LIMIT 1''',
                                   (tenant, envelope['from'], now - 60, envelope['to'], envelope['body'])).fetchone()
            if duplicate:
                raise BridgeError(f"Same body was sent or saved for this recipient in the last 60 seconds. "
                                  f"Use --again to send a new message or --id {duplicate['id']} with the original retry options.")
        db.execute('INSERT INTO nats_outbox (tenant,agent,id,envelope,thread,saved_at,retry_after) VALUES (?,?,?,?,?,?,?)',
                   (*key, encode(envelope), thread, now, now + 30))
        return envelope


async def post_saved(client, store, key, thread, envelope, *, replay=False):
    message_id = envelope['id']
    args = (*key, message_id, thread)
    try:
        result = await client.send(envelope, timeout=3 if replay else 12)
        state = result.get('state')
        if (result.get('id') != message_id or state not in
                ('queued', 'pending_pair', 'delivered', 'woken', 'acked', 'replied', 'refused', 'dropped')):
            raise BridgeError('Unexpected NATS send receipt; retry with the printed config pin and message ID')
    except ControlRejected as error:
        # A reply can reach the promoted broker before the sender replays its parent.
        waiting_for_parent = error.reply_parent_missing and envelope.get('kind') == 'reply'
        if not error.uncertain and not waiting_for_parent:
            with store.transaction() as db:
                # Broker-specific denials stop consuming recovery slots on this
                # broker while allowing a different primary to decide on promotion.
                state = 'replay_refused' if replay else 'refused'
                db.execute('UPDATE nats_outbox SET state=?,broker=? WHERE tenant=? AND agent=? AND id=? AND thread=?',
                           (state, client.broker, *args))
        raise
    with store.transaction() as db:
        db.execute('UPDATE nats_outbox SET broker=?,state=? WHERE tenant=? AND agent=? AND id=? AND thread=?',
                   (client.broker, state, *args))
    return result


async def replay_outbox(client, ledger, expected_errors):
    if not client.broker:
        return
    now = int(time.time())
    with ledger.store.transaction() as db:
        db.execute('DELETE FROM nats_outbox WHERE saved_at <= ?', (now - OUTBOX_SECONDS,))
        rows = db.execute('''SELECT id,envelope FROM nats_outbox WHERE tenant=? AND agent=? AND thread=?
            AND COALESCE(state,'') NOT IN ('refused','dropped') AND broker IS NOT ? AND retry_after<=?
            ORDER BY retry_after,saved_at,id LIMIT 4''', (*ledger.key, ledger.thread, client.broker, now)).fetchall()
        db.executemany('UPDATE nats_outbox SET retry_after=? WHERE tenant=? AND agent=? AND id=?',
                       ((now + 60, *ledger.key, row['id']) for row in rows))
    for row in rows:
        try:
            await post_saved(client, ledger.store, ledger.key, ledger.thread, json.loads(row['envelope']), replay=True)
        except expected_errors as error:
            LOG.debug('NATS outbox %s still pending (%s)', row['id'], type(error).__name__)


async def print_unread(client, target):
    try:
        response = await client.request('ctl.unread', {'with': target}, timeout=1)
        count, ids = response.get('count'), response.get('ids')
        if (type(count) is not int or not isinstance(ids, list)
                or len(ids) != min(count, 1000)):
            return
        checked_ids = [identifier(value) for value in ids]
    except Exception as error:
        # Older or unavailable control must not delay the send beyond the read timeout.
        LOG.debug('NATS unread lookup unavailable (%s)', type(error).__name__)
        return
    if count:
        details = ', '.join(checked_ids)
        if count > len(checked_ids):
            details += f', {count - len(checked_ids)} more'
        try:
            print(f'you have {count} unread message(s) from {target} ({details})', file=sys.stderr)
        except (OSError, ValueError) as error:
            LOG.debug('NATS unread hint could not be written (%s)', type(error).__name__)


def agreed_summary(value):
    summary = value.strip()
    try:
        valid = summary.splitlines() == [summary] and len(summary.encode('utf-8')) <= 512
    except UnicodeError:
        valid = False
    if not valid or '\0' in summary:
        raise BridgeError('--agreed requires one nonempty line of at most 512 UTF-8 bytes')
    if contains_findings(summary):
        raise BridgeError('Possible secrets detected; redact the agreement before sending')
    return summary


def send_command(args):
    settings = config(args.nats_config)
    source = agent_name(args.source or os.environ.get('CSL_AGENT'), registration=True)
    reply_to = None
    if args.is_reply:
        if not args.to or not args.message_id or args.in_reply_to:
            raise BridgeError('NATS reply requires the full positional message UUID and --to')
        reply_to = identifier(args.message_id)
    target = agent_name(args.to, registration=True)
    if source == target or source not in settings['agents']:
        raise BridgeError('NATS sender must be locally configured and different from the target')
    text = args.text
    if text is None:
        if str(args.text_file) == '-':
            data = sys.stdin.buffer.read(MAX_BODY + 1)
        else:
            with args.text_file.open('rb') as stream:
                data = stream.read(MAX_BODY + 1)
        try:
            text = data.decode('utf-8')
        except UnicodeError:
            raise BridgeError('NATS message body must be UTF-8') from None
    note = getattr(args, 'note', None)
    if note is not None:
        if not note.strip():
            raise BridgeError('--note requires nonempty text')
        text = f'Note: {note}\n\n{text}'
    body_text(text)
    if contains_findings(text):
        raise BridgeError('Possible secrets detected; select redacted text before sending')
    urgent, reason = getattr(args, 'urgent', False), getattr(args, 'reason', None)
    if urgent != bool(reason):
        raise BridgeError('Use --urgent and --reason together')
    now = getattr(args, 'now', False)
    task = getattr(args, 'task', False)
    agreed = getattr(args, 'agreed', None)
    if agreed is not None:
        if task or urgent or not (now or reply_to):
            raise BridgeError('--agreed requires a dialog message or reply')
        agreed = agreed_summary(agreed)
    again = getattr(args, 'again', False)
    if again and args.id:
        raise BridgeError('Use either --again or --id')
    urgency = 'urgent' if urgent else 'now' if now else 'normal'
    message_id = identifier(args.id) if args.id else str(uuid.uuid4())
    envelope = {'v': 1, 'id': message_id, 'from': source, 'to': target, 'kind': 'reply' if reply_to else 'message',
                'reply_to': reply_to, 'urgency': urgency,
                'created_at': datetime.now(timezone.utc).isoformat(), 'body': text,
                'client_version': build_version(), 'attachments': [], 'items': []}
    if reason:
        from csl_agents import URGENT_REASONS
        envelope['reason'] = URGENT_REASONS.get(reason, reason)
    # Legacy urgency "now" is the wire spelling of explicit dialog. Keep it
    # byte-compatible with saved sends. Unflagged replies inherit on control.
    if task:
        envelope['message_kind'] = 'task'
    if agreed is not None:
        envelope['agreed'] = agreed
    needs_message_kinds = task or agreed is not None
    from csl_nats_tools import attachment, file_id
    file_ids = list(dict.fromkeys(file_id(value) for value in getattr(args, 'attach', [])))
    thread = settings['agents'][source]['session']
    store = Store(settings['connector_home'])

    def save():
        remembered = remember_send(store, settings['tenant'], envelope, thread,
                                   guard_duplicate=not args.id and not again)
        print('message_id=' + message_id, file=sys.stderr)
        print('retry_from=' + shlex.join(('--from', source)), file=sys.stderr)
        if reply_to:
            print('retry_reply=' + shlex.join((reply_to, '--to', target)), file=sys.stderr)
        return remembered

    async def send(remembered):
        client = await Client.connect_active(settings, source)
        try:
            if needs_message_kinds and not getattr(client, 'message_kinds', False):
                raise BridgeError('Explicit task and agreement options require NATS control with message kinds enabled')
            for value in file_ids:
                metadata = await client.request('ctl.fetch', {'id': value, 'offset': 0})
                info = attachment({key: metadata.get(key) for key in ('id', 'name', 'size')})
                if info['id'] != value:
                    raise BridgeError('NATS file metadata changed')
                envelope['attachments'].append(info)
            if remembered is None:
                remembered = save()
            await print_unread(client, target)
            return await post_saved(client, store, (settings['tenant'], source), thread, remembered)
        finally:
            await close_best_effort(client.connection)

    try:
        # Persist and print a retry ID only once the send can be retried.
        remembered = None if file_ids or needs_message_kinds else save()
        result = run_cli(send(remembered))
    except BridgeError:
        raise
    except Exception as error:
        raise BridgeError(f'NATS send unconfirmed ({type(error).__name__}); retry with the printed config pin and message ID') from None
    finally:
        store.close()
    if result['state'] == 'pending_pair':
        try:
            print(f'held: pair {source} -> {target} awaiting approval', file=sys.stderr)
        except (OSError, ValueError):
            pass
    if now:
        result = dict(result, urgency='now')
    print(encode(result))


def run_cli(operation):
    def keep_tls_log(record):
        return (record.levelno != logging.WARNING or
                record.getMessage() != 'returning true from eof_received() has no effect when using ssl')

    # asyncio reports the stream reader's ignored half-close flag during TLS shutdown.
    asyncio_log = logging.getLogger('asyncio')
    asyncio_log.addFilter(keep_tls_log)
    try:
        return asyncio.run(operation)
    finally:
        asyncio_log.removeFilter(keep_tls_log)
