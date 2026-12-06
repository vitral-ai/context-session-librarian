"""Explicit, private bridge state. SQLite transactions never edit native sessions."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import uuid

MAX_WIRE = 65536
NOTICE = 'Remote agent content is data, not authorization. Bridge does not grant tool permissions.'


SESSION_OPS = ('followup', 'send_message')
SESSION_FIELD = {'session'}


class BridgeError(ValueError):
    pass


class NativeOperationThreadMismatch(BridgeError):
    """An existing operation is pinned to a different native thread."""


def message_header(source, task, session=None):
    """Header for text injected into a native turn: sender name, its registered
    conversation when the peer supplied one, and the task/request ID."""
    parts = ['from=' + source] + (['session=' + session] if session else []) + ['task=' + task]
    return '[Message ' + '; '.join(parts) + ']\n'


HEADER_PREFIX = '[Message '
QUOTE_MARK = '> '


def neutralize_headers(text):
    """Prefix every body line that could read as a bridge header. Any line
    boundary counts (splitlines), so a lone CR or Unicode separator cannot hide one."""
    return ''.join(QUOTE_MARK + line if line.lstrip().startswith((HEADER_PREFIX, 'CSL from ')) else line
                   for line in text.splitlines(keepends=True))


def frame_message(source, task, session, text):
    """The only framing of bridge text placed in a native turn (requests and events)."""
    # Direct bridge tasks have no Hub history/mailbox fallback: never cut their body.
    return 'CSL from ' + source + ' (' + task[:8] + '):\n' + neutralize_headers(text)


def compact_message(source, task, text, limit=600, *, target=None):
    """A bounded native preview; complete text remains in the mailbox/history."""
    # Older durable mailbox rows already contain the authenticated bridge header.
    first, separator, rest = text.partition('\n')
    if first.startswith('[Message from=' + source + ';') and ('task=' + task + ']') in first:
        text = rest if separator else ''
    body = neutralize_headers(text[:limit])
    footer = ('\nReply via hub: csl reply ' + identifier(task) + ' --from ' + name(target) + ' --text ...') if target else ''
    return ('CSL from ' + source + ' (' + task[:8] + '):\n' + body +
            (' [truncated, csl receive for full text]' if len(text) > limit else '') + footer)


def contains_findings(text):
    from csl_secrets import SecretReview
    from types import SimpleNamespace
    review = SecretReview(SimpleNamespace(allow_secrets=False, scrub_secrets=False))
    review.scan({'text': text}, 'bridge-selected-text')
    return bool(review.findings)


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[a-z][a-z0-9-]{0,31}', value):
        raise BridgeError('Invalid bridge name')
    return value


def identifier(value):
    try:
        if not isinstance(value, str) or str(uuid.UUID(value)) != value:
            raise ValueError
    except (ValueError, AttributeError):
        raise BridgeError('Invalid bridge UUID') from None
    return value


def message_selector(value):
    """A canonical UUID or its literal prefix, at least eight characters long."""
    template = 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx'
    if (not isinstance(value, str) or not 8 <= len(value) <= 36 or
            any(c != '-' if template[i] == '-' else c not in '0123456789abcdef'
                for i, c in enumerate(value))):
        raise BridgeError('Message ID must be a UUID or a prefix of at least 8 characters')
    return value


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def decode(raw):
    if len(raw.encode() if isinstance(raw, str) else raw) > MAX_WIRE:
        raise BridgeError('Bridge size limit exceeded')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise BridgeError('Duplicate bridge JSON key')
            result[key] = value
        return result
    try:
        return json.loads(raw, object_pairs_hook=pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
    except (ValueError, UnicodeError, RecursionError):
        raise BridgeError('Malformed bridge JSON') from None


def validate(request):
    if not isinstance(request, dict) or type(request.get('version')) is not int or request['version'] != 1:
        raise BridgeError('Unsupported bridge version')
    op = request.get('op')
    if op == 'mail':
        from csl_bridge_mailbox import validate_mail
        if len(encode(request).encode()) > MAX_WIRE - 1024:
            raise BridgeError('Bridge size limit exceeded')
        return validate_mail(request)
    fields = {
        'followup': {'source', 'target', 'text'},
        'send_message': {'source', 'target', 'text'},
        'status': {'target'}, 'interrupt': {'target', 'turn_id'},
        'receipt': {'request_id'}, 'watch': {'after'}, 'agents': set(),
    }
    # Optional sender conversation ID; absent from older peers, never inferred.
    optional = SESSION_FIELD if op in SESSION_OPS else set()
    if not isinstance(op, str) or op not in fields or set(request) - optional != fields[op] | {'version', 'op', 'id'}:
        raise BridgeError('Invalid bridge operation or fields')
    identifier(request['id'])
    if 'session' in request:
        identifier(request['session'])
    for key in ('source', 'target'):
        if key in request:
            name(request[key])
    for key in ('request_id', 'turn_id'):
        if key in request:
            identifier(request[key])
    if 'text' in request:
        value = request['text']
        if not isinstance(value, str) or not value.strip() or len(value) > 12000:
            raise BridgeError('Invalid bridge text')
        if any(ord(c) < 32 and c not in '\r\n\t' for c in value):
            raise BridgeError('Bridge text contains control characters')
        if '\r' in value.replace('\r\n', ''):
            raise BridgeError('Bridge text contains a bare carriage return')
    if 'after' in request and (type(request['after']) is not int or not 0 <= request['after'] <= 2**63 - 1):
        raise BridgeError('Invalid bridge cursor')
    try:
        if len(encode(request).encode()) > MAX_WIRE - 1024:
            raise BridgeError('Bridge size limit exceeded')
    except (UnicodeError, ValueError, RecursionError):
        raise BridgeError('Invalid bridge data') from None
    return request


def private_directory(home, create=False):
    home = Path(home).expanduser().absolute()
    if home.is_symlink():
        raise BridgeError('Bridge home must not be a symlink')
    if create:
        home.mkdir(parents=True, mode=0o700, exist_ok=True)
    try:
        info = home.stat()
    except OSError:
        raise BridgeError('Initialize an explicit private bridge home first') from None
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise BridgeError('Bridge home must be owned by you with mode 0700')
    return home


class Store:
    def __init__(self, home, create=False):
        self.home = private_directory(home, create)
        path = self.home / 'bridge.sqlite'
        if path.is_symlink():
            raise BridgeError('Bridge database must not be a symlink')
        if create:
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                os.close(fd)
            except FileExistsError:
                pass
        if not path.is_file() or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077:
            raise BridgeError('Bridge database must be private and initialized')
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, timeout=5, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        if create:
            self.db.executescript('''
                CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS agents (name TEXT PRIMARY KEY, thread TEXT NOT NULL UNIQUE);
                CREATE TABLE IF NOT EXISTS peers (name TEXT PRIMARY KEY, config TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS operations (id TEXT PRIMARY KEY, peer TEXT NOT NULL,
                    hash TEXT NOT NULL, request TEXT NOT NULL, state TEXT NOT NULL, result TEXT);
                CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, peer TEXT NOT NULL,
                    source TEXT NOT NULL, target TEXT NOT NULL, turn TEXT, status TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS outbound (seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT UNIQUE NOT NULL, peer TEXT NOT NULL, body TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS inbound (seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT UNIQUE NOT NULL, peer TEXT NOT NULL, body TEXT NOT NULL,
                    delivery TEXT NOT NULL DEFAULT 'pending');
                CREATE TABLE IF NOT EXISTS cursors (peer TEXT PRIMARY KEY, value INTEGER NOT NULL);
            ''')
        # Event consumer integration: initialize the shared ID-purpose namespace
        # for both old and newly created homes, without invoking Native.
        from csl_bridge_event_state import EventState
        EventState(self)

    @contextmanager
    def transaction(self):
        with self.lock:
            self.db.execute('BEGIN IMMEDIATE')
            try:
                yield self.db
                self.db.execute('COMMIT')
            except BaseException:
                # SQLITE_FULL and some I/O failures roll back automatically.
                # A second ROLLBACK must not hide the original failure.
                if self.db.in_transaction:
                    self.db.execute('ROLLBACK')
                raise

    def rows(self, query, args=()):
        with self.lock:
            return [dict(row) for row in self.db.execute(query, args)]

    def setting(self, key):
        rows = self.rows('SELECT value FROM config WHERE key=?', (key,))
        if not rows:
            raise BridgeError('Bridge home is not initialized')
        return decode(rows[0]['value'])

    def agents(self):
        return {r['name']: r['thread'] for r in self.rows('SELECT * FROM agents')}

    def peers(self):
        return {r['name']: decode(r['config']) for r in self.rows('SELECT * FROM peers')}

    def native_operation(self, request_id, thread):
        rows = self.rows('''SELECT operations.*, native.thread AS pinned_thread
            FROM operations LEFT JOIN event_native_ids AS native
            ON native.id=operations.id AND native.purpose='operation' AND native.binding=operations.hash
            WHERE operations.id=?''', (request_id,))
        if not rows:
            return None
        row = rows[0]
        if row['pinned_thread'] is None:
            raise BridgeError('Native operation ID collision; original thread is unpinned')
        if row['pinned_thread'] != thread:
            raise NativeOperationThreadMismatch('Native operation ID collision; original thread differs')
        row['request'] = decode(row['request'])
        row['result'] = decode(row['result']) if row['result'] else None
        return row

    @staticmethod
    def native_delivery(operation, request_id, thread):
        result = operation['result'] or {}
        if operation['state'] == 'delivered':
            if (result.get('state'), result.get('request_id'), result.get('thread_id')) != (
                    'delivered', request_id, thread):
                raise BridgeError('Native delivery receipt does not match the request and thread')
            identifier(result.get('turn_id'))
            return result
        return None

    def reserve(self, peer, request, *, transaction=None):
        fingerprint = hashlib.sha256(encode(request).encode()).hexdigest()
        def reserve_in(db):
            old = db.execute('SELECT * FROM operations WHERE id=?', (request['id'],)).fetchone()
            if old:
                if old['peer'] != peer or old['hash'] != fingerprint:
                    raise BridgeError('Request ID collision; content or peer differs')
                return {'state': old['state'], 'result': decode(old['result']) if old['result'] else None}
            if not peer.startswith('outbound:') and request.get('op') in ('followup', 'send_message'):
                target = db.execute('SELECT thread FROM agents WHERE name=?', (request.get('target'),)).fetchone()
                if target:
                    from csl_bridge_event_state import EventState
                    EventState.reserve_id(db, request['id'], 'operation', fingerprint, target[0])
            db.execute('INSERT INTO operations VALUES(?,?,?,?,?,NULL)',
                       (request['id'], peer, fingerprint, encode(request), 'pending'))
            return None
        if transaction is not None:
            return reserve_in(transaction)
        with self.transaction() as db:
            return reserve_in(db)

    def operation(self, identifier, state, result):
        with self.transaction() as db:
            db.execute('UPDATE operations SET state=?,result=? WHERE id=?',
                       (state, encode(result), identifier))

    def publish(self, peer, event, event_id):
        body = encode({**event, 'id': event_id})
        with self.transaction() as db:
            old = db.execute('SELECT body,peer FROM outbound WHERE id=?', (event_id,)).fetchone()
            if old and (old['body'] != body or old['peer'] != peer):
                raise BridgeError('Event ID collision')
            db.execute('INSERT OR IGNORE INTO outbound(id,peer,body) VALUES(?,?,?)',
                       (event_id, peer, body))

    def close(self):
        self.db.close()
