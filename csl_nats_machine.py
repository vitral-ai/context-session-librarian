"""Handle owner enrollment requests on an existing configured connector."""
import asyncio
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import re
import shlex
import ssl
import sqlite3
import stat
import subprocess
import sys
import time
from tempfile import NamedTemporaryFile
from threading import Event, RLock, Thread

from csl_bridge_rpc import RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, Store, decode, encode, identifier, private_directory
from csl_nats import NATIVE_PEER, Client, agent_name, close_best_effort, config, private_file, report_nats_error, run_receiver
from csl_nats_enrollment import machine
from csl_nats_renewal import JWT_START, SEED_START, CredentialChangeActive, claims, renewal_lock

HOOK_EVENTS = ('SessionStart', 'UserPromptSubmit', 'PostToolUse', 'Stop')
PROVISION_WAIT = 8
WATCHDOG_INTERVAL = 10
STUCK_AFTER = 180
SUBSCRIBE_RETRY_DELAY = 2
SOURCE_BLOCKER_LIMIT = 128
LOG = logging.getLogger(__name__)
APPLY_ERRORS = (BridgeError, OSError, ValueError, KeyError, TypeError, sqlite3.Error,
                RuntimeRejected, RuntimeUnavailable, subprocess.SubprocessError)


def read_private(path):
    return json.loads(private_file(path).read_text(encoding='utf-8'))


def claude_settings(path):
    """Read a Claude settings.json, or {} if there is none.

    Claude itself writes it 0644; an owned file no one else can write is
    tightened to 0600 before use. A symlink, another owner's file or one
    others can write is still refused."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {}
    except OSError:
        return read_private(path)
    try:
        info = os.fstat(descriptor)
        if (stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
                and info.st_mode & 0o077 and not info.st_mode & 0o022):
            os.fchmod(descriptor, info.st_mode & 0o700)
    finally:
        os.close(descriptor)
    return read_private(path)


def owned_directory(path):
    """A user config directory (a Claude profile, ~/.config/csl): owned by you
    and writable by no one else. ~/.claude and ~/.config/csl are usually 0755,
    so they need not be 0700 like a CSL home."""
    path = Path(path).expanduser().absolute()
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        raise BridgeError('Config directory must be owned by you and not writable by others')
    return path


def write_private(path, text, *, config_dir=False):
    """Atomically write a 0600 file; its directory must be a private CSL home,
    or with config_dir=True a user config directory (see owned_directory)."""
    owned_directory(path.parent) if config_dir else private_directory(path.parent, create=True)
    if path.exists() or path.is_symlink():
        private_file(path)
    temporary = None
    try:
        with NamedTemporaryFile(mode='w', dir=path.parent, prefix='.csl-provision-',
                                encoding='utf-8', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def enrollment_credentials(jwt, seed, name):
    import nkeys

    try:
        claim = claims(jwt)
        if (claim['name'] != name or not isinstance(seed, str)
                or not re.fullmatch(r'SU[A-Z2-7]{56}', seed)):
            raise ValueError
        key = nkeys.from_seed(seed.encode('ascii'))
        try:
            if key.public_key.decode('ascii') != claim['sub']:
                raise ValueError
        finally:
            key.wipe()
    except Exception:
        raise BridgeError('Invalid credential for the enrolled agent') from None
    return f'{JWT_START}\n{jwt}\n------END NATS USER JWT------\n\n{SEED_START}\n{seed}\n------END USER NKEY SEED------\n'


@dataclass
class ReceiverDrain:
    request: Event | None = None
    carry_claude: bool = False
    beat: float = 0.0
    task: asyncio.Task | None = None


@dataclass
class ReceiverRun:
    stop: Event
    thread: Thread
    session: str
    drain: ReceiverDrain
    ready: Event


class Receivers:
    def __init__(self, connector, path):
        self.connector = connector
        self.path = path
        self.running = {}
        self.retiring = {}
        self.lock = RLock()
        with connector.store.transaction() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS nats_move_pauses (
                agent TEXT PRIMARY KEY, session TEXT NOT NULL, operation TEXT NOT NULL,
                state TEXT NOT NULL)''')

    def paused(self, name):
        rows = self.connector.store.rows('SELECT session,operation,state FROM nats_move_pauses WHERE agent=?', (name,))
        return rows[0] if rows else None

    def start(self, settings, name, endpoint):
        with self.lock:
            previous = self.paused(name)
            if previous and previous['state'] != 'draining':
                if previous['state'] != 'finished' or previous['session'] == endpoint['session']:
                    return Event()
                with self.connector.store.transaction() as db:
                    db.execute('DELETE FROM nats_move_pauses WHERE agent=?', (name,))
            return self.start_receiver(settings, name, endpoint).ready

    def start_receiver(self, settings, name, endpoint):
        if (run := self.running.get(name)) and run.thread.is_alive() and not run.stop.is_set():
            if run.session == endpoint['session']:
                return run
            self.stop(name)
        stop, ready, drain = Event(), Event(), ReceiverDrain(beat=time.monotonic())
        session = endpoint['session']
        if endpoint.get('cli') != 'claude':
            from csl_nats_turns import prepare
            with self.connector.store.transaction() as db:
                prepare(db)
            with self.connector.store.lock:
                self.connector.nats_turn_routes[name, session] = settings['tenant']
        thread = self.connector.spawn(run_receiver, self.connector, settings, name, endpoint,
                                      self.path, stop, ready, drain)
        run = ReceiverRun(stop, thread, session, drain, ready)
        self.running[name] = run
        return run

    def retired(self, name):
        """Forget a retired receiver once its thread has exited; report whether it has."""
        run = self.retiring.get(name)
        if run is None:
            return True
        if run.thread.is_alive():
            return False
        del self.retiring[name]
        self.remove_turn_route(name, run.session)
        return True

    def remove_turn_route(self, name, session):
        with self.connector.store.lock:
            self.connector.nats_turn_routes.pop((name, session), None)

    def stop(self, name):
        with self.lock:
            if not self.retired(name):
                raise BridgeError('Receiver is still stopping; retry the same operation')
            if run := self.running.get(name):
                run.stop.set()
                run.thread.join(timeout=2.5)
                if run.thread.is_alive():
                    raise BridgeError('Receiver is still stopping; retry the same operation')
                self.remove_turn_route(name, run.session)
                del self.running[name]

    def abandon(self, name):
        """Retire a receiver that no longer makes progress.

        Cancel the loop's receiver task even during broker connect or cleanup.
        Wait for its thread to exit before starting a replacement."""
        run = self.running.pop(name)
        run.stop.set()
        self.retiring[name] = run
        self.cancel_receiver(run)

    @staticmethod
    def cancel_receiver(run):
        if task := run.drain.task:
            try:
                task.get_loop().call_soon_threadsafe(task.cancel)
            except RuntimeError:
                pass  # The receiver loop already closed.

    def supervise_once(self, quiet):
        """Keep running receivers equal to the configured ones, without a connector restart.

        New config entries are started, removed ones stopped, and a receiver
        whose thread died or whose loop has not advanced for STUCK_AFTER
        seconds is restarted. Pending provisioning and move pauses are left
        to their own operations."""
        from csl_nats import local_receivers

        with self.lock:
            settings = config(self.path, quarantine=True)
            pending = {row['name'] for row in self.connector.store.rows('SELECT name FROM nats_provisioning')} \
                if self.connector.store.rows("SELECT name FROM sqlite_master WHERE name='nats_provisioning'") else set()
            wanted = local_receivers(self.connector, settings, quiet=quiet)
            quiet.clear()
            quiet.update(set(settings['agents']) - set(wanted))
            now = time.monotonic()
            for name in list(self.retiring):
                if not self.retired(name):
                    # nats-py can consume cancellation while flushing a
                    # publish. A Claude batch fetch can then publish again.
                    self.cancel_receiver(self.retiring[name])
                    LOG.warning('NATS receiver %s has not exited after retirement; retrying cancellation', name)
            for name in list(self.running):
                if name in pending or self.paused(name):
                    continue
                run = self.running[name]
                if name not in wanted:
                    LOG.info('NATS receiver %s removed from configuration; stopping', name)
                    try:
                        self.stop(name)
                    except BridgeError:
                        self.abandon(name)
                elif not run.thread.is_alive():
                    LOG.warning('NATS receiver %s exited; restarting', name)
                    del self.running[name]
                    self.remove_turn_route(name, run.session)
                elif now - run.drain.beat > STUCK_AFTER:
                    LOG.warning('NATS receiver %s stuck for %ds; restarting', name, int(now - run.drain.beat))
                    self.abandon(name)
                elif run.session != wanted[name]['session']:
                    LOG.info('NATS receiver %s moved to another session; restarting', name)
                    self.stop(name)
            for name, endpoint in wanted.items():
                if name not in self.running and name not in pending and name not in self.retiring:
                    if not self.paused(name):
                        LOG.info('NATS receiver %s started by the watchdog', name)
                    self.start(settings, name, endpoint)

    def supervise(self):
        quiet = set()
        while not self.connector.stop.wait(WATCHDOG_INTERVAL):
            try:
                self.supervise_once(quiet)
            except (BridgeError, OSError, sqlite3.Error) as error:
                LOG.warning('NATS receiver watchdog deferred (%s)', type(error).__name__)

    def move_endpoint(self, name, session):
        configured = read_private(self.path)['agents']
        if name not in configured:
            raise BridgeError('Unknown local move endpoint')
        settings = config(self.path, excluded_agents=set(configured) - {name})
        endpoint = settings['agents'][name]
        if endpoint['session'] != session:
            raise BridgeError('Move endpoint does not match the configured session')
        return settings, endpoint

    def move_retention(self, name, session, operation):
        from nats.errors import Error

        name = agent_name(name, registration=True)
        settings, _ = self.move_endpoint(name, identifier(session))
        request = {'id': identifier(operation)}

        async def read():
            client = await Client.connect_active(settings, name)
            try:
                return await client.request('ctl.move_retention', request, timeout=4)
            finally:
                await close_best_effort(client.connection)

        try:
            return asyncio.run(read())
        except (Error, OSError):
            raise BridgeError('Move retention authority could not be verified') from None

    def source_idle(self, name, endpoint, tenant):
        if endpoint.get('cli') != 'claude':
            from csl_move_native import codex_source_may_be_open

            session = endpoint['session']
            native = self.connector.ready().call('thread/read', {'threadId': session, 'includeTurns': False})
            thread = native['thread']
            if thread['id'] != session:
                return False
            status = thread['status']['type']
            return status == 'idle' or (status == 'notLoaded' and
                                        not codex_source_may_be_open(session, thread.get('path')))
        from csl_bridge_claude_notify import wake_incarnation
        from csl_nats import ClaudeInbox

        wake_incarnation(endpoint['session'], endpoint['claude_config'], missing_ok=True)
        store = Store(endpoint['mailbox_home'])
        try:
            route = ClaudeInbox(store, tenant, name, endpoint['session']).route
            rows = store.rows('''SELECT running,wake_pending FROM nats_claude_turns
                                 WHERE tenant=? AND agent=? AND session=?''', route)
            return bool(rows and not rows[0]['running'] and not rows[0]['wake_pending'])
        finally:
            store.close()

    def claude_move_guard(self, settings, name, endpoint, operation, *, pause):
        if endpoint.get('cli') != 'claude':
            return True
        from csl_nats import ClaudeInbox

        store = Store(endpoint['mailbox_home'])
        try:
            inbox = ClaudeInbox(store, settings['tenant'], name, endpoint['session'])
            return inbox.move_guard(operation, pause=pause)
        finally:
            store.close()

    def release_move_drain(self, settings, name, endpoint, operation):
        self.claude_move_guard(settings, name, endpoint, operation, pause=False)
        with self.connector.store.transaction() as db:
            db.execute("DELETE FROM nats_move_pauses WHERE agent=? AND operation=? AND state='draining'",
                       (name, operation))

    def codex_source_blockers(self, tenant, name, session):
        rows = self.connector.store.rows("""
            SELECT id FROM nats_handoffs WHERE tenant=? AND agent=? AND thread=?
            UNION
            SELECT o.id FROM operations o
            JOIN event_native_ids n ON n.id=o.id AND n.purpose='operation' AND n.binding=o.hash
            WHERE n.thread=? AND o.peer=? AND o.state IN ('pending','invoking','uncertain')
            ORDER BY id LIMIT ?
        """, (tenant, name, session, session, NATIVE_PEER, SOURCE_BLOCKER_LIMIT + 1))
        if not rows:
            return {}
        return {'step': 'source_inflight',
                'blocking_ids': [row['id'] for row in rows[:SOURCE_BLOCKER_LIMIT]],
                'blockers_truncated': len(rows) > SOURCE_BLOCKER_LIMIT}

    def rebind_source_check(self, name, operation):
        # The move pause is persistent and operation-bound. A point-in-time
        # clean ledger on a running receiver is insufficient to fence cutover.
        with self.lock:
            session = identifier(self.connector.store.agents().get(name))
            settings, endpoint = self.move_endpoint(name, session)
            if endpoint.get('cli', 'codex') != 'codex':
                raise BridgeError('Expected a Codex source')
            blocked = self.codex_source_blockers(settings['tenant'], name, session)
            if blocked:
                return {'state': 'busy', 'operation_id': operation, **blocked}
            pause = self.paused(name)
            if (not pause or (pause['session'], pause['operation'], pause['state']) !=
                    (session, operation, 'paused') or name in self.running):
                return {'state': 'busy', 'step': 'source_not_paused', 'operation_id': operation}
            if not self.source_idle(name, endpoint, settings['tenant']):
                return {'state': 'busy', 'step': 'source_idle', 'operation_id': operation}
            return {'state': 'ready', 'step': 'source_guard', 'operation_id': operation}

    def move_pause(self, name, session, operation, *, resume=False):
        name = agent_name(name, registration=True)
        binding = (identifier(session), identifier(operation))
        with self.lock:
            previous = self.paused(name)
            if previous and (previous['session'], previous['operation']) != binding:
                raise BridgeError('Another operation owns this receiver pause')
            if previous and previous['state'] in ('finishing', 'finished'):
                raise BridgeError('Move source has already been committed')
            settings, endpoint = self.move_endpoint(name, session)
            if resume:
                return self.resume_move(settings, name, endpoint, previous)
            if previous and previous['state'] != 'draining':
                if previous['state'] == 'resuming':
                    return {'state': 'busy', 'step': 'receiver_resume'}
                self.stop(name)
                if (self.source_idle(name, endpoint, settings['tenant'])
                        and self.claude_move_guard(settings, name, endpoint, operation, pause=True)):
                    return {'state': 'paused'}
                return {'state': 'busy', 'step': 'source_idle'}
            if not self.source_idle(name, endpoint, settings['tenant']):
                if previous:
                    self.release_move_drain(settings, name, endpoint, operation)
                return {'state': 'busy', 'step': 'source_idle'}
            if name not in self.running:
                raise BridgeError('Move receiver is not running')
            drain = self.running[name].drain
            request = Event()
            with self.connector.store.transaction() as db:
                db.execute("INSERT OR IGNORE INTO nats_move_pauses VALUES (?,?,?,'draining')",
                           (name, session, operation))
            paused = False
            try:
                if not self.claude_move_guard(settings, name, endpoint, operation, pause=True):
                    return {'state': 'busy', 'step': 'source_idle'}
                drain.carry_claude = endpoint.get('cli') == 'claude'
                drain.request = request
                if not request.wait(6) or not self.source_idle(name, endpoint, settings['tenant']):
                    blocked = (self.codex_source_blockers(settings['tenant'], name, session)
                               if endpoint.get('cli', 'codex') == 'codex' else {})
                    return {'state': 'busy', 'step': 'source_drain', **blocked}
                with self.connector.store.transaction() as db:
                    db.execute("UPDATE nats_move_pauses SET state='paused' WHERE agent=? AND operation=?",
                               (name, operation))
                paused = True
                self.stop(name)
                return {'state': 'paused'}
            finally:
                drain.request = None
                drain.carry_claude = False
                if not paused:
                    self.release_move_drain(settings, name, endpoint, operation)

    def move_commit(self, name, session, operation):
        from csl_agents import SENDER_ROUTES

        name = agent_name(name, registration=True)
        binding = (identifier(session), identifier(operation))
        with self.lock:
            previous = self.paused(name)
            if (not previous or (previous['session'], previous['operation']) != binding
                    or previous['state'] not in ('paused', 'finishing', 'finished')):
                raise BridgeError('Move source is not paused for this operation')
            if previous['state'] == 'finished':
                return {'state': 'finished'}
            raw = read_private(self.path)
            old = raw['agents'].get(name)
            if old and old['session'] != session:
                raise BridgeError('Source agent now points to a different session')
            self.stop(name)
            with self.connector.store.transaction() as db:
                db.execute("UPDATE nats_move_pauses SET state='finishing' WHERE agent=?", (name,))
            if old:
                raw['agents'].pop(name)
                write_private(self.path, encode(raw))
            try:
                routes = read_private(SENDER_ROUTES)
            except FileNotFoundError:
                routes = {}
            if routes.get('senders', {}).get(name) == str(self.path):
                routes['senders'].pop(name)
                # Destination enrollment is tenant-wide even when its local sender route moves.
                write_private(SENDER_ROUTES, encode(routes))
            with self.connector.store.transaction() as db:
                db.execute('DELETE FROM agents WHERE name=? AND thread=?', (name, session))
                db.execute("UPDATE nats_move_pauses SET state='finished' WHERE agent=?", (name,))
            if self.connector.agents.get(name) == session:
                self.connector.agents.pop(name)
            return {'state': 'finished'}

    def resume_move(self, settings, name, endpoint, previous):
        if previous and previous['state'] in ('paused', 'draining'):
            if previous['state'] == 'paused':
                self.stop(name)
            with self.connector.store.transaction() as db:
                db.execute("UPDATE nats_move_pauses SET state='resuming' WHERE agent=?", (name,))
        run = self.running.get(name)
        if previous and (run is None or run.stop.is_set() or not run.thread.is_alive()):
            self.stop(name)
            run = self.start_receiver(settings, name, endpoint)
        if (run is None or not run.ready.wait(PROVISION_WAIT) or not run.ready.is_set()
                or not run.thread.is_alive() or run.stop.is_set()):
            return {'state': 'busy', 'step': 'receiver_ready'}
        if previous:
            self.claude_move_guard(settings, name, endpoint, previous['operation'], pause=False)
            with self.connector.store.transaction() as db:
                db.execute('DELETE FROM nats_move_pauses WHERE agent=?', (name,))
        return {'state': 'resumed'}


def check_launcher(path):
    """The launcher runs as `<this python> <launcher> bridge ...` in Claude hooks, so it
    must be the CSL Python entry (the release's csl file), not a shell wrapper."""
    path = Path(path).expanduser().absolute()
    if not path.is_file():
        raise BridgeError('Machine provisioning requires a CSL launcher')
    with open(path, 'rb') as stream:
        first = stream.readline(256)
    if first.startswith(b'#!') and b'python' not in first:
        raise BridgeError(f'Machine launcher {path} is not a Python script; point "launcher" at the CSL '
                          'release csl file, not a shell wrapper')
    return path


def machine_without_provisioning(path):
    """True when the metadata at path has no machine credentials (a laptop); checks the launcher."""
    metadata = read_private(path)
    check_launcher(metadata.get('launcher', ''))
    return 'credentials' not in metadata


class Machine:
    def __init__(self, receivers, path):
        from csl_nats_codex_rebind import prepare_schema

        self.receivers = receivers
        self.connector = receivers.connector
        metadata = read_private(path)
        # credentials (the machine's provisioning creds) is checked when given;
        # a laptop without provisioning has none.
        if set(metadata) - {'credentials'} != {'machine', 'credentials_dir', 'mailbox_dir',
                                               'claude_configs', 'sender_routes', 'launcher'}:
            raise BridgeError('Invalid NATS machine provisioning configuration')
        self.label = machine(metadata['machine'])
        self.credentials = private_file(metadata['credentials']) if 'credentials' in metadata else None
        self.credentials_dir = Path(metadata['credentials_dir']).expanduser().absolute()
        self.mailbox_dir = Path(metadata['mailbox_dir']).expanduser().absolute()
        self.claude_configs = tuple(Path(path).expanduser().absolute() for path in metadata['claude_configs'])
        self.routes = Path(metadata['sender_routes']).expanduser().absolute()
        self.launcher = check_launcher(metadata['launcher'])
        self.step = 'validate'
        with self.connector.store.transaction() as db:
            prepare_schema(db)
            db.execute('''CREATE TABLE IF NOT EXISTS nats_provisioning
                (name TEXT PRIMARY KEY, action TEXT NOT NULL, endpoint TEXT NOT NULL)''')
            # A Claude fork is onboarded before anyone opens it, possibly from another
            # process (fork_local, then install_issued); keep its profile durably.
            db.execute('''CREATE TABLE IF NOT EXISTS nats_forked_profiles
                (session TEXT PRIMARY KEY, profile TEXT NOT NULL)''')
            # Where a fork start left the fork running (tmux -L <name>, its pane),
            # so offboard can say what to close. CSL never stops it.
            # One row per started fork session, so a later fork reusing the name
            # never drops the protection of an earlier one.
            db.execute('''CREATE TABLE IF NOT EXISTS nats_started_fork_sessions
                (name TEXT NOT NULL, session TEXT NOT NULL, pane TEXT NOT NULL, PRIMARY KEY (name, session))''')

    def claude_profile(self, session):
        from csl_bridge_claude_notify import endpoint

        profiles = []
        for path in self.claude_configs:
            try:
                if endpoint(path, session):
                    profiles.append(path)
            except (BridgeError, OSError):
                continue
        if len(profiles) != 1:
            raise BridgeError('Expected one live Claude profile for this session')
        return profiles[0]

    def hooks(self, profile, home, tenant, name, session, enabled):
        path = profile / 'settings.json'
        settings = claude_settings(path)
        if enabled and self.hook_install_state(profile, home, tenant, name, session, settings=settings) != 'missing':
            return
        original = encode(settings)
        hooks = settings.setdefault('hooks', {})
        for event in HOOK_EVENTS:
            command = shlex.join([sys.executable, str(self.launcher), 'bridge',
                                  '--home', str(home), 'hook', '--agent', name, '--event', event,
                                  '--nats-tenant', tenant, '--nats-hook-session', session])
            handler = {'type': 'command', 'command': command, 'timeout': 10}
            existing = hooks.get(event, [])
            if enabled and not any(handler in group.get('hooks', []) for group in existing):
                hooks[event] = [*existing, {'hooks': [handler]}]
            elif not enabled:
                hooks[event] = [group for group in existing if group != {'hooks': [handler]}]
        updated = encode(settings)
        if updated != original:
            write_private(path, updated, config_dir=True)

    def sender(self, name, enabled):
        try:
            routes = read_private(self.routes)
        except FileNotFoundError:
            routes = {'senders': {}, 'nats_recipients': []}
        original = encode(routes)
        if enabled:
            routes['senders'][name] = str(self.receivers.path)
            if name not in routes['nats_recipients']:
                routes['nats_recipients'].append(name)
        elif routes['senders'].get(name) == str(self.receivers.path):
            routes['senders'].pop(name)
            routes['nats_recipients'] = [recipient for recipient in routes['nats_recipients'] if recipient != name]
        if encode(routes) != original:
            # The sender routes live in ~/.config/csl, a user config directory.
            write_private(self.routes, encode(routes), config_dir=True)

    @staticmethod
    def check_binding(db, name, session):
        rows = db.execute('SELECT name,thread FROM agents WHERE name=? OR thread=?', (name, session)).fetchall()
        if any((row['name'], row['thread']) != (name, session) for row in rows):
            raise BridgeError('Provision request conflicts with an existing local registration')
        return bool(rows)

    def binding(self, store, name, session, enabled):
        with store.transaction() as db:
            current = self.check_binding(db, name, session)
            if enabled and not current:
                db.execute('INSERT INTO agents VALUES (?,?)', (name, session))
            elif not enabled and current:
                db.execute('DELETE FROM agents WHERE name=? AND thread=?', (name, session))

    def set_binding(self, endpoint, tenant, name, enabled):
        session = endpoint['session']
        if endpoint['cli'] == 'claude':
            home, profile = Path(endpoint['mailbox_home']), Path(endpoint['claude_config'])
            if enabled:
                self.hook_install_state(profile, home, tenant, name, session)
            store = Store(home, create=enabled)
            try:
                self.binding(store, name, session, enabled)
            finally:
                store.close()
            self.hooks(profile, home, tenant, name, session, enabled)
            return
        connector = self.connector
        with connector.locks.setdefault(name, RLock()):
            self.binding(connector.store, name, session, enabled)
            if enabled:
                connector.waiters.setdefault(name, 0)
                connector.agents[name] = session
            else:
                connector.agents.pop(name, None)

    def save_change(self, action, name, endpoint):
        with self.connector.store.transaction() as db:
            db.execute('''INSERT INTO nats_provisioning VALUES (?,?,?)
                ON CONFLICT(name) DO UPDATE SET action=excluded.action,endpoint=excluded.endpoint''',
                       (name, action, encode(endpoint)))

    def complete_change(self, action, name, endpoint):
        raw = read_private(self.receivers.path)
        enabled = action == 'onboard'
        if enabled:
            from csl_nats_hierarchy import install_instructions

            self.step = 'hierarchy_instructions'
            install_instructions()
        self.step = 'local_binding'
        if endpoint:
            self.set_binding(endpoint, raw['tenant'], name, enabled)
        self.step = 'sender_routes'
        self.sender(name, enabled)
        self.step = 'adapter_config'
        if enabled:
            raw['agents'][name] = endpoint
        else:
            raw['agents'].pop(name, None)
        write_private(self.receivers.path, encode(raw))
        if not enabled and endpoint and endpoint.get('cli') == 'claude':
            self.step = 'mailbox_removal'
            self.remove_mailbox(name, Path(endpoint['mailbox_home']).expanduser())
            self.step = 'fork_session_report'
            self.report_started_fork(name, identifier(endpoint['session']))
        if not enabled and endpoint:
            self.step = 'credential_removal'
            self.remove_credentials(name, Path(endpoint['credentials']).expanduser())
        with self.connector.store.transaction() as db:
            db.execute('DELETE FROM nats_provisioning WHERE name=?', (name,))

    def remove_mailbox(self, name, mailbox):
        """Delete the agent's CSL-created mailbox; any other path is left alone."""
        import shutil

        if mailbox.absolute() != self.mailbox_dir / name or mailbox.is_symlink():
            return
        if mailbox.is_dir():
            shutil.rmtree(mailbox)

    def remove_credentials(self, name, credentials):
        """Delete the agent's revoked CSL-written credential; any other path is left alone."""
        if credentials.absolute() != self.credentials_dir / (name + '.creds') or credentials.is_symlink():
            return
        if credentials.parent.is_dir():
            with renewal_lock(credentials):
                credentials.unlink(missing_ok=True)

    def discard_local(self, name):
        """Undo whatever a failed local onboard of name left: hook entries, mailbox,
        sender route, mapping, credential and the pending change. Each piece is
        tried on its own; returns the steps that could not be undone."""
        rows = self.connector.store.rows('SELECT endpoint FROM nats_provisioning WHERE name=?', (name,))
        raw = read_private(self.receivers.path)
        endpoint = (decode(rows[0]['endpoint']) if rows else None) or raw['agents'].get(name)
        if not endpoint:
            return []
        left = []

        def undo(step, action):
            try:
                action()
            except FileNotFoundError:
                pass
            except APPLY_ERRORS:
                left.append(step)

        session = endpoint.get('session')
        if endpoint.get('cli') == 'claude' and endpoint.get('mailbox_home'):
            home = Path(endpoint['mailbox_home']).expanduser()
            profile = Path(endpoint['claude_config']).expanduser()
            undo('hook_entries', lambda: self.hooks(profile, home, raw['tenant'], name, session, False))
            undo('mailbox_removal', lambda: self.remove_mailbox(name, home))
            if session:
                # Report (never stop) a fork session this machine started.
                undo('fork_session_report', lambda: self.report_started_fork(name, identifier(session)))
        undo('sender_routes', lambda: self.sender(name, False))

        def unmap():
            current = read_private(self.receivers.path)
            if current['agents'].pop(name, None) is not None:
                write_private(self.receivers.path, encode(current))
        undo('adapter_config', unmap)
        if endpoint.get('credentials'):
            undo('credential_removal', lambda: self.remove_credentials(name, Path(endpoint['credentials']).expanduser()))
        if not left:
            with self.connector.store.transaction() as db:
                db.execute('DELETE FROM nats_provisioning WHERE name=?', (name,))
        return left

    def resume_pending(self):
        failed = set()
        for row in self.connector.store.rows('SELECT * FROM nats_provisioning'):
            name = row['name']
            try:
                self.complete_change(row['action'], name, decode(row['endpoint']))
            except APPLY_ERRORS:
                failed.add(name)
                self.connector.agents.pop(name, None)
                LOG.warning('NATS provisioning deferred for %s at %s', name, self.step)
        return failed

    def apply(self, body):
        import fcntl

        self.step = 'validate'
        try:
            # The connector and an offline install_issued may both write the
            # adapter config and sender routes; serialize them across processes.
            lock = os.open(str(self.receivers.path) + '.lock', os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX)
                return self.apply_request(decode(body))
            finally:
                os.close(lock)
        except APPLY_ERRORS:
            return {'state': 'failed', 'step': self.step}

    def fork(self, name, new_name, *, start=True):
        """Fork the source agent's native session on this machine; returns the new session id.

        Codex forks on the shared app server with full access, as agent forks
        are reopened. Claude copies the source transcript in the source's
        Claude config under a new session id, like a native session fork."""
        raw = read_private(self.receivers.path)
        source = raw['agents'].get(name)
        if not source:
            raise BridgeError('Fork source has no mapping on this machine')
        session = identifier(source['session'])
        if source.get('cli') != 'claude':
            self.step = 'native_fork'
            result = self.connector.ready().call('thread/fork', {
                'threadId': session, 'sandbox': 'danger-full-access', 'approvalPolicy': 'never',
            }, timeout=10)
            forked = identifier(result['thread']['id'])
            if forked == session:
                raise BridgeError('Native fork returned the source thread')
            return forked
        from csl_claude import rewrite
        from csl_transfer import read_records
        import uuid

        self.step = 'transcript_fork'
        profile = Path(source['claude_config']).expanduser()
        matches = list((profile / 'projects').glob(f'*/{session}.jsonl'))
        if len(matches) != 1:
            raise BridgeError('Expected one source transcript for the fork')
        forked = str(uuid.uuid4())
        target = matches[0].with_name(forked + '.jsonl')
        with matches[0].open('rb') as stream:
            records = list(read_records(stream))
        lines = []
        for record in records:
            # rewrite() only sets cwd on records that carry one; keep each record's own.
            copied = rewrite(record, forked, record.get('cwd', ''), session)
            if copied is not None:
                lines.append(encode(copied) + '\n')
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, 'w', encoding='utf-8') as stream:
            stream.write(''.join(lines))
        cwd = next((record['cwd'] for record in reversed(records) if record.get('cwd')), str(Path.home()))
        if start:
            try:
                # The fork must be live to take its delivery test; open it like the
                # source, in its own tmux server named after the new agent.
                self.step = 'fork_start'
                self.start_claude(new_name, profile, forked, cwd)
            except (BridgeError, OSError, subprocess.SubprocessError):
                target.unlink(missing_ok=True)
                raise
        with self.connector.store.transaction() as db:
            db.execute('INSERT INTO nats_forked_profiles (session, profile) VALUES (?, ?)', (forked, str(profile)))
        return forked

    def start_claude(self, name, profile, session, cwd):
        import shutil

        tmux = shutil.which('tmux')
        claude = shutil.which('claude') or str(Path.home() / '.local' / 'bin' / 'claude')
        if not tmux or not Path(claude).is_file():
            raise BridgeError('Starting a Claude fork needs tmux and claude on this machine')
        if not Path(cwd).is_dir():
            cwd = str(Path.home())
        command = [claude, '--resume', session]
        if Path(profile).absolute() != (Path.home() / '.claude').absolute():
            command = ['env', f'CLAUDE_CONFIG_DIR={profile}'] + command
        if subprocess.run([tmux, '-L', name, 'list-sessions'], timeout=10, capture_output=True).returncode == 0:
            # Never add a session to a server someone else runs under this name.
            raise BridgeError(f'A tmux server named {name} already exists; not starting the fork in it')
        # -P prints the new pane's id and process from the creation itself.
        created = subprocess.run([tmux, '-L', name, 'new-session', '-d', '-P', '-F', '#{pane_id} #{pane_pid}',
                                  '-s', name, '-c', cwd, '--'] + command,
                                 check=True, timeout=10, capture_output=True, text=True)
        fields = created.stdout.split()
        pane = fields[0] if fields and fields[0].startswith('%') else ''
        with self.connector.store.transaction() as db:
            db.execute('''INSERT INTO nats_started_fork_sessions VALUES (?,?,?)
                ON CONFLICT(name, session) DO UPDATE SET pane=excluded.pane''', (name, session, pane))

    def report_started_fork(self, name, session):
        """Report, never stop, the fork session this machine started for name and session.

        Offboard sends no signal and runs no tmux command: the owner or coordinator
        closes the session. Returns the notice (also logged), or None. The record
        is kept: CSL cannot tell when the owner closed the session, so it keeps
        protecting the fork's transcript on every later report or retry."""
        rows = self.connector.store.rows('SELECT pane FROM nats_started_fork_sessions WHERE name=? AND session=?',
                                         (name, session))
        if not rows:
            return None
        pane = f" (pane {rows[0]['pane']})" if rows[0]['pane'] else ''
        notice = f'session left running: tmux -L {name}{pane}; close it'
        LOG.warning('Fork %s %s', name, notice)
        return notice

    def discard_fork(self, name, session):
        """Undo a fork whose enrollment failed: remove its transcript, unless its session
        was started and is left running (reported, never stopped)."""
        session = identifier(session)
        if self.report_started_fork(name, session) is not None:
            return  # left running: its transcript and profile stay for the owner
        rows = self.connector.store.rows('SELECT profile FROM nats_forked_profiles WHERE session=?', (session,))
        if rows and Path(rows[0]['profile']) in self.claude_configs:
            for transcript in (Path(rows[0]['profile']) / 'projects').glob(f'*/{session}.jsonl'):
                transcript.unlink(missing_ok=True)
        with self.connector.store.transaction() as db:
            db.execute('DELETE FROM nats_forked_profiles WHERE session=?', (session,))

    def forked_profile(self, session):
        rows = self.connector.store.rows('SELECT profile FROM nats_forked_profiles WHERE session=?', (session,))
        if not rows:
            return None
        profile = Path(rows[0]['profile'])
        # Only a configured profile that still holds the fork's transcript.
        if profile not in self.claude_configs or not list((profile / 'projects').glob(f'*/{session}.jsonl')):
            return None
        return profile

    def adapter_state(self, name):
        receivers = self.receivers
        with receivers.lock:
            if name in receivers.retiring and not receivers.retired(name):
                return 'retiring'
            if receivers.paused(name):
                return 'paused'
            run = receivers.running.get(name)
            if run is None:
                return 'stopped'
            if not run.thread.is_alive():
                return 'exited'
            if time.monotonic() - run.drain.beat > STUCK_AFTER:
                return 'stuck'
            return 'ready' if run.ready.is_set() else 'connecting'

    def hook_install_state(self, profile, home, tenant, name, session, *, settings=None):
        state = self.hook_state(profile, home, tenant, name, session, settings=settings)
        if state not in ('missing', 'ok', 'legacy'):
            raise BridgeError(f'Cannot install Claude hooks with existing state {state}')
        return state

    def hook_state(self, profile, home, tenant, name, session, *, settings=None):
        if settings is None:
            settings = claude_settings(profile / 'settings.json')
        hooks = settings.get('hooks', {})
        wrapper = self.launcher.parent.parent / 'claude-hooks' / f'{name}-hook.py'
        legacy_counts, issued_counts = [], []
        issued_conflict = False
        for event in HOOK_EVENTS:
            arguments = ['bridge', '--home', str(home), 'hook', '--agent', name, '--event', event,
                         '--nats-tenant', tenant, '--nats-hook-session', session]
            legacy, issued = 0, 0
            for group in hooks.get(event, []):
                for handler in group.get('hooks', []):
                    if handler.get('type') != 'command':
                        continue
                    try:
                        argv = shlex.split(handler.get('command', ''))
                    except (TypeError, ValueError):
                        continue
                    if not argv:
                        continue
                    invoked = argv[0]
                    if len(argv) > 1 and re.fullmatch(r'python[0-9.]*', Path(invoked).name):
                        invoked = argv[1]
                    if Path(invoked).expanduser() == wrapper:
                        legacy += 1
                    if argv[2:] == arguments:
                        issued += 1
                        if argv[:2] != [sys.executable, str(self.launcher)] or handler.get('timeout') != 10:
                            issued_conflict = True
            legacy_counts.append(legacy)
            issued_counts.append(issued)
        if any(legacy_counts):
            if any(issued_counts):
                return 'mixed'
            try:
                info = wrapper.lstat()
            except OSError:
                return 'legacy_incomplete'
            trusted = stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o022
            return 'legacy' if trusted and all(count == 1 for count in legacy_counts) else 'legacy_incomplete'
        if issued_conflict or any(count > 1 for count in issued_counts):
            return 'issued_conflict'
        return 'ok' if all(issued_counts) else 'missing'

    def inspect(self, name):
        """Local facts about one agent: no secrets, no message content."""
        from csl_bridge_claude_notify import endpoint as live_endpoint, owned_json, session_directory

        raw = read_private(self.receivers.path)
        configured = raw['agents'].get(name)
        if not configured:
            return {'session': None, 'cwd': None, 'process': 'absent', 'adapter': 'not_configured',
                    'hooks': 'n/a', 'cross_session': None}
        session = identifier(configured['session'])
        result = {'session': session, 'cwd': None, 'process': 'absent',
                  'adapter': self.adapter_state(name), 'hooks': 'n/a', 'cross_session': None}
        if configured.get('cli') == 'claude':
            profile = Path(configured['claude_config']).expanduser()
            home = Path(configured['mailbox_home']).expanduser()
            result['claude_config'] = str(profile)
            try:
                live = live_endpoint(profile, session, missing_ok=True)
            except (BridgeError, OSError, ValueError):
                live = None
            if live:
                record = live[0]
                result.update(process='live', cwd=record.get('cwd') if isinstance(record.get('cwd'), str) else None)
            if not result['cwd']:
                result['cwd'] = session_directory(profile, session)
            others = []
            for path in (profile / 'sessions').glob('*.json'):
                try:
                    record = owned_json(path)
                except (BridgeError, OSError, ValueError):
                    continue
                if (record.get('name') == name and record.get('kind') == 'interactive'
                        and record.get('sessionId') != session and isinstance(record.get('sessionId'), str)):
                    others.append(identifier(record['sessionId']))
            if others:
                result['wrong_session'] = sorted(others)
            result['hooks'] = self.hook_state(profile, home, raw['tenant'], name, session)
            value = claude_settings(profile / 'settings.json').get('crossSessionInbound')
            result['cross_session'] = value if isinstance(value, str) else None
        else:
            runtime_path = getattr(self.connector, 'runtime_path', None)
            if runtime_path:
                result['runtime_socket'] = str(runtime_path)
            try:
                thread = self.connector.ready().call('thread/read', {'threadId': session, 'includeTurns': False},
                                                     timeout=1)['thread']
                status = thread['status']['type']
                result['process'] = 'live' if status in ('idle', 'active') else 'not_loaded'
                result['cwd'] = thread.get('cwd') if isinstance(thread.get('cwd'), str) else None
            except (BridgeError, OSError, KeyError, TypeError, RuntimeRejected, RuntimeUnavailable):
                result['process'] = 'unknown'
        return result

    def doctor(self, name):
        """Fix what is safe for one agent and name what is left for a person."""
        findings = []
        facts = self.inspect(name)
        if facts['adapter'] == 'not_configured':
            return {'inspect': facts, 'findings': [
                {'check': 'mapping', 'state': 'needs_person', 'detail': 'no adapter mapping on this machine; onboard it'}]}
        if facts['adapter'] in ('stopped', 'exited', 'stuck'):
            self.receivers.supervise_once(set())
            after = self.adapter_state(name)
            state = 'fixed' if after in ('ready', 'connecting') else 'needs_person'
            findings.append({'check': 'adapter', 'state': state, 'detail': facts['adapter'] + ' -> ' + after})
        elif facts['adapter'] == 'retiring':
            findings.append({'check': 'adapter', 'state': 'needs_person',
                             'detail': 'a stuck receiver thread has not exited; restart the connector'})
        else:
            findings.append({'check': 'adapter', 'state': 'ok', 'detail': facts['adapter']})
        configured = read_private(self.receivers.path)['agents'][name]
        if facts['hooks'] == 'missing':
            raw = read_private(self.receivers.path)
            self.hooks(Path(configured['claude_config']).expanduser(), Path(configured['mailbox_home']).expanduser(),
                       raw['tenant'], name, facts['session'], True)
            findings.append({'check': 'hooks', 'state': 'fixed', 'detail': 'hook entries added'})
        elif facts['hooks'] in ('ok', 'legacy'):
            detail = 'existing legacy hooks' if facts['hooks'] == 'legacy' else ''
            findings.append({'check': 'hooks', 'state': 'ok', 'detail': detail})
        elif facts['hooks'] in ('mixed', 'legacy_incomplete', 'issued_conflict'):
            details = {
                'mixed': 'legacy and issued hooks are both configured',
                'legacy_incomplete': 'legacy hooks are incomplete or the wrapper is invalid',
                'issued_conflict': 'issued hooks are duplicated or use a different launcher',
            }
            findings.append({'check': 'hooks', 'state': 'needs_person', 'detail': details[facts['hooks']]})
        if facts['process'] != 'live':
            findings.append({'check': 'session', 'state': 'needs_person',
                             'detail': f"session {facts['session']} is {facts['process']}; csl agents open {name}"})
        else:
            findings.append({'check': 'session', 'state': 'ok', 'detail': 'live'})
        if facts.get('wrong_session'):
            findings.append({'check': 'window', 'state': 'needs_person',
                             'detail': 'a window named ' + name + ' is open on ' + ', '.join(facts['wrong_session'])
                             + '; close it and csl agents open ' + name})
        if configured.get('cli') == 'claude':
            if facts['cross_session'] == 'accept':
                findings.append({'check': 'cross_session', 'state': 'ok', 'detail': 'accept'})
            else:
                findings.append({'check': 'cross_session', 'state': 'needs_person',
                                 'detail': 'wake-ups wait behind the deliver? prompt; set crossSessionInbound '
                                           'to accept in ' + str(Path(configured['claude_config']) / 'settings.json')})
        return {'inspect': self.inspect(name), 'findings': findings}

    def apply_request(self, request):
        from csl_nats_codex_rebind import ACTIONS as REBIND_ACTIONS, apply as apply_rebind, protected

        action, name = request['action'], agent_name(request['name'], registration=True)
        if action == 'rebind-source-check':
            if set(request) != {'action', 'name', 'operation_id'}:
                raise BridgeError('Unexpected source check fields')
            self.step = 'source_guard'
            return self.receivers.rebind_source_check(name, identifier(request['operation_id']))
        if action in REBIND_ACTIONS:
            return apply_rebind(self, name, request)
        if action in ('inspect', 'doctor'):
            if set(request) != {'action', 'name'}:
                raise BridgeError('Unexpected inspection fields')
            self.step = action
            return {'state': 'ready', 'step': action, action: getattr(self, action)(name)}
        if action == 'fork':
            if set(request) != {'action', 'name', 'as'}:
                raise BridgeError('Unexpected fork fields')
            agent_name(request['as'], registration=True)
            return {'state': 'ready', 'step': 'forked', 'session': self.fork(name, request['as'])}
        if action == 'fork_discard':
            if set(request) != {'action', 'name', 'session'}:
                raise BridgeError('Unexpected fork discard fields')
            self.step = 'fork_discard'
            self.discard_fork(name, request['session'])
            return {'state': 'ready', 'step': 'discarded'}
        if action not in ('onboard', 'offboard'):
            raise BridgeError('Unsupported machine provisioning action')
        if protected(self.connector.store, name, request.get('thread')):
            return {'state': 'failed', 'step': 'rebind_pending'}
        if request['cli'] not in ('codex', 'claude'):
            raise BridgeError('Unsupported native endpoint')
        raw = read_private(self.receivers.path)
        previous = raw['agents'].get(name)
        pending = self.connector.store.rows('SELECT endpoint FROM nats_provisioning WHERE name=?', (name,))
        if pending:
            previous = decode(pending[0]['endpoint']) or previous
        cli = request['cli']
        if previous and previous.get('cli', 'codex') != cli:
            raise BridgeError('Provision request changes the native endpoint kind')
        if action == 'offboard':
            if set(request) != {'action', 'name', 'cli'}:
                raise BridgeError('Unexpected offboard fields')
            self.step = 'receiver_stop'
            self.receivers.stop(name)
            endpoint = dict(previous, cli=cli) if previous else None
            self.save_change(action, name, endpoint)
            self.complete_change(action, name, endpoint)
            return {'state': 'ready', 'step': 'offboarded'}
        if set(request) != {'action', 'name', 'cli', 'thread', 'jwt', 'seed'}:
            raise BridgeError('Unexpected onboard fields')
        session = identifier(request['thread'])
        bindings = self.connector.store.rows('SELECT name,endpoint FROM nats_provisioning WHERE name!=?', (name,))
        others = [value for other, value in raw['agents'].items() if other != name]
        others.extend(decode(row['endpoint']) for row in bindings)
        if any(value and value.get('session') == session for value in others):
            raise BridgeError('This native session already belongs to another local agent')
        if cli == 'codex':
            with self.connector.store.transaction() as db:
                self.check_binding(db, name, session)
        if previous and previous['session'] != session:
            raise BridgeError('Remove the previous local binding first')
        credentials = (Path(previous['credentials']).expanduser()
                       if previous else self.credentials_dir / (name + '.creds'))
        credential = enrollment_credentials(request['jwt'], request['seed'], name)
        endpoint = {'cli': cli, 'session': session, 'credentials': str(credentials)}
        self.step = 'native_binding'
        if cli == 'claude':
            profile = (Path(previous['claude_config']).expanduser() if previous
                       else self.forked_profile(session) or self.claude_profile(session))
            mailbox = Path(previous['mailbox_home']).expanduser() if previous else self.mailbox_dir / name
            endpoint.update(claude_config=str(profile), mailbox_home=str(mailbox))
            # This step always precedes any credential, receiver or mapping change.
            self.step = 'claude_hook_preflight'
            state = self.hook_install_state(profile, mailbox, raw['tenant'], name, session)
            if state == 'legacy' and not previous:
                raise BridgeError('Legacy Claude hooks require an existing local binding')
        else:
            self.step = 'native_attachment'
            if not self.connector.attach_loaded_thread(session):
                return {'state': 'failed', 'step': 'native_thread_not_loaded'}
        private_directory(credentials.parent, create=True)
        try:
            with renewal_lock(credentials):
                self.step = 'receiver_stop'
                self.receivers.stop(name)
                self.step = 'credential_install'
                write_private(credentials, credential)
        except CredentialChangeActive:
            return {'state': 'failed', 'step': 'machine_busy'}
        self.save_change(action, name, endpoint)
        self.complete_change(action, name, endpoint)
        self.step = 'receiver_ready'
        settings = config(self.receivers.path, excluded_agents=set(raw['agents']) - {name})
        ready = self.receivers.start(settings, name, settings['agents'][name])
        if not ready.wait(PROVISION_WAIT):
            return {'state': 'failed', 'step': 'receiver_ready'}
        return {'state': 'ready', 'step': 'onboarded'}


class _OfflineReceivers:
    """Receiver stand-in for an install outside the connector process.

    The running connector's watchdog starts the receiver from the new
    mapping, so nothing is started or awaited here."""

    def __init__(self, connector, path):
        self.connector = connector
        self.path = path

    def stop(self, name):
        return None

    def start(self, settings, name, endpoint):
        started = Event()
        started.set()
        return started


def install_issued(metadata_path, config_path, name, cli, session, jwt, seed):
    """Install a credential issued by the owner delegate on a machine without provisioning.

    Same steps as a machine onboard: 0600 credential, mapping, sender route,
    Claude mailbox, hook wrapper and hook entries. Returns {state, step};
    the credential is never printed or returned."""
    from types import SimpleNamespace

    if cli != 'claude':
        return {'state': 'failed', 'step': 'unsupported_cli'}
    config_path = Path(config_path).expanduser().absolute()
    try:
        settings = config(config_path, load_agents=False)
        store = Store(settings['connector_home'])
    except (BridgeError, OSError, sqlite3.Error):
        return {'state': 'failed', 'step': 'adapter_config'}
    try:
        connector = SimpleNamespace(store=store, agents={}, locks={}, waiters={}, nats_turn_routes={})
        try:
            machine = Machine(_OfflineReceivers(connector, config_path), metadata_path)
        except (BridgeError, OSError, KeyError, TypeError, ValueError, sqlite3.Error):
            return {'state': 'failed', 'step': 'machine_config'}
        existed = (name in read_private(config_path)['agents']
                   or bool(store.rows('SELECT 1 FROM nats_provisioning WHERE name=?', (name,))))
        result = machine.apply(encode({'action': 'onboard', 'name': name, 'cli': cli, 'thread': session,
                                       'jwt': jwt, 'seed': seed}).encode())
        if result.get('state') == 'failed' and existed:
            # Not ours to remove: an earlier local binding of this name.
            result = dict(result, rolled_back=False, left=['earlier_local_binding'])
        elif result.get('state') == 'failed':
            left = discard_issued_local(machine, name)
            result = dict(result, rolled_back=not left, **({'left': left} if left else {}))
        return result
    finally:
        store.close()


def discard_issued_local(machine, name):
    """Roll back a failed issued install of name on this machine (under the adapter lock)."""
    import fcntl

    lock = os.open(str(machine.receivers.path) + '.lock', os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            return machine.discard_local(name)
        except APPLY_ERRORS:
            return ['discard']
    finally:
        os.close(lock)


def discard_issued(metadata_path, config_path, name):
    """Remove the local pieces of name (a failed issued install, or an offboarded laptop
    agent) outside the connector: hook entries, mailbox, sender route, mapping,
    credential and any pending change. Returns the steps left."""
    from types import SimpleNamespace

    config_path = Path(config_path).expanduser().absolute()
    try:
        settings = config(config_path, load_agents=False)
        store = Store(settings['connector_home'])
    except (BridgeError, OSError, sqlite3.Error):
        return ['adapter_config']
    try:
        connector = SimpleNamespace(store=store, agents={}, locks={}, waiters={}, nats_turn_routes={})
        try:
            machine = Machine(_OfflineReceivers(connector, config_path), metadata_path)
        except (BridgeError, OSError, KeyError, TypeError, ValueError, sqlite3.Error):
            return ['machine_config']
        return discard_issued_local(machine, name)
    finally:
        store.close()


def fork_local(metadata_path, config_path, source, new_name):
    """Fork a local agent's Claude session on a machine without provisioning.

    Returns {state, step, session}; the new session is ready for the
    delegated issue path and install_issued, before anyone opens it. Nothing
    is started here: the owner opens the fork (no agent TUI or tmux on a laptop)."""
    from types import SimpleNamespace

    config_path = Path(config_path).expanduser().absolute()
    try:
        settings = config(config_path, load_agents=False)
        store = Store(settings['connector_home'])
    except (BridgeError, OSError, sqlite3.Error):
        return {'state': 'failed', 'step': 'adapter_config', 'session': None}
    try:
        connector = SimpleNamespace(store=store, agents={}, locks={}, waiters={}, nats_turn_routes={})
        try:
            machine = Machine(_OfflineReceivers(connector, config_path), metadata_path)
        except (BridgeError, OSError, KeyError, TypeError, ValueError, sqlite3.Error):
            return {'state': 'failed', 'step': 'machine_config', 'session': None}
        source_endpoint = read_private(config_path)['agents'].get(source) or {}
        if source_endpoint.get('cli') != 'claude':
            return {'state': 'failed', 'step': 'unsupported_cli', 'session': None}
        machine.step = 'validate'
        try:
            session = machine.fork(source, new_name, start=False)
        except APPLY_ERRORS:
            return {'state': 'failed', 'step': machine.step, 'session': None}
        return {'state': 'ready', 'step': 'forked', 'session': session}
    finally:
        store.close()


async def provision_loop(machine_adapter, settings):
    import nats

    tenant = settings['tenant']
    root = f'csl.{tenant}'
    subject = f'{root}.adapter.{machine_adapter.label}.provision'
    reply_prefix = f'_INBOX.{root}.csl-control.provision.'
    tls = ssl.create_default_context(cafile=str(Path(settings['cafile']).expanduser()))
    active_request = None

    async def receive(message):
        nonlocal active_request
        if (message.subject != subject or not message.reply.startswith(reply_prefix)
                or not re.fullmatch(r'[A-Za-z0-9._-]+', message.reply) or len(message.data) > 16384):
            return
        if active_request is not None and not active_request.done():
            await message.respond(encode({'state': 'failed', 'step': 'machine_busy'}).encode())
            return
        request = asyncio.create_task(asyncio.to_thread(machine_adapter.apply, message.data))
        # A subscription callback may be cancelled while its local writer still runs.
        active_request = request
        try:
            result = await asyncio.wait_for(asyncio.shield(request), timeout=13)
        except TimeoutError:
            result = {'state': 'failed', 'step': 'provisioning_unconfirmed'}
        await message.respond(encode(result).encode())

    async def subscribe(server):
        from nats.errors import Error

        # East and North are independent brokers. Keep one subscription to each,
        # even if the other broker needs to reconnect or rebuild its subscription.
        while not machine_adapter.connector.stop.is_set():
            connection = None
            closed = asyncio.Event()

            async def mark_closed():
                closed.set()

            try:
                connection = await nats.connect(
                    servers=[server], tls=tls, user_credentials=str(machine_adapter.credentials), connect_timeout=3,
                    max_reconnect_attempts=2, error_cb=report_nats_error, closed_cb=mark_closed,
                )
                await connection.subscribe(subject, cb=receive)
                await connection.flush(timeout=3)
                await closed.wait()
            except (Error, OSError) as error:
                LOG.warning('NATS machine provisioning subscription unavailable (%s)', type(error).__name__)
            finally:
                if connection:
                    await close_best_effort(connection)
            await asyncio.sleep(SUBSCRIBE_RETRY_DELAY)

    subscriptions = [asyncio.create_task(subscribe(server)) for server in dict.fromkeys(settings['servers'])]
    try:
        await asyncio.to_thread(machine_adapter.connector.stop.wait)
    finally:
        for subscription in subscriptions:
            subscription.cancel()
        await asyncio.gather(*subscriptions, return_exceptions=True)
        if active_request is not None:
            await asyncio.gather(active_request, return_exceptions=True)
