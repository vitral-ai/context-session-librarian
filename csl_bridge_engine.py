"""Session-scoped coordination around existing Codex threads; no session cloning."""
import fcntl
import logging
import os
import queue
import socketserver
import sqlite3
import threading
import time
import uuid

from csl_bridge_rpc import Runtime, RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import (BridgeError, MAX_WIRE, NOTICE, SESSION_OPS, Store, contains_findings, decode, encode,
                              compact_message, frame_message, identifier, name, private_directory, validate)
from csl_bridge_transport import HelperProcesses, exchange


def event_id(value):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, value))


EVENT_FIELDS = {'id', 'task_id', 'source', 'target', 'kind', 'text', 'turn_id', 'status'}


def validate_event(event):
    if not isinstance(event, dict) or set(event) - {'session'} != EVENT_FIELDS:
        raise BridgeError('Invalid event fields')
    for key in ('id', 'task_id', 'turn_id') + (('session',) if 'session' in event else ()):
        identifier(event[key])
    name(event['source']); name(event['target'])
    if event['kind'] not in ('progress', 'final') or event['status'] not in ('progress', 'completed', 'interrupted', 'failed'):
        raise BridgeError('Invalid event state')
    if (event['kind'] == 'progress') != (event['status'] == 'progress'):
        raise BridgeError('Invalid event kind/status correlation')
    if not isinstance(event['text'], str) or len(event['text']) > 12000:
        raise BridgeError('Invalid event text')


def confirm_event_turn(request, state, receipt, event):
    """Independent original acceptance; False is deferred, BridgeError is conflict."""
    if (request.get('id') != event['task_id'] or
            request.get('op') not in ('followup', 'send_message') or
            request.get('target') != event['source'] or request.get('source') != event['target']):
        raise BridgeError('Event actor does not match delegated task')
    receipt = receipt or {}
    if receipt.get('request_id', event['task_id']) != event['task_id']:
        raise BridgeError('Receipt request does not match delegated task')
    if state == 'rejected' or receipt.get('state') == 'rejected':
        raise BridgeError('Delegated task was rejected')
    if receipt.get('turn_id') and receipt['turn_id'] != event['turn_id']:
        raise BridgeError('Event turn does not match delegated task')
    if state != 'delivered' or receipt.get('state', 'delivered') != 'delivered' or not receipt.get('turn_id'):
        return False
    return True


def completion_proposal(thread, turn_id, status, answer):
    from csl_bridge_event_history import publication_text
    try:
        identifier(thread); identifier(turn_id)
        if status not in ('completed', 'failed', 'interrupted') or not isinstance(answer, str) or len(answer) > 12000:
            return None
        return {'thread': thread, 'turn': turn_id, 'status': status, 'text': publication_text(answer)}
    except BridgeError:
        return None


def publish_proposal(history, task_id, proposal):
    from csl_bridge_event_history import PublicationConflict, PublicationDeferred
    if proposal is None:
        history.hold_publication(task_id, 'conflict', 'Malformed Native completion proposal')
        return
    try:
        result = history.publish_final(task_id, proposal['thread'], proposal['status'], proposal['text'], expected_turn=proposal['turn'])
        if result['state'] == 'conflict':
            history.hold_publication(task_id, 'conflict', 'Final narrative/status changed')
    except PublicationConflict as error:
        history.hold_publication(task_id, 'conflict', str(error))
    except PublicationDeferred as error:
        history.hold_publication(task_id, 'deferred', str(error), proposal)


def publish_task_completion(store, agent, thread, turn_id, status, answer):
    """One task's refusal never becomes another task's publication decision."""
    from csl_bridge_event_history import EventHistory
    history = EventHistory(store)  # Home/schema failures remain home scoped.
    identifier(turn_id)  # A missing turn must not broaden the task selector.
    proposal = completion_proposal(thread, turn_id, status, answer)
    for task in history.publication_tasks(agent, turn_id):
        publish_proposal(history, task['id'], proposal)


def retry_publications(store):
    """Paced by existing loops; at most 32 cached proposals, no Native reads."""
    from csl_bridge_event_history import EventHistory
    history = EventHistory(store)
    for row in history.publication_retries():
        try:
            value = decode(row['proposal'])
            proposal = (completion_proposal(value['thread'], value['turn'], value['status'], value['text'])
                        if isinstance(value, dict) and set(value) == {'thread', 'turn', 'status', 'text'} else None)
        except (BridgeError, TypeError, KeyError):
            proposal = None
        publish_proposal(history, row['task'], proposal)


def claim_connector(home, stop=None):
    path = private_directory(home) / 'connector.lock'
    lock = os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), 'a')
    try:
        while stop is None or not stop.is_set():
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return lock
            except BlockingIOError:
                if stop is None:
                    raise BridgeError('A connector already owns this bridge home') from None
                stop.wait(.1)
    except BaseException:
        lock.close()
        raise
    lock.close()
    return None


class Connector:
    def __init__(self, home, runtime_factory=Runtime, *, owner_lock=None, stop=None):
        self.owner_lock = owner_lock if owner_lock is not None else claim_connector(home)
        try:
            self._initialize(home, runtime_factory, stop)
        except BaseException:
            if hasattr(self, 'store'):
                self.store.close()
            self.owner_lock.close()
            raise

    def _initialize(self, home, runtime_factory, stop):
        self.store = Store(home)
        from csl_bridge_event_delivery import EventDelivery
        self.events = EventDelivery(self.store)
        self._mailbox = None  # legacy homes do not acquire a mailbox schema on join
        self.identity = self.store.setting('identity')
        self.runtime_path = self.store.setting('runtime_socket')
        self.client_only = self.runtime_path is None
        self.malformed_peers = set()
        self.agents, self.peers = self.store.agents(), self.configured_peers()
        self.factory = runtime_factory
        self.runtime = None
        self.nats_receivers = None
        self.attached_threads = None
        self.native_attachment_lock = threading.Lock()
        self.stop = stop if stop is not None else threading.Event()
        self.changed = threading.Condition()
        self.locks = {agent: threading.RLock() for agent in self.agents}
        self.waiters = {agent: 0 for agent in self.agents}
        self.turns, self.answers = {}, {}
        self.nats_turn_routes = {}
        self.nats_causal_turns = {}
        self.threads = []
        self.helpers = HelperProcesses()
        self.server = None
        self.light_lock = threading.Lock()
        self.watched_peers = set()
        self.light_peers = {p for p, c in self.peers.items() if c.get('transport') == 'light'}
        # A crash while invoking is an uncertain operation, never an invitation to replay.
        with self.store.transaction() as db:
            db.execute("UPDATE operations SET state='uncertain' WHERE state='invoking'")

    @property
    def mailbox(self):
        with self.store.lock:
            if self._mailbox is None:
                from csl_bridge_mailbox import Mailbox
                self._mailbox = Mailbox(self)
            return self._mailbox

    def spawn(self, function, *args):
        thread = threading.Thread(target=function, args=args, daemon=True)
        self.threads.append(thread)
        thread.start()
        return thread

    def start(self):
        from csl_agents import config, hub_config_path, loop
        if (hub_path := hub_config_path()) and hub_path.exists():
            settings = config(hub_path)
            from pathlib import Path
            if Path(settings['connector_home']).expanduser() == self.store.home:
                self.spawn(loop, self)
        import os
        nats_config = os.environ.get('CSL_NATS_CONFIG')
        if nats_config:
            from csl_nats import start as start_nats
            start_nats(self, nats_config)
        if not self.client_only:
            self.spawn(self.runtime_loop)
        for peer in list(self.peers):
            ops = self.peers[peer].get('allow_ops', [])
            mail_only = 'mail' in ops and 'watch' not in ops
            if self.peers[peer]['transport'] not in ('receive-only', 'light') and not mail_only:
                self.watched_peers.add(peer)
                self.spawn(self.peer_loop, peer)
        self.spawn(self.mail_loop)
        connector = self
        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                self.connection.settimeout(25)
                try:
                    raw = self.rfile.readline(MAX_WIRE + 1)
                    if not raw.endswith(b'\n'):
                        raise BridgeError('Incomplete bridge request')
                    request = decode(raw)
                    data = connector.local(request)
                    output = {'ok': True, 'data': data}
                except sqlite3.Error:
                    mail = request.get('local_op', '').startswith('mail_') or request.get('request', {}).get('op') == 'mail'
                    output = ({'ok': True, 'data': {'state': 'uncertain', 'reason': 'mailbox_storage_unavailable',
                               'request_id': request.get('id', request.get('request', {}).get('id'))}}
                              if mail else {'ok': False, 'data': {'error': 'Bridge rejected request; inspect receipt/state'}})
                except (BridgeError, RuntimeUnavailable, RuntimeRejected, sqlite3.Error, OSError, ValueError, KeyError, TypeError):
                    output = {'ok': False, 'data': {'error': 'Bridge rejected request; inspect receipt/state'}}
                try:
                    self.wfile.write((encode(output) + '\n').encode())
                except OSError:
                    pass
        class Server(socketserver.ThreadingUnixStreamServer):
            daemon_threads = True
        path = self.store.home / 'connector.sock'
        if path.exists() or path.is_symlink():
            # Only an owned socket left by our prior process may be replaced.
            import os, stat
            info = path.lstat()
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
                raise BridgeError('Refusing non-socket connector endpoint')
            path.unlink()
        self.server = Server(str(path), Handler)
        import os
        os.chmod(path, 0o600)
        self.spawn(self.server.serve_forever)

    def ready(self):
        if self.runtime is None or not self.runtime.connected:
            raise RuntimeUnavailable('Existing runtime unavailable')
        return self.runtime

    def current(self, agent):
        if self.client_only:
            return {'agent': agent, 'thread_id': self.agents[agent], 'status': 'tool-client',
                    'turn_id': None, 'active_flags': [], 'last_task': None,
                    'delivery': 'wait tool result only; no runtime attach or async injection'}
        runtime = self.ready()
        thread = self.agents[agent]
        if self.attached_threads is not None and thread not in self.attached_threads:
            state = {'type': 'agent_not_loaded'}
        else:
            state = runtime.call('thread/read', {'threadId': thread})['thread']['status']
            if state['type'] == 'notLoaded':
                state = {'type': 'agent_not_loaded'}
        turn = None
        if state['type'] == 'active':
            turn = self.turns.get(thread)
            if turn is None:
                turns = runtime.call('thread/turns/list', {'threadId': thread, 'limit': 1, 'itemsView': 'notLoaded',
                                                        'sortDirection': 'desc'})['data']
                turn = next((t['id'] for t in turns if t['status'] == 'inProgress'), None)
            if turn is None:
                raise RuntimeUnavailable('Active turn identity not yet observable')
        last = self.store.rows('SELECT id,status,turn FROM tasks WHERE target=? ORDER BY rowid DESC LIMIT 1', (agent,))
        return {'agent': agent, 'thread_id': thread, 'status': state['type'],
                'active_flags': state.get('activeFlags', []), 'turn_id': turn,
                'last_task': last[0] if last else None}

    def refresh_loaded(self, runtime):
        """Resume only threads observed loaded, within the existing runtime loop."""
        with self.native_attachment_lock:
            return self._refresh_loaded(runtime)

    def _refresh_loaded(self, runtime):
        loaded, cursor = set(), None
        while True:
            page = runtime.call('thread/loaded/list', {'cursor': cursor, 'limit': 100})
            loaded.update(page['data'])
            cursor = page.get('nextCursor')
            if not cursor:
                break
        previous = self.attached_threads or set()
        attached = previous & loaded
        for thread in set(list(self.agents.values())) & (loaded - previous):
            try:
                runtime.call('thread/resume', {'threadId': thread, 'excludeTurns': True})
                attached.add(thread)
            except RuntimeRejected:
                # A rejected attachment must not disconnect sibling agents.
                # Codex has no atomic loaded-only resume; see docs/BRIDGE.md.
                continue
        self.attached_threads = attached
        added = attached - previous
        if added:
            with self.changed:
                self.changed.notify_all()
        return added

    def attach_loaded_thread(self, thread):
        """Subscribe the current connector to one existing loaded thread."""
        with self.native_attachment_lock:
            runtime = self.ready()
            observed = runtime.call('thread/read', {'threadId': thread, 'includeTurns': False},
                                    timeout=2)['thread']
            if observed['id'] != thread or observed['status']['type'] not in ('idle', 'active'):
                return False
            resumed = runtime.call('thread/resume', {'threadId': thread, 'excludeTurns': True},
                                   timeout=3)['thread']
            if resumed['id'] != thread or resumed['status']['type'] not in ('idle', 'active'):
                return False
            with self.changed:
                attached = self.attached_threads
                if self.runtime is not runtime or attached is None:
                    return False
                attached.add(thread)
                self.changed.notify_all()
                return self.runtime is runtime and self.attached_threads is attached

    def record_nats_turn(self, agent, thread, state, native_id=None, *, snapshot=False, completion=None):
        key = (agent, thread)
        if key not in self.nats_turn_routes:
            return
        from csl_nats_turns import observe
        try:
            with self.store.transaction() as db:
                tenant = self.nats_turn_routes.get(key)
                if tenant is None:
                    return
                route = (tenant, agent, thread)
                evidence = completion[1] if completion is not None and completion[0] == route else None
                observe(db, route, state, native_id, snapshot=snapshot, completion=evidence)
        except (sqlite3.Error, OSError):
            logging.getLogger(__name__).warning('NATS turn event unavailable for %s', agent)
            return False
        return True

    def nats_turn_completion(self, runtime, agent, thread, turn):
        key = (agent, thread)
        candidate = self.nats_causal_turns.get(key)
        if candidate is None or candidate.runtime is not runtime or candidate.turn_id != turn['id']:
            return None
        del self.nats_causal_turns[key]
        if turn.get('status') != 'completed' or self.nats_turn_routes.get(key) != candidate.tenant:
            return None
        if turn.get('itemsView') != 'full':
            try:
                native = runtime.call('thread/read', {'threadId': thread, 'includeTurns': False}, timeout=2)['thread']
                if native.get('historyMode') != 'paginated':
                    return None
                turns = runtime.call('thread/turns/list', {
                    'threadId': thread, 'limit': 1, 'itemsView': 'full', 'sortDirection': 'desc',
                }, timeout=2)['data']
                if not turns or turns[0]['id'] != turn['id']:
                    return None
                # The list response is authoritative about the loaded item view.
                turn = {**turn, **turns[0]}
            except (RuntimeRejected, RuntimeUnavailable, OSError, KeyError, TypeError):
                return None
        if self.nats_turn_routes.get(key) != candidate.tenant:
            return None
        from csl_nats_turns import codex_completion
        if evidence := codex_completion(turn, candidate.handoff_id, candidate.incoming_id):
            return (candidate.tenant, agent, thread), evidence
        return None

    def invalidate_nats_cause(self, agent, thread, turn_id):
        key = (agent, thread)
        candidate = self.nats_causal_turns.get(key)
        if candidate is not None and candidate.turn_id == turn_id:
            self.nats_causal_turns.pop(key, None)

    def reconcile_nats_turns(self, runtime, observed):
        routes = {route for route in self.nats_turn_routes.copy() if route[1] in self.attached_threads}
        observed.intersection_update(routes)
        for agent, thread in sorted(routes - observed):
            with self.locks[agent]:
                if self.agents.get(agent) != thread:
                    continue
                try:
                    native = runtime.call('thread/read', {'threadId': thread, 'includeTurns': False},
                                          timeout=2)['thread']
                    state = native['status']['type']
                    if state == 'active':
                        native_id = None
                        # Legacy app servers can replay the entire rollout even
                        # for one turn shell. Their live status already proves activity.
                        if native.get('historyMode') == 'paginated':
                            turns = runtime.call('thread/turns/list', {
                                'threadId': thread, 'limit': 1, 'itemsView': 'notLoaded', 'sortDirection': 'desc',
                            }, timeout=2)['data']
                            if not turns or turns[0]['status'] != 'inProgress':
                                continue
                            native_id = turns[0]['id']
                            self.turns[thread] = native_id
                        ok = self.record_nats_turn(agent, thread, 'running', native_id, snapshot=True)
                    elif state == 'idle':
                        ok = self.record_nats_turn(agent, thread, 'idle', snapshot=True)
                    else:
                        continue
                except (RuntimeRejected, RuntimeUnavailable):
                    continue
                if ok:
                    observed.add((agent, thread))

    def runtime_loop(self):
        from csl_bridge_event_state import EventConflict
        while not self.stop.is_set():
            runtime = None
            try:
                runtime = self.factory(self.runtime_path)
                # Rejoin selected existing threads only; no start/fork/override/auth surface.
                self.attached_threads = set()
                self.refresh_loaded(runtime)
                self.nats_causal_turns.clear()
                self.runtime = runtime
                self.turns.clear()
                observed_nats_turns = set()
                self.reconcile_nats_turns(runtime, observed_nats_turns)
                self.reconcile()
                next_loaded_check = time.monotonic() + 2
                while not self.stop.is_set() and runtime.connected:
                    if time.monotonic() >= next_loaded_check:
                        if self.refresh_loaded(runtime):
                            self.reconcile()
                        self.reconcile_nats_turns(runtime, observed_nats_turns)
                        next_loaded_check = time.monotonic() + 2
                    try:
                        msg = runtime.events.get(timeout=.5)
                    except queue.Empty:
                        self.maintain_events()
                        retry_publications(self.store)
                        continue
                    method, params = msg.get('method'), msg.get('params', {})
                    if 'id' in msg:
                        # Local UI handles approvals. A peer is never offered this request.
                        continue
                    thread = params.get('threadId')
                    agent = next((a for a, t in list(self.agents.items()) if t == thread), None)
                    if agent is None:
                        continue
                    with self.locks[agent]:
                        if self.agents.get(agent) != thread:
                            continue
                        if method == 'turn/started':
                            tid = params['turn']['id']
                            self.turns[thread] = tid
                            self.record_nats_turn(agent, thread, 'running', tid)
                            self.flush(agent)
                        elif method == 'item/completed' and params.get('item', {}).get('type') == 'agentMessage':
                            item = params['item']
                            self.answers[(thread, params['turnId'])] = item.get('text', '')[:12000]
                        elif method == 'turn/completed':
                            tid = params['turn']['id']
                            active = self.turns.get(thread)
                            if active == tid:
                                self.turns.pop(thread, None)
                            if active is None or active == tid:
                                completion = self.nats_turn_completion(runtime, agent, thread, params['turn'])
                                self.record_nats_turn(agent, thread, 'idle', tid, completion=completion)
                            else:
                                self.invalidate_nats_cause(agent, thread, tid)
                            self.completed(agent, tid, params['turn']['status'])
            except (BridgeError, EventConflict, RuntimeUnavailable, RuntimeRejected, OSError, KeyError, sqlite3.Error):
                pass
            finally:
                if self.runtime is runtime:
                    self.runtime = None
                    self.attached_threads = None
                if runtime:
                    runtime.close()
            self.stop.wait(1)

    def sends_session(self, peer):
        # Explicit per-peer opt-in, both directions: older receivers reject unknown
        # request/event fields, and a peer's session claim is shown only if enabled.
        return self.peers.get(peer, {}).get('send_session') is True

    def admit(self, peer, request):
        """Raise unless this peer may place text from request['source'] in a conversation.

        The header names the sender by agent and session only, so the source must be
        bound to this peer; otherwise any peer could claim another peer's agent."""
        if request['source'] not in self.peers[peer].get('allow_sources', []):
            raise BridgeError('Source agent not admitted for this peer; configure it with peer-sources/--allow-source')
        if 'session' in request and not self.sends_session(peer):
            raise BridgeError('Sender session not accepted from this peer; enable it with peer-session --enable')

    def frame(self, peer, request):
        session = request.get('session') if self.sends_session(peer) else None
        if peer == 'agent-hub':
            return compact_message(request['source'], request['id'], request['text'], target=request['target'])
        return frame_message(request['source'], request['id'], session, request['text'])

    def invoke(self, peer, request, *, native_text=None):
        agent, request_id = request['target'], request['id']
        state = self.current(agent)
        if state['status'] == 'agent_not_loaded':
            result = {'state': 'pending', 'request_id': request_id,
                      'reason': 'agent_not_loaded', 'activated': False}
            self.store.operation(request_id, 'pending', result)
            return result
        if request['op'] == 'send_message' and state['status'] != 'active':
            return {'state': 'pending', 'request_id': request_id, 'activated': False}
        from csl_bridge_event_state import EventState
        import hashlib
        with self.store.transaction() as db:
            EventState.reserve_id(db, request_id, 'operation', hashlib.sha256(encode(request).encode()).hexdigest(), self.agents[agent])
            db.execute("UPDATE operations SET state='invoking',result=? WHERE id=?", (encode({'state': 'uncertain', 'request_id': request_id}), request_id))
        params = {'threadId': self.agents[agent], 'clientUserMessageId': request_id,
                  'input': [{'type': 'text', 'text': self.frame(peer, request) if native_text is None else native_text}]}
        woken = False
        try:
            if state['status'] == 'active':
                # Even a lost steer response leaves attribution uncertain.
                self.invalidate_nats_cause(agent, params['threadId'], state['turn_id'])
                result = self.ready().call('turn/steer', {**params, 'expectedTurnId': state['turn_id']})
                tid = result['turnId']
            else:
                result = self.ready().call('turn/start', params)
                tid = result['turn']['id']
                woken = True
        except RuntimeRejected:
            # Only a confirmed rejection can safely cross the active->idle race.
            if request['op'] == 'followup' and self.current(agent)['status'] == 'idle':
                try:
                    tid = self.ready().call('turn/start', params)['turn']['id']
                    woken = True
                except (RuntimeRejected, RuntimeUnavailable):
                    receipt = {'state': 'uncertain', 'request_id': request_id}
                    self.store.operation(request_id, 'uncertain', receipt)
                    return receipt
            else:
                receipt = {'state': 'pending', 'request_id': request_id, 'activated': False}
                self.store.operation(request_id, 'pending', receipt)
                return receipt
        except RuntimeUnavailable:
            result = {'state': 'uncertain', 'request_id': request_id}
            self.store.operation(request_id, 'uncertain', result)
            return result
        self.turns[self.agents[agent]] = tid
        receipt = {'state': 'delivered', 'request_id': request_id, 'turn_id': tid, 'thread_id': self.agents[agent]}
        if peer == '_nats' and woken:
            receipt['woken'] = True
        self.store.operation(request_id, 'delivered', receipt)
        if request['op'] == 'followup':
            with self.store.transaction() as db:
                db.execute("UPDATE tasks SET turn=?,status='running' WHERE id=?", (tid, request_id))
        return receipt

    def incoming(self, peer, request):
        peer = name(peer)
        validate(request)
        if request['op'] == 'mail':
            return self.mailbox.incoming(peer, request)
        if peer not in self.peers or request['op'] not in self.peers[peer]['allow_ops']:
            raise BridgeError('Peer operation not permitted')
        op = request['op']
        if self.client_only and op in ('followup', 'send_message', 'interrupt'):
            raise BridgeError('Tool client has no native inbound activation or message injection endpoint')
        target = request.get('target')
        if target is not None and (target not in self.agents or target not in self.peers[peer]['allow_agents']):
            raise BridgeError('Peer agent not permitted')
        if op in SESSION_OPS:
            self.admit(peer, request)
        if op == 'watch':
            deadline = time.monotonic() + 15
            with self.changed:
                while True:
                    rows = self.store.rows('SELECT seq,body FROM outbound WHERE peer=? AND seq>? ORDER BY seq LIMIT 1',
                                           (peer, request['after']))
                    if rows or self.stop.is_set() or time.monotonic() >= deadline:
                        return {'events': [{'seq': r['seq'], 'event': self.served(peer, r['body'])} for r in rows]}
                    self.changed.wait(max(.01, deadline - time.monotonic()))
        if op == 'receipt':
            rows = self.store.rows('SELECT state,result FROM operations WHERE id=? AND peer=?',
                                   (request['request_id'], peer))
            if rows and rows[0]['state'] in ('uncertain', 'invoking'):
                try:
                    self.reconcile(flush_pending=False)
                except (RuntimeUnavailable, RuntimeRejected):
                    pass
                rows = self.store.rows('SELECT state,result FROM operations WHERE id=? AND peer=?',
                                       (request['request_id'], peer))
            if rows:
                return {'state': rows[0]['state'], 'result': decode(rows[0]['result']) if rows[0]['result'] else None}
            return self.events.receipt(peer, request['request_id']) or {'state': 'not_found'}
        if op == 'agents':
            agents = []
            for agent in self.peers[peer]['allow_agents']:
                try:
                    agents.append(self.current(agent))
                except RuntimeUnavailable:
                    agents.append({'agent': agent, 'status': 'disconnected', 'turn_id': None})
            return {'agents': agents}
        with self.locks[target]:
            if op == 'status':
                try:
                    return self.current(target)
                except RuntimeUnavailable:
                    return {'agent': target, 'status': 'disconnected', 'turn_id': None}
            previous = self.store.reserve(peer, request)
            if previous:
                return previous['result'] or {'state': previous['state'], 'request_id': request['id']}
            if op in ('followup', 'send_message'):
                if op == 'followup':
                    with self.store.transaction() as db:
                        db.execute('INSERT INTO tasks VALUES(?,?,?,?,NULL,?)',
                                   (request['id'], peer, request['source'], target, 'pending'))
                try:
                    return self.invoke(peer, request)
                except RuntimeUnavailable:
                    result = {'state': 'pending', 'request_id': request['id'], 'runtime': 'disconnected'}
                    self.store.operation(request['id'], 'pending', result)
                    return result
            if op == 'interrupt':
                state = self.current(target)
                tasks = self.store.rows('SELECT id FROM tasks WHERE peer=? AND target=? AND turn=?',
                                        (peer, target, request['turn_id']))
                if state['turn_id'] != request['turn_id'] or not tasks:
                    result = {'state': 'rejected', 'request_id': request['id'], 'reason': 'No matching active delegated turn'}
                    self.store.operation(request['id'], 'rejected', result)
                    return result
                self.store.operation(request['id'], 'invoking', {'state': 'uncertain', 'request_id': request['id']})
                try:
                    self.ready().call('turn/interrupt', {'threadId': self.agents[target], 'turnId': request['turn_id']})
                    result = {'state': 'interrupt_requested', 'request_id': request['id'], 'turn_id': request['turn_id']}
                    self.store.operation(request['id'], 'delivered', result)
                    return result
                except (RuntimeRejected, RuntimeUnavailable):
                    result = {'state': 'uncertain', 'request_id': request['id']}
                    self.store.operation(request['id'], 'uncertain', result)
                    return result

    def served(self, peer, body):
        # Rows keep the session; the peer's current opt-in decides whether it is sent,
        # so peer-session --disable unblocks a receiver that rejects the field.
        event = decode(body)
        if not self.sends_session(peer):
            event.pop('session', None)
        return event

    def flush(self, agent):
        if self.waiters[agent]:
            return
        rows = self.store.rows("SELECT peer,request FROM operations WHERE state='pending' AND peer!='_nats'")
        for row in rows:
            request = decode(row['request'])
            if request.get('target') == agent and request['op'] in ('followup', 'send_message') and not row['peer'].startswith('outbound:'):
                try:
                    if row['peer'] not in self.peers:
                        raise BridgeError('Peer no longer configured')
                    self.admit(row['peer'], request)
                except BridgeError as exc:
                    # Held before the current admission rules; never inject it.
                    self.store.operation(request['id'], 'rejected',
                                         {'state': 'rejected', 'request_id': request['id'], 'reason': str(exc)})
                    continue
                self.invoke(row['peer'], request)
        rows = self.store.rows("SELECT * FROM inbound WHERE delivery='pending' ORDER BY seq")
        for row in rows:
            event = decode(row['body'])
            if event['target'] == agent:
                self.deliver_event(row)

    def completed(self, agent, tid, status):
        identifier(tid)
        tasks = self.events.history.publication_tasks(agent, tid)
        if not tasks:
            self.answers.pop((self.agents[agent], tid), None)
            return
        answer = self.answers.pop((self.agents[agent], tid), '')
        if not answer:
            turns = self.ready().call('thread/turns/list', {'threadId': self.agents[agent], 'limit': 5,
                                                          'itemsView': 'full', 'sortDirection': 'desc'})['data']
            for turn in turns:
                if turn['id'] == tid:
                    answer = '\n'.join(item.get('text', '') for item in turn.get('items', [])
                                       if item.get('type') == 'agentMessage')[-12000:]
        publish_task_completion(self.store, agent, self.agents[agent], tid, status, answer)
        with self.changed:
            self.changed.notify_all()

    def reconcile(self, flush_pending=True):
        self.maintain_events()
        retry_publications(self.store)
        # Join first, then recover effects using native client message IDs. Missing
        # evidence remains uncertain; never auto-repeat an invocation.
        for agent, thread in list(self.agents.items()):
            if self.attached_threads is not None and thread not in self.attached_threads:
                continue
            uncertain_ops = [row for row in self.store.rows("SELECT id,peer,request FROM operations WHERE state='uncertain' AND NOT EXISTS(SELECT 1 FROM event_publication_holds h WHERE h.task=operations.id AND h.state='conflict')")
                             if not row['peer'].startswith('outbound:') and decode(row['request']).get('op') != 'mail'
                             and decode(row['request']).get('target') == agent]
            # Repair only local crash windows with an already-confirmed native turn.
            # A pending, never-invoked task is not uncertain and needs no history scan.
            for task in self.store.rows("SELECT tasks.id,operations.result FROM tasks JOIN operations ON tasks.id=operations.id WHERE tasks.target=? AND tasks.status='pending' AND tasks.turn IS NULL AND operations.state='delivered'", (agent,)):
                result = decode(task['result']) if task['result'] else {}
                if result.get('turn_id') and result.get('thread_id') == thread:
                    with self.store.transaction() as db:
                        db.execute("UPDATE tasks SET turn=?,status='running' WHERE id=?", (result['turn_id'], task['id']))
            unfinished_tasks = [task for task in self.events.history.publication_tasks(agent, include_cached=False) if task['turn'] is not None]
            if not (uncertain_ops or unfinished_tasks):
                if flush_pending:
                    with self.locks[agent]:
                        self.flush(agent)
                continue  # a new/settled bridge has no reason to inspect native history
            turns, cursor = [], None
            for _ in range(10):
                page = self.ready().call('thread/turns/list', {'threadId': thread, 'limit': 20,
                    'itemsView': 'full', 'sortDirection': 'desc', 'cursor': cursor})
                turns.extend(page['data'])
                cursor = page.get('nextCursor')
                if not cursor:
                    break
            by_client = {item.get('clientId'): turn['id'] for turn in turns for item in turn.get('items', [])
                         if item.get('type') == 'userMessage' and item.get('clientId')}
            for row in uncertain_ops:
                request = decode(row['request'])
                if request.get('target') != agent or row['id'] not in by_client:
                    continue
                tid = by_client[row['id']]
                result = {'state': 'delivered', 'request_id': row['id'], 'turn_id': tid, 'thread_id': thread}
                self.store.operation(row['id'], 'delivered', result)
                with self.store.transaction() as db:
                    db.execute("UPDATE tasks SET turn=?,status='running' WHERE id=?", (tid, row['id']))
            recover_turns = {row['turn'] for row in self.events.history.publication_tasks(agent, include_cached=False)}
            for turn in turns:
                if turn['id'] in recover_turns and turn['status'] in ('completed', 'interrupted', 'failed'):
                    self.answers[(thread, turn['id'])] = '\n'.join(i.get('text', '') for i in turn.get('items', [])
                        if i.get('type') == 'agentMessage')[-12000:]
                    self.completed(agent, turn['id'], turn['status'])
            if flush_pending:
                with self.locks[agent]:
                    self.flush(agent)

    def configured_peers(self):
        fresh, malformed = {}, set()
        for row in self.store.rows('SELECT name,config FROM peers'):
            try:
                config = decode(row['config'])
                if not isinstance(config,dict) or not isinstance(config.get('transport'),str):
                    raise ValueError('Invalid peer configuration')
                endpoints = {'light':('home','peer'),'ssh':('alias',),'operator':('helper',),
                             'lab':('home',),'receive-only':()}
                transport = config['transport']
                if transport not in endpoints or any(not isinstance(config.get(k),str) for k in endpoints[transport]):
                    raise ValueError('Invalid peer transport')
                for field in ('allow_ops','allow_agents','allow_sources'):
                    if field in config and not isinstance(config[field],list):
                        raise ValueError('Invalid peer permissions')
                fresh[row['name']] = config
            except (ValueError,TypeError):
                malformed.add(row['name'])
                if row['name'] not in self.malformed_peers:
                    logging.getLogger(__name__).warning('Skipping malformed bridge peer configuration')
        self.malformed_peers = malformed
        return fresh

    def reload_light_peers(self):
        """Adopt enrollment and exact rollback/removal without restarting a connector."""
        with self.light_lock:
            fresh = self.configured_peers()
            current = {p for p, c in fresh.items() if c.get('transport') == 'light'}
            for peer in self.light_peers | current:
                if peer in fresh:
                    self.peers[peer] = fresh[peer]
                else:
                    self.peers.pop(peer, None)
            self.light_peers = current
            if self.server is not None:
                for peer, config in list(self.peers.items()):
                    ops = config.get('allow_ops', [])
                    if config['transport'] not in ('light','receive-only') and not ('mail' in ops and 'watch' not in ops) and peer not in self.watched_peers:
                        self.watched_peers.add(peer)
                        self.spawn(self.peer_loop, peer)


    def mail_loop(self):
        while not self.stop.is_set():
            self.reload_light_peers()
            for peer, config in list(self.peers.items()):
                if config['transport'] != 'receive-only' and 'mail' in config.get('allow_ops', []):
                    try:
                        self.mailbox.flush(peer)
                    except (BridgeError, OSError, ValueError, sqlite3.Error):
                        pass  # durable queued facts remain; never invoke a model
            self.stop.wait(1)

    def peer_loop(self, peer):
        try:
            self._peer_loop(peer)
        finally:
            with self.light_lock:
                self.watched_peers.discard(peer)

    def _peer_loop(self, peer):
        retry = 1
        while not self.stop.is_set():
            try:
                if peer not in self.peers or self.peers[peer]['transport'] == 'light':
                    return
                cursor = self.store.rows('SELECT value FROM cursors WHERE peer=?', (peer,))
                after = cursor[0]['value'] if cursor else 0
                result = exchange(self.peers[peer], self.identity,
                    {'version': 1, 'op': 'watch', 'id': str(uuid.uuid4()), 'after': after}, helpers=self.helpers)
                for row in result['events']:
                    self.accept_event(peer, row)
                retry = 1
            except (BridgeError, OSError, KeyError, ValueError, TypeError, sqlite3.Error):
                self.stop.wait(retry)
                retry = min(retry * 2, 15)

    def accept_event(self, peer, row):
        if not isinstance(row, dict) or set(row) != {'seq', 'event'} or type(row['seq']) is not int or not 0 < row['seq'] <= 2**63 - 1:
            raise BridgeError('Invalid event cursor')
        if peer not in self.peers:
            raise BridgeError('Unknown configured event peer')
        event = row['event']
        validate_event(event)
        if not self.sends_session(peer):
            event = {key: value for key, value in event.items() if key != 'session'}
        from csl_bridge_event_state import EventConflict, EventDeferred
        try:
            self.events.accept(peer, event, cursor=row['seq'])
        except EventConflict as error:
            raise BridgeError(str(error)) from error
        self.events.history.catalog_step()
        if self.events.history.complete(self.store.db) and event['kind'] == 'final':
            from csl_bridge_event_history import canonical_key
            self.events.history.seed_step(canonical_key(peer, event['task_id']))
        with self.changed:
            self.changed.notify_all()
        with self.locks[event['target']]:
            rows = self.store.rows('SELECT * FROM inbound WHERE id=?', (event['id'],))
            self.deliver_event(rows[0])

    def event_turn_confirmed(self, peer, event):
        rows = self.store.rows('SELECT request,state,result FROM operations WHERE id=? AND peer=?',
                               (event['task_id'], 'outbound:' + peer))
        if not rows:
            raise BridgeError('Event has no matching delegated task')
        row = rows[0]
        return confirm_event_turn(decode(row['request']), row['state'],
                                  decode(row['result']) if row['result'] else {}, event)

    def find_event_acceptance(self, thread, ids):
        found, cursor = {}, None
        for _ in range(10):
            page = self.ready().call('thread/turns/list', {'threadId': thread, 'limit': 20,
                'itemsView': 'full', 'sortDirection': 'desc', 'cursor': cursor})
            for turn in page['data'][:20]:
                for item in turn.get('items', []):
                    value = item.get('clientId')
                    if item.get('type') == 'userMessage' and value in ids:
                        found.setdefault(value, set()).add(turn['id'])
            cursor = page.get('nextCursor')
            if not cursor:
                break
        return {value: next(iter(turns)) for value, turns in found.items() if len(turns) == 1}

    def deliver_event(self, row):
        event = decode(row['body']); agent = event['target']
        if self.waiters.get(agent):
            return
        observed = {}
        def available(canonical, thread):
            if self.client_only or self.agents.get(agent) != thread or self.waiters[agent]:
                return False
            state = self.current(agent)
            if state['status'] != 'active':
                return False
            observed.update(state)
            return True
        def send(claim, canonical):
            session = canonical.get('session') if self.sends_session(row['peer']) else None
            self.invalidate_nats_cause(agent, claim['thread'], observed['turn_id'])
            result = self.ready().call('turn/steer', {'threadId': claim['thread'],
                'expectedTurnId': observed['turn_id'], 'clientUserMessageId': claim['client_id'],
                'input': [{'type': 'text', 'text': frame_message(canonical['source'], canonical['task_id'], session, canonical['text'])}]})
            return {'state': 'delivered', 'request_id': claim['client_id'], 'thread_id': claim['thread'], 'turn_id': result['turnId']}
        callbacks = {'available': available, 'send': send, 'find': self.find_event_acceptance}
        from csl_bridge_event_state import EventConflict, EventDeferred
        try:
            if event['kind'] == 'final':
                self.events.final(row['peer'], event['task_id'], event['id'], **callbacks)
            else:
                self.events.progress(event['id'], **callbacks)
        except EventDeferred:
            return
        except EventConflict:
            with self.store.transaction() as db:
                db.execute("UPDATE inbound SET delivery='rejected' WHERE id=?", (event['id'],))
                from csl_bridge_event_history import canonical_key
                key = canonical_key(row['peer'], event['task_id']) if event['kind'] == 'final' else 'progress:' + event['id']
                db.execute('UPDATE event_delivery_jobs SET dirty=0 WHERE key=?', (key,))

    def maintain_events(self):
        from csl_bridge_event_state import EventConflict, EventDeferred
        for job in self.events.housekeeping():
            rows = self.store.rows('SELECT * FROM inbound WHERE id=?', (job['wire_id'],))
            if not rows:
                continue
            event = decode(rows[0]['body'])
            agent = event['target']
            if agent not in self.locks:
                continue
            with self.locks[agent]:
                self.deliver_event(rows[0])
        with self.changed:
            self.changed.notify_all()

    def local(self, request):
        self.reload_light_peers()
        if not isinstance(request, dict) or not isinstance(request.get('local_op'), str):
            raise BridgeError('Invalid local operation')
        op = request['local_op']
        if op in ('_move_pause', '_move_resume', '_move_commit', '_move_retention') and set(request) == {
                'local_op', 'agent', 'session', 'operation'}:
            if self.nats_receivers is None:
                raise BridgeError('NATS adapter is not configured')
            if op == '_move_retention':
                return self.nats_receivers.move_retention(request['agent'], request['session'], request['operation'])
            if op == '_move_commit':
                return self.nats_receivers.move_commit(request['agent'], request['session'], request['operation'])
            return self.nats_receivers.move_pause(request['agent'], request['session'], request['operation'],
                                                 resume=op == '_move_resume')
        if op == '_hub_delivery' and set(request) == {'local_op', 'packet'}:
            from csl_agents import deliver
            return deliver(self, request['packet'])
        if op == '_light_events_changed' and set(request) == {'local_op'}:
            with self.changed:
                self.changed.notify_all()
            return {'state': 'notified'}
        if op.startswith('mail_'):
            return self.mailbox.local(request)
        if op == '_incoming' and set(request) == {'local_op', 'trusted_peer', 'request'}:
            return self.incoming(request['trusted_peer'], request['request'])
        if op == 'call' and set(request) == {'local_op', 'peer', 'request'}:
            peer = name(request['peer'])
            body = validate(request['request'])
            if 'text' in body and contains_findings(body['text']):
                raise BridgeError('Possible secrets detected; select or scrub text locally before sending')
            if peer not in self.peers or body.get('source', next(iter(self.agents), None)) not in self.agents:
                raise BridgeError('Unknown configured peer or source agent')
            if body['op'] in SESSION_OPS:
                # The session is always the source's registered conversation, never a caller claim.
                registered = self.agents[body['source']]
                if body.get('session', registered) != registered:
                    raise BridgeError('Session must be the registered conversation of the source agent')
                body = {key: value for key, value in body.items() if key != 'session'}
                if self.sends_session(peer):
                    body['session'] = registered
            if body['op'] in ('followup', 'send_message', 'interrupt'):
                previous = self.store.reserve('outbound:' + peer, body)
                if previous and self.peers[peer]['transport'] != 'light':
                    return previous['result'] or {'state': previous['state'], 'request_id': body['id']}
            try:
                result = exchange(self.peers[peer], self.identity, body, helpers=self.helpers)
            except BridgeError:
                result = {'state': 'uncertain', 'request_id': body['id']}
            if body['op'] in ('followup', 'send_message', 'interrupt'):
                self.store.operation(body['id'], result.get('state', 'delivered'), result)
            if body['op'] == 'receipt' and result.get('state') != 'not_found' and result.get('result'):
                own = self.store.rows('SELECT id FROM operations WHERE id=? AND peer=?', (body['request_id'], 'outbound:' + peer))
                if own:
                    self.store.operation(body['request_id'], result['state'], result['result'])
            recorded = result.get('result') if body['op'] == 'receipt' else result
            if (isinstance(recorded, dict) and recorded.get('turn_id') and
                    result.get('state') == 'delivered' and recorded.get('state', 'delivered') == 'delivered'):
                with self.changed:
                    self.changed.notify_all()
            return result
        if op == 'agents' and set(request) == {'local_op'}:
            result = []
            for agent in list(self.agents):
                try:
                    result.append(self.current(agent))
                except RuntimeUnavailable:
                    result.append({'agent': agent, 'status': 'disconnected', 'turn_id': None})
            return {'agents': result}
        if op == 'progress' and set(request) == {'local_op', 'source', 'task_id', 'id', 'text'}:
            identifier(request['id']); identifier(request['task_id']); name(request['source'])
            rows = self.store.rows('SELECT * FROM tasks WHERE id=? AND target=?', (request['task_id'], request['source']))
            if not rows or rows[0]['status'] not in ('running',):
                raise BridgeError('Progress requires an active delegated task')
            task = rows[0]
            validate({'version': 1, 'op': 'send_message', 'id': request['id'], 'source': request['source'],
                      'target': task['source'], 'text': request['text']})
            if contains_findings(request['text']):
                raise BridgeError('Possible secrets detected; select or scrub progress text locally')
            body = {'task_id': task['id'], 'source': task['target'], 'target': task['source'],
                    'kind': 'progress', 'text': request['text'], 'turn_id': task['turn'], 'status': 'progress',
                    'session': self.agents[task['target']]}  # stripped at serve time unless the peer opted in
            existing = self.store.rows('SELECT body FROM outbound WHERE id=?', (request['id'],))
            if existing and decode(existing[0]['body']) != {**body, 'id': request['id']}:
                raise BridgeError('Progress ID collision')
            self.store.publish(task['peer'], body, request['id'])
            with self.changed:
                self.changed.notify_all()
            return {'state': 'published', 'event_id': request['id']}
        if op == 'wait' and set(request) == {'local_op', 'agent', 'after', 'timeout'}:
            agent = name(request['agent'])
            if agent not in self.agents or type(request['after']) is not int or not 0 <= request['after'] <= 2**63 - 1:
                raise BridgeError('Invalid wait agent/cursor')
            if type(request['timeout']) not in (int, float) or not 0 <= request['timeout'] <= 20:
                raise BridgeError('Invalid wait timeout')
            deadline = time.monotonic() + request['timeout']
            with self.changed:
                self.waiters[agent] += 1
                try:
                    while True:
                        from csl_bridge_event_state import EventDeferred
                        from csl_bridge_event_delivery import EventLocalWork
                        local_pending = False
                        try:
                            result = self.events.observe(agent, request['after'])
                        except EventLocalWork:
                            result, local_pending = None, True
                        except EventDeferred:
                            result = None
                        if result or self.stop.is_set() or time.monotonic() >= deadline:
                            return {'notice': NOTICE, 'events': [result] if result else []}
                        remaining = max(0, deadline - time.monotonic())
                        self.changed.wait(min(.01, remaining) if local_pending else remaining)
                finally:
                    self.waiters[agent] -= 1
        raise BridgeError('Unknown local operation')

    def close(self):
        if getattr(self, '_closed', False):
            return
        self._closed = True
        self.stop.set()
        self.helpers.close()
        with self.changed:
            self.changed.notify_all()
        if self.server:
            self.server.shutdown()
            self.server.server_close()
        if self.runtime:
            self.runtime.close()
        deadline = time.monotonic() + 2
        for thread in self.threads:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(timeout=remaining)
        if self.server:
            (self.store.home / 'connector.sock').unlink(missing_ok=True)
        # Peer calls can remain blocked until their bounded transport timeout;
        # retain DB connection until daemon threads end rather than close under them.
        quiesced = all(not thread.is_alive() for thread in self.threads)
        if quiesced:
            self.store.close()
        self.owner_lock.close()
