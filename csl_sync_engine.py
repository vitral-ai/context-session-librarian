"""Opt-in, bounded snapshot publisher. Provider parsing remains provider-owned."""
from datetime import datetime, timedelta, timezone
from contextlib import ExitStack, contextmanager, nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
from platform import system
import stat
import tempfile
import urllib.parse
import time
import uuid

from csl_sync_fs import PassYield, RequestYield, WorkBudget, YieldGate, arm_early_yield, check_read, check_work, check_yield, mark_activity, note_progress, yield_gate, work_budget, open_read, open_stream, protect_fd
from csl_sync_state import SyncError, now, private_directory
from csl_version import __version__

CHUNK = 8 * 1024 * 1024
EMPTY_HASH = hashlib.sha256(b'').hexdigest()
PROVIDERS = ('codex', 'claude', 'antigravity')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()


def segment(value):
    if not isinstance(value, str) or not value or len(value) > 2048 or value in ('.', '..') or any(ord(c) < 32 for c in value):
        raise SyncError('invalid_provider_identifier')
    return urllib.parse.quote(value, safe='')


def prefix(path, length):
    h = hashlib.sha256()
    with open_stream(path) as source:
        while length:
            check_read()
            data = source.read(min(1024 * 1024, length))
            if not data:
                raise SyncError('source_changed')
            h.update(data)
            length -= len(data)
    return h.hexdigest()


def safe_id(value):
    value = str(value)
    return value if len(value) <= 128 and not any(c in value for c in '/\\\r\n\t') else 'id-' + hashlib.sha256(value.encode()).hexdigest()[:16]


# A stage stays unuploaded while its launch may still be verifying it: well past the
# Host's launch budget (190 s). CSL_STAGED_SETTLE_SECONDS shortens it for scenario tests.
STAGED_SETTLE_SECONDS = 600


def staged_settled(staged):
    try:
        window = float(os.environ.get('CSL_STAGED_SETTLE_SECONDS', STAGED_SETTLE_SECONDS))
    except ValueError:
        window = STAGED_SETTLE_SECONDS
    at = staged.get('at')
    return isinstance(at, (int, float)) and time.time() - at >= max(window, 0)


# .63: seconds without progress after which a pass may give way once.
EARLY_YIELD_SECONDS = 10
# cl-verify: view pages count as progress per batch, not per page.
VIEW_PROGRESS_PAGES = 50
VIEW_PROGRESS_SECONDS = 30
# .63: new small conversations that go first in a resumed round, per pass.
NEW_FIRST_BYTES, NEW_FIRST_COUNT = 4 * 1024 * 1024, 8


class NativeLockBusy(SyncError):
    """Native lock was unavailable before any work inside the lock started."""


@contextmanager
def sync_native_lock(provider, native_id):
    from csl_sync_writer import native_lock
    with ExitStack() as stack:
        try:
            stack.enter_context(native_lock(provider, native_id))
        except SyncError as error:
            if error.code == 'collector_busy':
                raise NativeLockBusy('collector_busy') from None
            raise
        yield


class Providers:
    """Lazy integration with the separately owned, documented provider interface."""
    def __init__(self, state_root=None):
        try:
            import csl_sync_providers
        except ImportError:
            raise SyncError('provider_interface_unavailable') from None
        self.module = csl_sync_providers
        if state_root is not None:
            from csl_sync_cache import CachedProviders
            self.cache = CachedProviders(self.module, state_root)
        else:
            self.cache = None

    @property
    def cheap_discovery(self):
        return self.cache is not None

    def discover_sessions(self, provider):
        return self.cache.discover_sessions(provider)

    def prepare_session(self, provider, candidate):
        return self.cache.prepare_session(provider, candidate)

    def resolve_candidate_identity(self, provider, candidate):
        return self.cache.resolve_candidate_identity(provider, candidate)

    def list_sessions(self, provider):
        return (self.cache or self.module).list_sessions(provider)

    def raw_files(self, provider, native_id):
        return (self.cache or self.module).raw_files(provider, native_id)

    def view_records(self, provider, native_id, **kwargs):
        return (self.cache or self.module).view_records(provider, native_id, **kwargs)

    def package_descriptor(self, provider, native_id):
        function = getattr(self.cache or self.module, 'package_descriptor', None)
        return function(provider, native_id) if function else None

    def unchanged(self, provider, native_id, local):
        return bool(self.cache and local.get('status') == 'synced' and
                    self.cache.unchanged(provider, native_id, local.get('verified_cache')))

    def unchanged_since_verified(self, provider, native_id, local):
        return bool(self.cache and self.cache.unchanged(provider, native_id, local.get('verified_cache')))

    def verified_cache(self, provider, native_id):
        return self.cache.signature(provider, native_id) if self.cache else None

    def changed(self):
        return bool(self.cache and self.cache.changed())


class Collector:
    def __init__(self, state, registry, providers, *, chunk_size=CHUNK, on_writer_synced=None, yield_probe=None):
        self.state, self.registry, self.providers = state, registry, providers
        self.yield_probe = yield_probe
        self.chunk_size = min(max(chunk_size, 1), CHUNK)
        self.on_writer_synced = on_writer_synced
        self.spool = private_directory(state.root / 'snapshots')

    def register(self):
        config = self.state.get('settings', {})
        from csl_sync_host_registration import registration_environment
        body = {'label': config.get('label', 'CSL device'), 'platform': system(),
                'kind': config.get('kind', 'local'), 'environment': registration_environment(self.state, self.registry), 'csl_version': __version__}
        receipt = self.registry.call('PUT', '/devices/' + segment(self.state.get('device_id')), body=body,
                                     key=digest(body))
        self.state.set('registered', True)
        return receipt

    def selected(self, provider, row, days, tracked):
        explicit = self.state.selection(provider, row['native_id'])
        if explicit is not None:
            return explicit
        policy = self.state.get('selection_policy')
        if policy is not None:
            from csl_sync_policy import selected
            return selected(policy, provider, row)
        if (provider, row['native_id']) in tracked or days is None:
            return True
        try:
            updated = datetime.fromisoformat(row['updated_at'].replace('Z', '+00:00'))
            return updated >= datetime.now(timezone.utc) - timedelta(days=days)
        except (ValueError, TypeError, AttributeError):
            return False  # Unknown age requires explicit inclusion, not an invented timestamp.

    def run(self, *, days=30, providers=PROVIDERS, budget_seconds=30, budget_bytes=256*1024*1024):
        if budget_seconds <= 0 or budget_bytes <= 0:
            raise SyncError('invalid_pass_budget')
        probe = getattr(self, 'yield_probe', None)
        # An early way-giving pass (no progress yet) is never followed by
        # another: the next pass gives way only after it made progress.
        keeper = None
        if probe is not None:
            early = None if self.state.get('yield_early') else EARLY_YIELD_SECONDS
            keeper = YieldGate(probe, early=early)
        gate = yield_gate(keeper) if keeper is not None else nullcontext()
        self._yield_at = self._yield_round = None
        self._yield_carry, self._yield_lead = {}, 0
        with work_budget(WorkBudget(budget_seconds, budget_bytes)), gate:
            try:
                result = self._run(days=days, providers=providers, budget_seconds=budget_seconds, budget_bytes=budget_bytes)
                if self.state.get('yield_early'):
                    self.state.set('yield_early', False)
                if self.state.get('yield_lead'):
                    self.state.set('yield_lead', False)
                return result
            except RequestYield:
                self.state.set('yield_early', bool(keeper and keeper.gave_way_early))
                self.state.set('yield_lead', bool(self._yield_lead))
                # Given way to a queued move request: the next pass starts at
                # this conversation (its upload resumes from the stored parts).
                # No deferral is recorded: this was not the pass budget.
                self.state.set('yield_resume_at', self._yield_at)
                self.state.set('yield_round_start', self._yield_round)
                self.state.set('yield_carry', self._yield_carry)
                return {'device_id': self.state.get('device_id'), 'sessions': [], 'yielded': True,
                        'synced': 0, 'deferred': 0, 'errors': 0, 'pending': 0}

    def _run(self, *, days, providers, budget_seconds, budget_bytes):
        providers = tuple(providers)
        supported = getattr(self.providers, 'supported_providers', PROVIDERS)
        if type(supported) is not tuple or any(not isinstance(name, str) for name in supported):
            supported = PROVIDERS
        if any(provider not in supported for provider in providers):
            raise SyncError('unsupported_provider')
        # Called under the collector lock; only our private orphaned snapshots are removed.
        for path in self.spool.iterdir():
            if path.is_file() and not path.is_symlink():
                path.unlink()
        self.register()
        self.limits = self.registry.call('GET', '/limits')
        maximum_chunk = self.limits.get('max_chunk_bytes')
        if type(maximum_chunk) is int and maximum_chunk > 0:
            self.chunk_size = min(self.chunk_size, maximum_chunk)
        tracked, active, results = self.state.tracked(), [], []
        selected_sessions = []
        previous_selection = self.state.get('selected_sessions') or []
        cheap = getattr(self.providers, 'cheap_discovery', False) is True
        candidates = []
        for provider in providers:
            try:
                rows = (self.providers.discover_sessions(provider) if cheap else
                        self.providers.list_sessions(provider))
                candidates.extend((provider, row) for row in rows)
            except RequestYield:
                raise
            except PassYield:
                results.append({'provider': provider, 'status': 'deferred', 'reason': 'pass_budget'})
            except Exception as error:
                code = getattr(error, 'code', 'provider_unavailable')
                results.append({'provider': provider, 'status': 'error', 'error': safe_id(code)})
        if cheap:
            # Pending/new work precedes verified history. Small files lead within
            # each group; activity breaks ties, across all providers.
            def already_synced(item):
                provider, row = item
                local = self.state.session(provider, row['native_id'])
                hint = [row.get('byte_count'), row.get('mtime'), list(row.get('_identity', ()))]
                return local.get('status') == 'synced' and local.get('discovery_hint') == hint
            candidates.sort(key=lambda item: (
                already_synced(item),
                item[1].get('byte_count', 0), -item[1].get('mtime', 0),
                item[0], item[1]['native_id']))
        # A pass that gave way to a queued request goes on from the
        # conversation it stopped at, then wraps round: none is skipped.
        # The round ends where it began, so a round split over several passes
        # finishes even when requests keep coming.
        resume_at, round_start = self.state.get('yield_resume_at'), self.state.get('yield_round_start')
        keys = [digest([p, row['native_id']]) for p, row in candidates]
        at = keys.index(resume_at) if resume_at in keys else None
        carry, lead = {}, 0
        if at is not None and round_start in keys:
            candidates = candidates[at:] + candidates[:at]
            # .63 (Cold1217): a conversation closed while a big upload's round
            # was split waited for the rest of that round. Small ones that
            # appeared since (never seen here) go first, a few per pass; the
            # stopped conversation then goes on, so it still finishes.
            # The resume point stays where it was, so the round is unchanged.
            # A pass that led with new ones and then gave way is followed by
            # one that does not, so they cannot starve the stopped one.
            fresh = [] if self.state.get('yield_lead') else [
                i for i in range(1, len(candidates))
                if candidates[i][1].get('byte_count', 0) <= NEW_FIRST_BYTES and
                not self.state.has_session(candidates[i][0], candidates[i][1]['native_id'])][:NEW_FIRST_COUNT]
            lead = len(fresh)
            candidates = [candidates[i] for i in fresh] + [c for i, c in enumerate(candidates) if i not in fresh]
            # What the earlier passes of this round found (cl-verify #447):
            # the round's end writes it with the rest, never this part alone.
            carry = self.state.get('yield_carry') or {}
        else:
            round_start = keys[0] if keys else None
        self._yield_round = round_start
        self._yield_at = resume_at if lead else None
        self._yield_lead = lead
        active.extend(carry.get('active') or [])
        selected_sessions.extend(carry.get('selected') or [])
        previous_deferrals = self.state.get('budget_deferrals') or {}
        deferrals = dict(carry.get('deferrals') or {})
        self._yield_carry = {'active': active, 'selected': selected_sessions, 'deferrals': deferrals}
        dedicated_used = False
        for index, (provider, candidate) in enumerate(candidates):
            native_id = candidate['native_id']
            key = digest([provider, native_id])
            if index:
                if index > lead and key == round_start:
                    break  # back where this round began: it is complete
                note_progress('conversation finished')  # the previous conversation was handled
            if index >= lead:
                self._yield_at = key
            arm_early_yield()
            check_yield()
            if not candidate.get('_identity_hint') and self.state.selection(provider, native_id) is False:
                continue
            budget_key = digest([provider, native_id])
            prior = previous_deferrals.get(budget_key)
            dedicated = bool(cheap and prior and not dedicated_used and
                             not any(r['status'] == 'deferred' or
                                     (r['status'] == 'synced' and not r.get('unchanged'))
                                     for r in results))
            seconds, size = budget_seconds, budget_bytes
            if dedicated:
                dedicated_used = True
                seconds = max(seconds, prior['seconds'] * 2)
                size = max(size, prior['bytes'] * 2, candidate.get('byte_count', 0) * 2)
            scope = work_budget(WorkBudget(seconds, size)) if dedicated else nullcontext()
            with scope:
                metadata = candidate
                if cheap and not candidate.get('error'):
                    try:
                        candidate = self.providers.resolve_candidate_identity(provider, candidate)
                        native_id = candidate['native_id']
                        if self.state.selection(provider, native_id) is False:
                            continue
                        check_work(available=candidate.get('byte_count', 0))
                        metadata = self.providers.prepare_session(provider, candidate)
                    except RequestYield:
                        raise
                    except PassYield:
                        deferrals[budget_key] = {'seconds': max(seconds, (prior or {}).get('seconds', 0)),
                                                 'bytes': max(size, (prior or {}).get('bytes', 0))}
                        if [provider, native_id] in previous_selection:
                            selected_sessions.append([provider, native_id])
                        results.append({'provider': provider, 'native_id': safe_id(native_id),
                                        'status': 'deferred', 'reason': 'pass_budget'})
                        continue
                    except Exception as error:
                        metadata = {**candidate, 'error': getattr(error, 'code', 'source_unavailable')}
                native_id = metadata['native_id']
                if metadata.get('error'):
                    if self.state.selection(provider, native_id) is False:
                        continue
                    code = safe_id(metadata['error'])
                    local = self.state.session(provider, native_id)
                    local.update(status='error', last_error=code)
                    # Unknown-age diagnostics must not grant tracked eligibility.
                    if (provider, native_id) in tracked or self.state.selection(provider, native_id) is True:
                        self.state.save_session(provider, native_id, local)
                    results.append({'provider': provider, 'native_id': safe_id(native_id),
                                    'status': 'error', 'error': code})
                    continue
                if not self.selected(provider, metadata, days, tracked):
                    continue
                selected_sessions.append([provider, native_id])
                if metadata.get('state') == 'active' and metadata.get('updated_at'):
                    active.append({'provider': provider, 'native_id': native_id, 'last_write_at': metadata['updated_at']})
                try:
                    local = self.state.session(provider, native_id)
                    writer = local.get('writer') or {}
                    if (provider in ('codex', 'claude') and local.get('writer_adopt_probe') != self.state.get('device_id') and
                            (writer.get('state') == 'released' or (not local.get('writer') and local.get('status') == 'synced'))):
                        # R9-11b: a removed device may have left this conversation's
                        # writer empty; the registry hands it back here (once).
                        from csl_sync_writer import adopt_removed_writer
                        with sync_native_lock(provider, native_id):
                            if adopt_removed_writer(self.state, self.registry, provider, native_id):
                                local = self.state.session(provider, native_id)
                                writer = local.get('writer') or {}
                    # Handed off from this device (moved away) and unchanged since its last
                    # verified sync: nothing to upload and nothing this device may write.
                    if (provider in ('codex', 'claude') and writer.get('state') == 'released' and
                            writer.get('device_id') == self.state.get('device_id') and
                            getattr(self.providers, 'unchanged_since_verified', lambda *a: False)(provider, native_id, local)):
                        if local.get('status') != 'synced':
                            local.update(status='synced', last_error=None)
                            self.state.save_session(provider, native_id, local)
                        results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'synced', 'unchanged': True})
                        continue
                    staged = local.get('staged') if provider in ('codex', 'claude') else None
                    if isinstance(staged, dict):
                        # A standalone stage installed the Registry snapshot itself.
                        # Until the provider writes, uploading it again would only
                        # replace that snapshot with an identical new one.
                        try:
                            current = {f['file_key']: f['sha256'] for f in self.providers.raw_files(provider, native_id)}
                        except PassYield:
                            raise  # cl-verify: the file reads can give way now
                        except Exception:
                            current = None
                        if current is not None and current == staged.get('files') and not staged_settled(staged):
                            if not isinstance(staged.get('at'), (int, float)):
                                # A stage recorded before stage times: start its window now.
                                staged['at'] = time.time()
                                self.state.save_session(provider, native_id, local)
                            from csl_sync_writer import write_headers
                            with sync_native_lock(provider, native_id):
                                write_headers(self.state, provider, native_id, self.registry)
                            results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'synced', 'unchanged': True})
                            continue
                        local.pop('staged', None)
                        # Left unchanged past the launch window (closed before its first
                        # turn): upload once anyway, so this device holds the snapshot and
                        # the conversation can be resumed or moved again (F6).
                        local.pop('verified_cache', None)
                        self.state.save_session(provider, native_id, local)
                    if getattr(self.providers, 'unchanged', lambda *a: False)(provider, native_id, local):
                        if provider in ('codex', 'claude'):
                            from csl_sync_writer import write_headers
                            with sync_native_lock(provider, native_id):
                                write_headers(self.state, provider, native_id, self.registry)
                        results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'synced', 'unchanged': True})
                        continue
                    self.sync_session(provider, native_id, metadata)
                    if cheap:
                        local = self.state.session(provider, native_id)
                        local['discovery_hint'] = [candidate.get('byte_count'), candidate.get('mtime'),
                                                   list(candidate.get('_identity', ()))]
                        self.state.save_session(provider, native_id, local)
                    results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'synced'})
                except RequestYield:
                    raise
                except PassYield:
                    deferrals[budget_key] = {'seconds': max(seconds, (prior or {}).get('seconds', 0)),
                                                 'bytes': max(size, (prior or {}).get('bytes', 0))}
                    results.append({'provider': provider, 'native_id': safe_id(native_id),
                                    'status': 'deferred', 'reason': 'pass_budget'})
                except Exception as error:
                    code = getattr(error, 'code', 'sync_failed')
                    if code == 'writer_fenced' and provider in ('codex', 'claude'):
                        from csl_sync_writer import released_here
                        if released_here(self.state, provider, native_id):
                            # R8-4: this device released the conversation in a move;
                            # not uploading it is correct, not a failed pass.
                            results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'released'})
                            continue
                    local = self.state.session(provider, native_id)
                    # Lock contention did not start a sync or invalidate its last checkpoint.
                    # Resume still independently checks current native bytes against it.
                    if not (isinstance(error, NativeLockBusy) and local.get('status') == 'synced'):
                        local.update(status='error', last_error=safe_id(code))
                        self.state.save_session(provider, native_id, local)
                    results.append({'provider': provider, 'native_id': safe_id(native_id), 'status': 'error', 'error': safe_id(code)})
                    if code in ('credential_revoked', 'session_revoked', 'sign_in_required', 'refresh_outcome_unknown',
                                'refresh_pending'):
                        raise SyncError(code, retryable=code == 'refresh_pending') from None
        self.state.set('yield_resume_at', None)
        self.state.set('yield_round_start', None)
        self.state.set('yield_carry', None)
        # A conversation seen in two passes of one round (its order changed) counts once, latest first.
        active = list({(a['provider'], a['native_id']): a for a in active}.values())
        selected_sessions = [list(k) for k in dict.fromkeys(tuple(x) for x in selected_sessions)]
        self.registry.call('POST', '/devices/' + segment(self.state.get('device_id')) + '/heartbeat',
                           body={'active_sessions': active}, key=str(uuid.uuid4()))
        self.state.set('budget_deferrals', deferrals)
        self.state.set('selected_sessions', selected_sessions)
        self.state.set('last_pass_at', now())
        self.state.set('last_error', next((r['error'] for r in results if 'error' in r), None))
        return {'device_id': self.state.get('device_id'), 'sessions': results,
                'synced': sum(r['status'] == 'synced' for r in results),
                'deferred': sum(r['status'] == 'deferred' for r in results),
                'errors': sum(r['status'] == 'error' for r in results),
                'pending': sum(r['status'] != 'synced' for r in results)}

    def capture(self, item):
        key = item.get('file_key')
        if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z0-9._-]{1,128}', key) or key in ('.', '..'):
            raise SyncError('invalid_file_key')
        length = item.get('complete_length')
        if type(length) is not int or length < 0 or item.get('mode') not in ('append', 'rewrite'):
            raise SyncError('invalid_provider_inventory')
        try:
            fd = open_read(item['path'])
        except OSError:
            raise SyncError('source_unavailable') from None
        tmp_fd, temporary = tempfile.mkstemp(prefix='raw-', dir=self.spool)
        protect_fd(tmp_fd)
        h = hashlib.sha256()
        try:
            with os.fdopen(fd, 'rb') as source, os.fdopen(tmp_fd, 'wb') as target:
                info = os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size < length:
                    raise SyncError('source_changed')
                left = length
                while left:
                    check_work()
                    data = source.read(min(1024 * 1024, left))
                    check_work(len(data))
                    if not data:
                        raise SyncError('source_changed')
                    target.write(data); h.update(data); left -= len(data)
                target.flush()
            if h.hexdigest() != item['sha256']:
                raise SyncError('source_changed')
            return {**item, 'spool': temporary, 'identity': [info.st_dev, info.st_ino]}
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise

    def check_sources(self, files):
        for item in files:
            try:
                fd = open_read(item['path'])
                with os.fdopen(fd, 'rb') as source:
                    info = os.fstat(source.fileno())
                    if [info.st_dev, info.st_ino] != item['identity'] or info.st_size < item['complete_length']:
                        raise SyncError('source_changed')
                    h = hashlib.sha256(); left = item['complete_length']
                    while left:
                        check_work()
                        data = source.read(min(left, 1024 * 1024))
                        check_work(len(data))
                        if not data: raise SyncError('source_changed')
                        h.update(data); left -= len(data)
                if h.hexdigest() != item['sha256']:
                    raise SyncError('source_changed')
            except OSError:
                raise SyncError('source_changed') from None

    def build_view(self, provider, native_id, local, files, *, pages=None):
        view = local.setdefault('view', {})
        view.setdefault('generation', str(uuid.uuid4()))
        position, sequence = view.get('position'), view.get('last_seq', 0)
        lengths = {f['file_key']: f['complete_length'] for f in files}
        snapshots = {f['file_key']: {'file_key': f['file_key'], 'length': f['complete_length'],
                                    'sha256': f['sha256']} for f in files}
        if pages is None: pages = []
        resets = 0
        def bind_sources(page):
            anchors = page.get('source_files', [page.get('source_file')])
            if not isinstance(anchors, list) or not anchors:
                raise SyncError('source_changed')
            keys = set()
            for anchor in anchors:
                if (not isinstance(anchor, dict) or anchor.get('file_key') in keys or
                        snapshots.get(anchor.get('file_key')) != anchor):
                    raise SyncError('source_changed')
                keys.add(anchor['file_key'])
            if (provider == 'antigravity' or provider == 'codex' and len(files)>1) and ('source_files' not in page or keys != set(snapshots)):
                raise SyncError('source_changed')
            if page.get('source_file') is not None and page['source_file'] not in anchors:
                raise SyncError('source_changed')
        for _ in range(100000):
            check_work()
            page = self.providers.view_records(provider, native_id, position=position, limit=100)
            bind_sources(page)
            if page.get('reset_required'):
                if resets: raise SyncError('source_changed')
                for p in pages: Path(p).unlink(missing_ok=True)
                pages.clear(); resets += 1; position = None; sequence = 0
                view.update(generation=str(uuid.uuid4()), position=None, last_seq=0)
                continue
            records = page.get('records')
            if not isinstance(records, list) or len(records) > 100:
                raise SyncError('invalid_provider_view')
            eligible = []
            for record in records:
                offset = record.get('raw_offset') or {}
                value = offset.get('byte_offset', offset.get('offset'))
                if offset.get('file_key') not in lengths or type(value) is not int or value < 0:
                    raise SyncError('invalid_provider_offset')
                if value >= lengths[offset['file_key']]:
                    break
                eligible.append(record)
            bounded_at_snapshot = len(eligible) < len(records)
            if bounded_at_snapshot:
                if not eligible: break
                page = self.providers.view_records(provider, native_id, position=position, limit=len(eligible))
                bind_sources(page)
                if page.get('reset_required') or page.get('records') != eligible:
                    raise SyncError('source_changed')
            if not eligible: break
            wire = []
            for record in eligible:
                if (not isinstance(record.get('text'), str) or len(record['text']) > 16000 or
                        record.get('role') not in ('user','assistant','system','tool') or
                        record.get('kind') not in ('text','tool_call','tool_result','image','document','notice')):
                    raise SyncError('invalid_provider_view')
                normalized = dict(record)
                if type(record.get('seq')) is not int or record['seq'] != sequence + 1:
                    raise SyncError('invalid_provider_sequence')
                sequence += 1; normalized['seq'] = sequence
                offset = dict(record['raw_offset'])
                if 'byte_offset' in offset: offset['offset'] = offset.pop('byte_offset')
                normalized['raw_offset'] = offset
                wire.append(normalized)
            fd, name = tempfile.mkstemp(prefix='view-', dir=self.spool)
            protect_fd(fd)
            with os.fdopen(fd, 'w') as target:
                json.dump({'records': wire, 'position': page['position']}, target, separators=(',', ':'))
            pages.append(name); position = page['position']
            if bounded_at_snapshot or page.get('complete', False): break
        else:
            raise SyncError('view_page_budget_exceeded')
        return pages, sequence

    def sync_session(self, provider, native_id, metadata):
        if provider in ('codex', 'claude'):
            with sync_native_lock(provider, native_id):
                return self._sync_session(provider, native_id, metadata)
        return self._sync_session(provider, native_id, metadata)

    def _sync_session(self, provider, native_id, metadata):
        from csl_sync_writer import write_headers
        writer_headers = (write_headers(self.state, provider, native_id, self.registry)
                          if provider in ('codex', 'claude') else {})
        local = self.state.session(provider, native_id)
        paired_revisions = None
        if getattr(self.providers, 'pair_view_revisions', False) is True:
            paired_revisions = local.get('view', {}).get('source_revisions',
                {key: value['revision'] for key, value in local.get('files', {}).items()})
        local.update(status='syncing', last_error=None)
        files, pages = [], []
        try:
            inventory = self.providers.raw_files(provider, native_id)
            if not inventory: raise SyncError('source_incomplete')
            seen = set()
            for item in inventory:
                if item.get('file_key') in seen: raise SyncError('duplicate_file_key')
                maximum = getattr(self, 'limits', {}).get('max_file_bytes')
                if type(maximum) is int and item.get('complete_length', 0) > maximum:
                    raise SyncError('limit_exceeded', status=413)
                seen.add(item.get('file_key')); files.append(self.capture(item))
            pages, last_seq = self.build_view(provider, native_id, local, files, pages=pages)
            self.check_sources(files)
            # Detect newly appearing/disappearing companions as well as changed
            # bytes. A DB-only fence cannot detect a WAL-only transaction.
            def signature(rows):
                return {row['file_key']: (row['mode'], row['complete_length'], row['sha256']) for row in rows}
            refreshed = self.providers.raw_files(provider, native_id)
            if len(refreshed) != len(files) or signature(refreshed) != signature(files):
                raise SyncError('source_changed')
            planned = []
            for item in files:
                key = item['file_key']; previous = local.setdefault('files', {}).get(key, {})
                offset = previous.get('offset', 0)
                reuse = previous and previous.get('identity') == item['identity'] and previous.get('mode') == item['mode']
                if item['mode'] == 'rewrite':
                    reuse = reuse and previous.get('sha256') == item['sha256'] and previous.get('length') == item['complete_length']
                else:
                    reuse = (reuse and item['complete_length'] >= previous.get('length', 0) and
                             offset <= item['complete_length'] and prefix(item['spool'], offset) == previous.get('offset_sha256', EMPTY_HASH))
                if not reuse:
                    previous = {'revision': str(uuid.uuid4()), 'offset': 0, 'offset_sha256': EMPTY_HASH}
                previous.update(identity=item['identity'], mode=item['mode'], length=item['complete_length'], sha256=item['sha256'])
                local['files'][key] = previous
                planned.append({'file_key': key, 'role': item['role'], 'mode': 'replace' if item['mode'] == 'rewrite' else 'append',
                                'revision': previous['revision'], 'length': item['complete_length'], 'sha256': item['sha256']})
            local['files'] = {key: value for key, value in local['files'].items() if key in seen}
            if paired_revisions is not None:
                revisions = {item['file_key']: item['revision'] for item in planned}
                if paired_revisions != revisions:
                    # Replacement bytes invalidate even an unchanged or empty view.
                    # Bind the generation to the durable pre-write delivery plan,
                    # not a provider-local capture checkpoint or a successful ACK.
                    for page in pages: Path(page).unlink(missing_ok=True)
                    pages = []
                    local['view'].update(generation=str(uuid.uuid4()), position=None, last_seq=0)
                    pages, last_seq = self.build_view(provider, native_id, local, files, pages=pages)
                    self.check_sources(files)
                    refreshed = self.providers.raw_files(provider, native_id)
                    if len(refreshed) != len(files) or signature(refreshed) != signature(files):
                        raise SyncError('source_changed')
                local['view']['source_revisions'] = revisions
            package = self.providers.package_descriptor(provider, native_id)
            if isinstance(package, dict) and package.get('available') and {m['file_key'] for m in package.get('members', [])} != seen:
                raise SyncError('source_changed')
            if isinstance(package, dict) and isinstance(package.get('manifest'), dict):
                local.setdefault('package_created_at', now())
                package = {**package, 'manifest': {**package['manifest'], 'created_at': local['package_created_at']}}
            snapshot = {'files': planned, 'view': {'generation': local['view']['generation'], 'last_seq': last_seq}, 'package': package}
            path = '/sessions/' + segment(provider) + '/' + segment(native_id)
            body = {k: metadata.get(k) for k in ['title','cwd','repository','created_at','updated_at','model','record_count','byte_count','parent','origin','state']}
            if metadata.get('title_policy_version') == 1:
                body['title_policy_version'] = 1
            binding_revision = ''
            if self.state.get('settings', {}).get('kind') == 'workload':
                host_id = metadata.get('host_id')
                if host_id is not None:
                    body['host_id'] = host_id
                if host_id is None or body['cwd'] is None:
                    del body['cwd']
                live_binding = [host_id, body.get('cwd')]
                if local.get('live_binding', [None, None]) != live_binding:
                    # Clearing a binding must not replay an older unbound snapshot.
                    local.update(live_binding=live_binding, live_binding_revision=str(uuid.uuid4()))
                binding_revision = local.get('live_binding_revision', '')
            captured_bytes = sum(f['complete_length'] for f in files)
            if body['byte_count'] != captured_bytes:
                raise SyncError('source_changed')  # Ask the provider for a fresh consistent inventory next pass.
            body['byte_count'] = captured_bytes
            body.update(snapshot, device_id=self.state.get('device_id'))
            # The registry binds snapshot_id to the WHOLE input, not just files
            # and views. Version the identity so legacy inventory-only IDs cannot
            # remain poisoned after a metadata-only transition or lost response.
            snapshot_id = str(uuid.uuid5(uuid.NAMESPACE_URL,
                'csl-sync-snapshot-v2' + path + '/' + digest(body) + binding_revision))
            body['snapshot_id'] = snapshot_id
            local.update(snapshot_id=snapshot_id, status='syncing')
            self.state.save_session(provider, native_id, local)  # Fixed before the first remote write.
            put_headers = writer_headers
            if provider in ('codex', 'claude'):
                # R9-11: this collector records a writer the registry hands it.
                put_headers = {**writer_headers, 'X-Vitral-Writer-Adopt': '1'}
            response = self.registry.call('PUT', path, body=body, headers=put_headers, key=digest(body))
            if not writer_headers and provider in ('codex', 'claude'):
                # R9-11: a takeover from a removed device makes this device the
                # writer; record it so the rest of this pass and later passes write as it.
                from csl_sync_writer import adopt_registry_writer
                writer_headers = adopt_registry_writer(self.state, self.registry, provider, native_id, local,
                                                       response) or writer_headers
            remote_files, cursor = {}, None
            for _ in range(10000):
                suffix = '/files?limit=100' + ('&cursor=' + urllib.parse.quote(cursor, safe='') if cursor else '')
                remote = self.registry.call('GET', path + suffix)
                if not isinstance(remote.get('items'), list): raise SyncError('invalid_server_response')
                remote_files.update({(r['file_key'], r['revision']): r for r in remote.get('items', [])})
                next_cursor = remote.get('next_cursor')
                if not next_cursor: break
                if not isinstance(next_cursor, str) or next_cursor == cursor:
                    raise SyncError('invalid_server_cursor')
                cursor = next_cursor
            else:
                raise SyncError('registry_page_budget_exceeded')
            for item in files:
                checkpoint = local['files'][item['file_key']]
                self.upload(path, item, checkpoint, remote_files.get((item['file_key'], checkpoint['revision'])),
                            on_progress=lambda: self.state.save_session(provider, native_id, local), writer_headers=writer_headers)
                self.state.save_session(provider, native_id, local)
            view_batch = [time.monotonic(), 0]
            for page_path in pages:
                page = json.loads(Path(page_path).read_text())
                payload = {'generation': local['view']['generation'], 'first_seq': page['records'][0]['seq'], 'records': page['records']}
                check_work(len(json.dumps(payload).encode()))
                self.registry.call('PUT', path + '/view', body=payload, headers=writer_headers, key=digest(payload))
                local['view'].update(position=page['position'], last_seq=page['records'][-1]['seq'])
                self.state.save_session(provider, native_id, local)
                callback = getattr(self.registry, 'view_acknowledged', None)
                if callback is not None: callback(path, local['view'])
                # .63 (Cold1217, DEV registry log): a 500 MB conversation's view
                # took ~2.5 s a page for over an hour, and no page counted as
                # progress, so queued saves and Resumes waited out passes of
                # 16+ min. Stored pages count as progress per batch (30 s or
                # VIEW_PROGRESS_PAGES): requests get in, yet a pass resuming a
                # view (which first re-reads the whole file) still sends many
                # pages (cl-verify). The next pass goes on from the position.
                view_batch[1] += 1
                if view_batch[1] >= VIEW_PROGRESS_PAGES or time.monotonic() - view_batch[0] >= VIEW_PROGRESS_SECONDS:
                    note_progress('view page stored')
                    view_batch[:] = [time.monotonic(), 0]
                else:
                    mark_activity('view page stored')
            local.update(status='synced', last_synced_at=now(), last_error=None)
            local.pop('staged', None)
            local['verified_cache'] = getattr(self.providers, 'verified_cache', lambda *a: None)(provider, native_id)
            self.state.save_session(provider, native_id, local)
            if writer_headers and self.on_writer_synced is not None:
                self.on_writer_synced(self.state, self.registry, provider, native_id)
        except (SyncError, PassYield):
            self.state.save_session(provider, native_id, local)
            raise
        except OSError:
            raise SyncError('source_unavailable') from None
        finally:
            for item in files: Path(item['spool']).unlink(missing_ok=True)
            for page in pages: Path(page).unlink(missing_ok=True)

    def upload(self, path, item, checkpoint, remote, *, on_progress=lambda: None, writer_headers=None):
        offset = remote.get('length', 0) if remote else 0
        if type(offset) is not int or not 0 <= offset <= item['complete_length']:
            checkpoint.update(revision=str(uuid.uuid4()), offset=0, offset_sha256=EMPTY_HASH)
            raise SyncError('remote_prefix_mismatch')
        if remote and prefix(item['spool'], offset) != remote.get('sha256'):
            checkpoint.update(revision=str(uuid.uuid4()), offset=0, offset_sha256=EMPTY_HASH)
            raise SyncError('remote_prefix_mismatch')
        h = hashlib.sha256()
        checkpoint.update(offset=offset, offset_sha256=remote['sha256'] if remote else EMPTY_HASH)
        on_progress()
        with open(item['spool'], 'rb') as source:
            left = offset
            while left:
                check_work()
                part = source.read(min(left, 1024 * 1024))
                check_work(len(part))
                if not part: raise SyncError('source_changed')
                h.update(part); left -= len(part)
            empty = item['complete_length'] == 0 and not remote
            while offset < item['complete_length'] or empty:
                check_work()
                data = source.read(min(self.chunk_size, item['complete_length'] - offset))
                check_work(len(data))
                end = offset + len(data)
                headers = {**(writer_headers or {}), 'X-Start': str(offset), 'X-End': str(end), 'X-Content-SHA256': hashlib.sha256(data).hexdigest()}
                if offset: headers['X-Prefix-SHA256'] = h.hexdigest()
                suffix = '/files/' + segment(item['file_key']) + '/content?' + urllib.parse.urlencode({
                    'revision': checkpoint['revision'], 'mode': 'replace' if item['mode'] == 'rewrite' else 'append'})
                key = digest({'path': path, 'revision': checkpoint['revision'], 'file_key': item['file_key'],
                              'mode': item['mode'], 'prefix': headers.get('X-Prefix-SHA256'),
                              'start': offset, 'end': end, 'sha256': headers['X-Content-SHA256']})
                try:
                    callback = getattr(self.registry, 'upload_planned', None)
                    if callback is not None: callback(path, item['file_key'], checkpoint['revision'], offset, end, h.hexdigest())
                    receipt = self.registry.call('PUT', path + suffix, binary=data, headers=headers, key=key)
                except SyncError as error:
                    if error.code == 'prefix_mismatch':
                        checkpoint.update(revision=str(uuid.uuid4()), offset=0, offset_sha256=EMPTY_HASH)
                    raise
                h.update(data)
                if receipt.get('length') != end or receipt.get('sha256') != h.hexdigest() or receipt.get('revision') != checkpoint['revision']:
                    raise SyncError('upload_receipt_mismatch')
                offset = end; empty = False
                checkpoint.update(offset=offset, offset_sha256=h.hexdigest())
                on_progress()
                note_progress()  # a part is stored: a queued request may go first
                callback = getattr(self.registry, 'content_acknowledged', None)
                if callback is not None: callback(path, item['file_key'], checkpoint)
