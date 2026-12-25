"""Private, single-client rendezvous with the continuously locked watch supervisor.

The queue is not an operation journal. An unknown worker outcome is recovered
only through the operation's durable intent and exact Registry readback.
"""
from csl_sync_fs import NO_WINDOW
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid

from csl_sync_state import SyncError, exclusive, exclusive_wait, private_json, read_private_json

QUEUE_SECONDS = 60
WORKER_SECONDS = 120
MAX_WIRE = 16 * 1024
QUEUE_LOCK_WAIT = 5
# .54 (Cold1217): a writer stage, launch or cancel waits this long for the one
# client slot instead of failing at once as busy while another session's copy
# uploads; a copy uploads in slices of about UPLOAD_SLICE_SECONDS. Workspace
# pushes still fail at once: the Host sends them again, so the waiting writer
# action gets the slot between slices.
CLIENT_LOCK_WAIT = 20


def client_slot(directory, request):
    """The one client slot: a workspace push fails at once as busy (the Host
    sends it again); every other writer action waits up to CLIENT_LOCK_WAIT.
    .63 (Cold1217): a waiting writer action goes first by rule. While it
    waits it leaves a marker naming its live process, and a workspace push
    that finds one answers busy without taking the slot, so back-to-back
    publishes can never keep a Resume, move or release waiting."""
    if workspace_request(request) and 'manifest_id' not in request:
        if writer_waiting(directory):
            raise SyncError('collector_busy', retryable=True)
        return exclusive(directory, 'client.lock')
    return waiting_writer(directory)


WAITERS = 'waiters'


@contextmanager
def waiting_writer(directory):
    from csl_sync_watch import process_birth
    marker = None
    try:
        birth = process_birth(os.getpid())
        if birth:
            waiters = directory / WAITERS
            waiters.mkdir(mode=0o700, exist_ok=True)
            marker = waiters / (str(uuid.uuid4()) + '.json')
            private_json(marker, {'pid': os.getpid(), 'birth': birth})
    except (OSError, SyncError):
        marker = None  # no marker: the action still waits as before
    try:
        with exclusive_wait(directory, 'client.lock', CLIENT_LOCK_WAIT):
            remove_marker(marker)
            marker = None
            yield
    finally:
        remove_marker(marker)


def remove_marker(marker):
    if marker is not None:
        try: marker.unlink()
        except OSError: pass


def writer_waiting(directory):
    """A live writer action is waiting for the slot (a dead one's marker is ignored)."""
    from csl_sync_watch import process_birth
    try:
        entries = list((directory / WAITERS).iterdir())
    except OSError:
        return False
    # Every marker is read (a waiter only marks itself while it waits, so there
    # are few); one of a killed waiter is removed here.
    for path in entries:
        if not path.name.endswith('.json') or path.is_symlink():
            continue
        try:
            value = read_private_json(path)
        except (OSError, SyncError, ValueError):
            continue
        if (isinstance(value, dict) and type(value.get('pid')) is int and value.get('birth')
                and process_birth(value['pid']) == value['birth']):
            return True
        remove_marker(path)
    return False


def withdraw_request(directory, invocation):
    """Takes a queued request back while the worker has not claimed it."""
    with queue_lock(directory):
        current = read_private_json(directory / 'request.json')
        if current and current.get('invocation') == invocation:
            (directory / 'request.json').unlink()
            return True
    return False


def queued_kind(directory):
    """What waits in the queue for the pass to give way: URGENT for a writer
    action, True for a workspace push, False for nothing."""
    from csl_sync_fs import URGENT
    path = directory / 'request.json'
    if not path.exists():
        return False
    try:
        value = read_private_json(path)
    except (OSError, SyncError, ValueError):
        return True
    request = value.get('request') if isinstance(value, dict) else None
    return True if workspace_request(request) else URGENT


def queue_lock(directory):
    """queue.lock guards only a rename or one small file write. A client that
    finds it held by the watcher's claim (or another cleanup) waits briefly
    instead of failing as busy; the client lock still admits one client."""
    return exclusive_wait(directory, 'queue.lock', QUEUE_LOCK_WAIT)


def encoded(value):
    try:
        raw = json.dumps(value, separators=(',', ':'), allow_nan=False).encode('utf-8')
        if len(raw) > MAX_WIRE: raise ValueError()
        return raw
    except (ValueError, UnicodeError, TypeError):
        raise SyncError('invalid_standalone_writer_request') from None


def read_wire(stream):
    from csl_canonical import strict_json
    try:
        raw = stream.read(MAX_WIRE + 1)
        if len(raw) > MAX_WIRE: raise ValueError()
        value = strict_json(raw)
        if not isinstance(value, dict): raise ValueError()
        return value
    except (ValueError, UnicodeError, TypeError):
        raise SyncError('invalid_standalone_writer_request') from None


def owner_matches(state, expected):
    from csl_sync_watch import watch_identity
    return expected is not None and watch_identity(state) == expected


def valid_envelope(state, value):
    """Check the original client and watcher incarnations before dispatch."""
    from csl_sync_watch import process_birth
    try:
        if (set(value) != {'invocation', 'owner', 'client', 'deadline', 'request'} or
                str(uuid.UUID(value['invocation'])) != value['invocation'] or
                type(value['deadline']) not in (int, float) or not math.isfinite(value['deadline']) or
                not time.monotonic() < value['deadline'] <= time.monotonic() + QUEUE_SECONDS or
                not owner_matches(state, value['owner']) or
                set(value['client']) != {'pid', 'birth'} or not value['client']['birth'] or
                process_birth(value['client']['pid']) != value['client']['birth']):
            return False
        encoded(value)
        return True
    except (ValueError, TypeError, KeyError, AttributeError):
        return False


def submit(state, request):
    """No direct execution fallback, including when the watcher disappears."""
    from csl_sync_watch import process_birth
    expected = {'pid': request['expected_watch_pid'], 'birth': request['expected_watch_birth']}
    if not owner_matches(state, expected): raise SyncError('writer_watch_changed')
    client = {'pid': os.getpid(), 'birth': process_birth(os.getpid())}
    if not client['birth']: raise SyncError('writer_watch_changed')
    directory = state.root / 'writer-mutation'
    try:
        with client_slot(directory, request):
            invocation = str(uuid.uuid4())
            envelope = dict(invocation=invocation, owner=expected, client=client,
                            deadline=time.monotonic() + QUEUE_SECONDS, request=request)
            encoded(envelope)
            if not owner_matches(state, expected): raise SyncError('writer_watch_changed')
            with queue_lock(directory):
                private_json(directory / 'request.json', envelope)
            # The worker has its own bounded deadline; a caller timeout is never
            # permission to manufacture another operation UUID.
            deadline = time.monotonic() + QUEUE_SECONDS + WORKER_SECONDS + 10
            while time.monotonic() < deadline:
                # .63 (Cold1217 R1): a push still waiting for its turn holds
                # the client slot; a Resume, move or release waiting for that
                # slot goes first. A push the worker already claimed finishes.
                if workspace_request(request) and writer_waiting(directory) and \
                        withdraw_request(directory, invocation):
                    raise SyncError('collector_busy', retryable=True)
                result = read_private_json(directory / 'result.json')
                if result and result.get('invocation') == invocation:
                    if set(result) != {'invocation', 'result'}: raise SyncError('writer_outcome_unknown', retryable=True)
                    answer = result['result']
                    if not isinstance(answer, dict): raise SyncError('writer_outcome_unknown', retryable=True)
                    if set(answer) == {'error', 'retryable'}:
                        code = answer['error']
                        if not isinstance(code, str) or not re.fullmatch(r'[a-z0-9_]{1,64}', code):
                            raise SyncError('writer_outcome_unknown', retryable=True)
                        raise SyncError(code, retryable=answer['retryable'] is True)
                    from csl_sync_host_binding import queued as host_binding_request
                    from csl_standalone_cancel import queued as cancel_request
                    if host_binding_request(request):
                        from csl_sync_host_binding import validate_response
                    elif cancel_request(request):
                        from csl_standalone_cancel import validate_response
                    elif workspace_request(request):
                        from csl_workspace_response import validate as validate_response
                    else:
                        from csl_standalone_writer import validate_response
                    return validate_response(request, answer)
                if not owner_matches(state, expected):
                    raise SyncError('writer_outcome_unknown', retryable=True)
                time.sleep(0.1)
            raise SyncError('writer_outcome_unknown', retryable=True)
    except SyncError as error:
        if error.code == 'collector_busy':
            raise SyncError('writer_request_busy', retryable=True) from None
        raise
    finally:
        # Cleanup shares the publication/claim lock: an invocation comparison
        # and unlink can never straddle a successor's publication.
        try:
            cleanup_request(directory, locals().get('invocation'))
        except (OSError, SyncError):
            pass


def cleanup_request(directory, invocation):
    with queue_lock(directory):
        current = read_private_json(directory / 'request.json')
        if invocation and current and current.get('invocation') == invocation:
            (directory / 'request.json').unlink(missing_ok=True)



def run_worker(state, fd, envelope):
    """Only this fixed worker inherits the profile lock; parse bounded output."""
    from csl_sync_fs import WINDOWS
    from csl_sync_watch import LOCK_ENV
    command = [sys.executable, '-E', str(Path(__file__).resolve()), '--worker', str(state.root)]
    env = dict(os.environ)
    options = {}
    if WINDOWS:
        import msvcrt
        handle = msvcrt.get_osfhandle(fd)
        env[LOCK_ENV] = str(handle)
        options['startupinfo'] = subprocess.STARTUPINFO(lpAttributeList={'handle_list': [handle]})
        os.set_handle_inheritable(handle, True)
    else:
        env[LOCK_ENV] = str(fd)
        options.update(pass_fds=(fd,), start_new_session=True)
    with tempfile.TemporaryFile() as output:
        try:
            child = subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=output,
                                     stderr=subprocess.DEVNULL, **options, creationflags=NO_WINDOW)
        finally:
            if WINDOWS: os.set_handle_inheritable(handle, False)
        try:
            child.communicate(encoded(envelope), timeout=WORKER_SECONDS)
            output.seek(0)
            value = read_wire(output)
            if child.returncode: raise SyncError('writer_outcome_unknown', retryable=True)
            return value
        except (subprocess.TimeoutExpired, OSError, SyncError):
            return {'error': 'writer_outcome_unknown', 'retryable': True}
        finally:
            if child.poll() is None:
                child.terminate()
                try: child.wait(timeout=5)
                except subprocess.TimeoutExpired: child.kill(); child.wait()


def serve(state, fd):
    """Called only between passes while the supervisor owns collector.lock."""
    directory = state.root / 'writer-mutation'
    # Atomically detach the queue slot under the same short lock used by
    # publishers and cleanup. Only this unique claimed path is read/unlinked.
    claimed = directory / ('claimed-' + str(uuid.uuid4()) + '.json')
    try:
        with exclusive(directory, 'queue.lock'):
            try:
                (directory / 'request.json').rename(claimed)
            except FileNotFoundError:
                return False
        try:
            value = read_private_json(claimed)
        finally:
            claimed.unlink(missing_ok=True)
        if value is None or not valid_envelope(state, value): return False
    except (SyncError, OSError, ValueError):
        return False
    try:
        result = run_worker(state, fd, value)
    except OSError:
        result = {'error': 'writer_outcome_unknown', 'retryable': True}
    try:
        private_json(directory / 'result.json', {'invocation': value['invocation'], 'result': result})
    except (SyncError, OSError):
        # The durable operation journal, rather than delivery of this reply,
        # determines recovery. Keep the watch service alive on delivery loss.
        pass
    return True


def worker(root):
    from csl_sync_state import State
    from csl_sync_watch import LOCK_ENV, pass_lock
    if LOCK_ENV not in os.environ: raise SyncError('invalid_pass_lock')
    state = State(root)
    request = None
    try:
        envelope = read_wire(sys.stdin.buffer)
        with pass_lock(state.root):
            if not valid_envelope(state, envelope): raise SyncError('writer_watch_changed')
            raw_request = envelope['request']
            from csl_sync_host_binding import queued as host_binding_request
            from csl_standalone_cancel import queued as cancel_request
            if host_binding_request(raw_request):
                from csl_sync_host_binding import validate_queued, execute
                request = validate_queued(raw_request)
            elif cancel_request(raw_request):
                from csl_standalone_cancel import validate, execute
                request = validate(raw_request)
            elif workspace_request(raw_request):
                from csl_workspace import validate_push, validate_fetch
                from csl_workspace_worker import execute
                request = (validate_fetch if 'manifest_id' in raw_request else validate_push)(raw_request)
            else:
                from csl_standalone_writer import validate, execute
                request = validate(raw_request)
            if envelope['owner'] != {'pid': request['expected_watch_pid'], 'birth': request['expected_watch_birth']}:
                raise SyncError('writer_watch_changed')
            result = execute(state, request)
        print(json.dumps(result, separators=(',', ':')), flush=True)
    except SyncError as error:
        if request is not None and workspace_request(request):
            from csl_workspace_response import failure
            answer = failure(request, error)
        elif request is not None and error.code == 'native_return_conflict':
            from csl_standalone_writer import return_failure
            try:
                answer = return_failure(state, request)
            except SyncError as refusal:
                answer = {'error': refusal.code, 'retryable': refusal.retryable}
        else:
            answer = {'error': error.code, 'retryable': error.retryable}
        print(json.dumps(answer), flush=True)
    finally:
        state.close()


def workspace_request(request):
    """Distinct closed schemas; no caller-selected worker or executable."""
    from csl_workspace import PUSH_FIELDS
    return isinstance(request, dict) and set(request) in (
        PUSH_FIELDS, PUSH_FIELDS | {'manifest_id', 'source_generation'})


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] != '--worker': raise SystemExit(1)
    try: worker(Path(sys.argv[2]))
    except (SyncError, OSError, ValueError): raise SystemExit(1) from None
