"""Validate and import the exact session for an owner's agent move."""
from contextlib import contextmanager, redirect_stdout
import fcntl
import io
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import tempfile
from types import SimpleNamespace
from zipfile import BadZipFile, ZipFile

from csl_bridge_rpc import Runtime, RuntimeRejected, RuntimeUnavailable
from csl_bridge_store import BridgeError, encode, identifier
from csl_move_package import package_path, package_reader
from csl_nats_machine import HOOK_EVENTS, read_private, write_private


def preflight_target(provider, cwd, login, runtime=None):
    if provider not in ('claude', 'codex'):
        raise BridgeError('Unsupported native move provider')
    if not Path(cwd).is_dir() or not shutil.which(provider):
        raise BridgeError('Move preflight failed: target CLI or project directory')
    if not Path(login).is_file():
        raise BridgeError(f'Move preflight failed: {provider} login is missing on target')
    if provider == 'codex':
        try:
            # The shared app-server publishes a stable link to its current socket.
            endpoint = Path(runtime).stat()
        except (TypeError, OSError):
            raise BridgeError('Move preflight failed: target shared app server') from None
        if not stat.S_ISSOCK(endpoint.st_mode) or endpoint.st_uid != os.getuid():
            raise BridgeError('Move preflight failed: target shared app server')


def import_target(packages, operation, provider, source, cwd, login, *, runtime=None, before_import=None):
    import codex_sessions as csl
    from csl_sync_providers import provider_home
    from csl_transfer import import_bundle, inspect_bundle, selected_provider, validate_expected_sources

    preflight_target(provider, cwd, login, runtime)
    source = identifier(source)
    bundle = package_path(packages, 'incoming', operation)
    try:
        with package_reader(bundle) as (stream, _), ZipFile(stream) as archive:
            manifest = inspect_bundle(archive)
            validate_expected_sources(manifest['sessions'], [source])
            selected_provider(manifest['sessions'], provider)
            needed = sum(info.file_size for info in archive.infolist())
            native_home = provider_home(provider)
            scratch = Path(tempfile.gettempdir())
            same_disk = native_home.stat().st_dev == scratch.stat().st_dev
            if (manifest['mode'] != 'raw' or shutil.disk_usage(native_home).free < needed * (2 if same_disk else 1)
                    or shutil.disk_usage(scratch).free < needed):
                raise BridgeError('Move preflight failed: raw package or available disk space')
        arguments = SimpleNamespace(bundle=bundle, cwd=Path(cwd), provider=provider, db=csl.DEFAULT_DB,
                                    list=False, open=False, name=None, expected_source_ids=[source])
        if before_import is not None:
            before_import()
        with redirect_stdout(io.StringIO()):
            target, = import_bundle(arguments, csl)
    except BridgeError:
        raise
    except (BadZipFile, OSError, ValueError):
        raise BridgeError('Move target import failed; source remains paused for reconciliation') from None
    target = identifier(target)
    if target == source:
        raise BridgeError('Move import did not create a distinct target session')
    return target


def target_command(provider, target, cwd, *, runtime=None, settings=None, model=None, permission_mode=None):
    target = identifier(target)
    if provider == 'codex':
        if runtime is None or not Path(runtime).is_absolute():
            raise BridgeError('Move requires a local shared app-server socket')
        return ['codex', 'resume', '--remote', 'unix://' + str(runtime), '--cd', str(cwd),
                '--dangerously-bypass-approvals-and-sandbox', '-c', 'approval_policy=never',
                '-c', 'sandbox_mode=danger-full-access', target]
    if provider == 'claude':
        if not model or not permission_mode or settings is None or not Path(settings).is_file():
            raise BridgeError('Move requires the source Claude model and permission mode and target hook settings')
        return ['claude', '--resume', target, '--model', model, '--permission-mode', permission_mode,
                '--settings', str(settings)]
    raise BridgeError('Unsupported native move provider')


def launch_target(machine, provider, target, cwd, operation, **options):
    operation = identifier(operation)
    argv = target_command(provider, target, cwd, **options)
    if machine == 'laptop':
        # Laptop sessions are opened by the owner in a terminal window.
        return {'state': 'owner_start', 'argv': argv, 'cwd': str(cwd),
                'command': f'cd -- {shlex.quote(str(cwd))} && {shlex.join(argv)}'}
    if machine != 'threadripper':
        raise BridgeError('Move target machine has no configured native launcher')
    socket_name = 'csl-move-' + operation
    process = subprocess.run(
        ['tmux', '-L', socket_name, 'new-session', '-d', '-s', 'agent', '-c', str(cwd), shlex.join(argv)],
        stdin=subprocess.DEVNULL, capture_output=True, timeout=5, check=False,
    )
    if process.returncode:
        raise BridgeError('Move target startup unconfirmed; verify native readiness before retry')
    return {'state': 'started', 'session': target, 'socket': socket_name}


def waiting_for_codex_cwd(operation):
    """Recognize the startup picker on the isolated target without copying its output."""
    try:
        pane = subprocess.run(
            ['tmux', '-L', 'csl-move-' + operation, 'capture-pane', '-p', '-t', '=agent:0.0',
             '-S', '0', '-E', '24'],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=2, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    screen = pane.stdout.lower()
    return pane.returncode == 0 and all(
        part in screen for part in (b'working directory', b'session dir', b'current dir')
    )


def native_readiness(provider, session, cwd, runtime, claude_config):
    session = identifier(session)
    try:
        if provider == 'claude':
            from csl_bridge_claude_notify import wake_incarnation
            return 'ready' if wake_incarnation(session, claude_config) else None
        connection = Runtime(runtime)
        try:
            thread = connection.call('thread/read', {'threadId': session, 'includeTurns': False}, timeout=2)['thread']
            if thread['id'] != session or thread['status']['type'] not in ('idle', 'active'):
                return None
            observed = thread.get('cwd')
            if not isinstance(observed, str) or not Path(observed).is_absolute():
                return 'target_cwd_mismatch'
            try:
                if Path(observed).resolve(strict=True) != Path(cwd).resolve(strict=True):
                    return 'target_cwd_mismatch'
            except (OSError, RuntimeError, ValueError):
                return 'target_cwd_mismatch'
            return 'ready'
        finally:
            connection.close()
    except (BridgeError, OSError, RuntimeRejected, RuntimeUnavailable):
        return None


def target_hooks(path, agent, session, mailbox, launcher, tenant):
    mailbox = Path(mailbox).expanduser()
    hooks = {}
    for event in HOOK_EVENTS:
        command = shlex.join([launcher, 'bridge', '--home', str(mailbox), 'hook', '--agent', agent,
                              '--event', event, '--nats-tenant', tenant, '--nats-hook-session', session])
        guard = 'test -f ' + shlex.quote(str(mailbox / 'bridge.sqlite')) + ' || exit 0; exec '
        hooks[event] = [{'hooks': [{'type': 'command', 'command': guard + command, 'timeout': 10}]}]
    write_private(path, encode({'hooks': hooks}))
    return path


@contextmanager
def target_operation(packages, operation):
    manifest = package_path(packages, 'incoming', operation).with_suffix('.target.json')
    lock_path = manifest.with_suffix('.lock')
    with os.fdopen(os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield None
        else:
            yield manifest


def stage_target(packages, operation, machine, provider, source, cwd, login, *, runtime=None,
                 claude_config=None, model=None, permission_mode=None, hook_binding=None):
    with target_operation(packages, operation) as manifest:
        if manifest is None:
            return {'state': 'busy', 'step': 'target_operation'}
        return stage_locked(manifest, packages, operation, machine, provider, source, cwd, login,
                            runtime, claude_config, model, permission_mode, hook_binding)


def stage_locked(manifest, packages, operation, machine, provider, source, cwd, login,
                 runtime, claude_config, model, permission_mode, hook_binding):
    pinned = {'machine': machine, 'provider': provider, 'source': identifier(source), 'cwd': str(cwd)}
    try:
        state = read_private(manifest)
    except FileNotFoundError:
        state = {'request': pinned, 'phase': 'importing'}
        # Record intent after read-only validation. An interrupted native import
        # may leave a history, so never silently run the import twice.
        target = import_target(packages, operation, provider, source, cwd, login, runtime=runtime,
                               before_import=lambda: write_private(manifest, encode(state)))
        state.update(target=target, phase='imported')
        write_private(manifest, encode(state))
    if state['request'] != pinned:
        raise BridgeError('Move target operation is already bound to different inputs')
    if state['phase'] == 'discarded':
        raise BridgeError('Move target was discarded')
    if state['phase'] == 'importing':
        raise BridgeError('Move target import outcome unconfirmed')
    target = identifier(state['target'])
    readiness = native_readiness(provider, target, cwd, runtime, claude_config)
    if readiness == 'ready':
        return {'state': 'ready', 'thread': target}
    if readiness == 'target_cwd_mismatch':
        return {'state': 'busy', 'step': readiness, 'thread': target}
    if state['phase'] == 'starting':
        step = 'target_ready'
        if machine == 'threadripper' and provider == 'codex' and waiting_for_codex_cwd(operation):
            step = 'target_cwd_prompt'
        return {'state': 'busy', 'step': step, 'thread': target}
    settings = None
    if provider == 'claude':
        if hook_binding is None:
            raise BridgeError('Move preflight failed: target Claude hook binding')
        settings = target_hooks(manifest.with_suffix('.hooks.json'), session=target, **hook_binding)
    if machine == 'threadripper':
        state['phase'] = 'starting'
        write_private(manifest, encode(state))
    elif state['phase'] != 'owner_start':
        # The owner may act on the command even if its response is delayed.
        state['phase'] = 'owner_start'
        write_private(manifest, encode(state))
    started = launch_target(machine, provider, target, cwd, operation, runtime=runtime, settings=settings,
                            model=model, permission_mode=permission_mode)
    if started['state'] == 'owner_start':
        return dict(started, thread=target)
    return {'state': 'busy', 'step': 'target_ready', 'thread': target}
