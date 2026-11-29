"""Validate and import the exact session for an owner's agent move."""
from contextlib import redirect_stdout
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

from csl_bridge_store import BridgeError, identifier
from csl_move_package import package_path, package_reader


def preflight_target(provider, cwd, login, runtime=None):
    if provider not in ('claude', 'codex'):
        raise BridgeError('Unsupported native move provider')
    if not Path(cwd).is_dir() or not shutil.which(provider):
        raise BridgeError('Move preflight failed: target CLI or project directory')
    if not Path(login).is_file():
        raise BridgeError(f'Move preflight failed: {provider} login is missing on target')
    if provider == 'codex':
        try:
            endpoint = Path(runtime).lstat()
        except (TypeError, OSError):
            raise BridgeError('Move preflight failed: target shared app server') from None
        if not stat.S_ISSOCK(endpoint.st_mode) or endpoint.st_uid != os.getuid():
            raise BridgeError('Move preflight failed: target shared app server')


def import_target(packages, operation, provider, source, cwd, login, *, runtime=None):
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
        arguments = SimpleNamespace(bundle=bundle, cwd=Path(cwd), provider=provider,
                                    list=False, open=False, name=None, expected_source_ids=[source])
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


def target_command(provider, target, *, runtime=None, settings=None, model=None, permission_mode=None):
    target = identifier(target)
    if provider == 'codex':
        if runtime is None or not Path(runtime).is_absolute():
            raise BridgeError('Move requires a local shared app-server socket')
        return ['codex', 'resume', '--remote', 'unix://' + str(runtime),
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
    argv = target_command(provider, target, **options)
    if machine == 'laptop':
        # Laptop sessions are opened by the owner in a terminal window.
        return {'state': 'owner_start', 'argv': argv, 'cwd': str(cwd)}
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
