"""Validate and import the exact session for an owner's agent move."""
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import shutil
import stat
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
