"""Pause an idle source and stage an exact private CSL session export."""
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from csl_bridge_store import BridgeError, identifier
from csl_bridge_transport import local_call
from csl_move_native import source_process
from csl_move_package import package_path, package_reader
from csl_nats import agent_name


def source_stamp(provider, session):
    import codex_sessions as csl
    from csl_transfer import resolve_sources

    (path, header), = resolve_sources([session], csl, csl.DEFAULT_DB, provider)
    if header['id'] != session:
        raise BridgeError('Move export source session changed')
    info = path.stat()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def pause_request(op, agent, session, operation):
    return {'local_op': op, 'agent': agent_name(agent, registration=True),
            'session': identifier(session), 'operation': identifier(operation)}


def export_source(bridge_home, packages, launcher, agent, provider, session, operation, *, claude_config=None):
    if provider not in ('claude', 'codex'):
        raise BridgeError('Unsupported native move provider')
    paused = local_call(bridge_home, pause_request('_move_pause', agent, session, operation))
    if paused.get('state') == 'busy':
        return paused
    if paused.get('state') != 'paused':
        raise BridgeError('Move source pause was not confirmed')

    # The caller owns recovery after a paused export. It must record the phase
    # before rebind and must never resume the receiver on an uncertain outcome.
    bundle = package_path(packages, 'outgoing', operation)
    if bundle.exists() or bundle.is_symlink():
        raise BridgeError('Source bundle already exists; reconcile the saved move operation')
    source = source_process(provider, session, claude_config=claude_config)
    stamp = source_stamp(provider, session)
    with TemporaryDirectory(prefix='.move-export-', dir=bundle.parent) as directory:
        staged = Path(directory) / bundle.name
        try:
            completed = subprocess.run(
                [str(launcher), 'export', session, '--provider', provider, '--raw', '--to', str(staged)],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=900, umask=0o077, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            raise BridgeError('Move source export did not finish') from None
        if completed.returncode or source_stamp(provider, session) != stamp:
            raise BridgeError('Move source export failed or its native transcript changed')
        with package_reader(staged) as (stream, _):
            os.fsync(stream.fileno())
        os.link(staged, bundle)
        parent = os.open(bundle.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    return {'state': 'exported', 'bundle': bundle, 'stamp': stamp, 'source_process': source}
