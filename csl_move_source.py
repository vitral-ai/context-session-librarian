"""Pause an idle source and stage an exact private CSL session export."""
import os
import hashlib
from dataclasses import asdict
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from csl_bridge_store import BridgeError, encode, identifier
from csl_bridge_transport import local_call
from csl_move_flow import MovePreparationError
from csl_move_native import SourceProcess, source_process, stop_source
from csl_move_package import package_path, package_reader
from csl_nats import agent_name
from csl_nats_machine import read_private, write_private

SECRET_FINDINGS = re.compile(rb'(?m)^csl export: Possible secrets found(?: \(([1-9][0-9]{0,11})\))?; non-interactive export')


def source_stamp(provider, session):
    import codex_sessions as csl
    from csl_transfer import resolve_sources

    try:
        (path, header), = resolve_sources([session], csl, csl.DEFAULT_DB, provider)
    except ValueError:
        raise BridgeError('Move source transcript could not be resolved') from None
    if header['id'] != session:
        raise BridgeError('Move export source session changed')
    info = path.stat()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def pause_request(op, agent, session, operation):
    return {'local_op': op, 'agent': agent_name(agent, registration=True),
            'session': identifier(session), 'operation': identifier(operation)}


def transcript_identity(stamp):
    return hashlib.sha256(encode(stamp).encode('utf-8')).hexdigest()


def source_binding(agent, provider, session, transcript=None):
    result = {'agent': agent, 'provider': provider, 'session': session}
    if transcript:
        result.update(retain_secret_findings=True, transcript=transcript)
    return result


def export_source(bridge_home, packages, launcher, agent, provider, session, operation, *,
                  claude_config=None, retention_transcript=None):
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
    manifest = bundle.with_suffix('.source.json')
    before = list(source_stamp(provider, session))
    if retention_transcript and transcript_identity(before) != retention_transcript:
        raise MovePreparationError('source_changed', message='Move source differs from its retention audit')
    binding = source_binding(agent, provider, session, retention_transcript)
    try:
        state = read_private(manifest)
    except FileNotFoundError:
        if bundle.exists() or bundle.is_symlink():
            raise BridgeError('Source bundle has no move record to reconcile')
        source = source_process(provider, session, claude_config=claude_config)
        state = {'binding': binding, 'stamp': before,
                 'source_process': asdict(source) if source else None,
                 'claude_config': str(claude_config) if claude_config else None}
        write_private(manifest, encode(state))
    else:
        if state['binding'] != binding:
            raise BridgeError('Move source operation is already bound to different inputs')
        if before != state['stamp']:
            raise BridgeError('Move source history changed after the snapshot')
    if bundle.exists() or bundle.is_symlink():
        with package_reader(bundle):
            pass
        return {'state': 'exported', 'bundle': bundle}
    with TemporaryDirectory(prefix='.move-export-', dir=bundle.parent) as directory:
        staged = Path(directory) / bundle.name
        argv = [str(launcher), 'export', session, '--provider', provider, '--raw', '--to', str(staged)]
        if retention_transcript:
            argv.append('--allow-secrets')
        try:
            completed = subprocess.run(
                argv,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                timeout=900, umask=0o077, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            raise MovePreparationError('export_timeout_or_launch', message='Move source export did not finish') from None
        if completed.returncode:
            findings = SECRET_FINDINGS.search(completed.stderr)
            if findings:
                count = int(findings[1]) if findings[1] else None
                raise MovePreparationError('export_secret_findings', count=count)
            raise MovePreparationError('export_command', message='Move source export command failed')
        if list(source_stamp(provider, session)) != state['stamp']:
            raise MovePreparationError('source_changed', message='Move source native transcript changed')
        with package_reader(staged) as (stream, _):
            os.fsync(stream.fileno())
        os.link(staged, bundle)
        parent = os.open(bundle.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    return {'state': 'exported', 'bundle': bundle}


def verify_source(packages, operation, agent, provider, session, *, retention_transcript=None):
    bundle = package_path(packages, 'outgoing', operation)
    state = read_private(bundle.with_suffix('.source.json'))
    if state['binding'] != source_binding(agent, provider, session, retention_transcript):
        raise BridgeError('Move source operation is already bound to different inputs')
    if list(source_stamp(provider, session)) != state['stamp']:
        raise BridgeError('Move source history changed after the snapshot')


def finish_source(packages, operation, agent, provider, session, *, retention_transcript=None):
    bundle = package_path(packages, 'outgoing', operation)
    state = read_private(bundle.with_suffix('.source.json'))
    if state['binding'] != source_binding(agent, provider, session, retention_transcript):
        raise BridgeError('Move source operation is already bound to different inputs')
    source = SourceProcess(**state['source_process']) if state['source_process'] else None
    return stop_source(provider, session, source, claude_config=state['claude_config'])
