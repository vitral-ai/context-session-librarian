"""Run fixed agent-move steps on a host with an owner-configured endpoint."""
import os
from pathlib import Path
import stat
import subprocess

from csl_bridge_store import BridgeError, encode, identifier, private_directory
from csl_bridge_transport import local_call
from csl_move_flow import MovePreparationError
from csl_move_native import source_process
from csl_move_source import export_source, finish_source, pause_request, source_stamp, transcript_identity, verify_source
from csl_move_target import preflight_target, stage_target, target_operation
from csl_nats import agent_name
from csl_nats_machine import read_private, write_private


def discard_target(root, operation, machine, provider, source, cwd, *, claude_config=None, confirmed=False):
    with target_operation(root, operation) as manifest:
        if manifest is None:
            return {'state': 'busy', 'step': 'target_operation'}
        pinned = {'machine': machine, 'provider': provider, 'source': source, 'cwd': str(cwd)}
        try:
            state = read_private(manifest)
        except FileNotFoundError:
            write_private(manifest, encode({'request': pinned, 'phase': 'discarded'}))
            return {'state': 'discarded'}
        if state['request'] != pinned:
            raise BridgeError('Move target operation is already bound to different inputs')
        if state['phase'] == 'owner_start':
            target = identifier(state['target'])
            if not confirmed or source_process(provider, target, claude_config=claude_config):
                return {'state': 'pending', 'step': 'owner_close_target', 'thread': target}
        if state['phase'] == 'starting' and machine == 'threadripper':
            tmux = ['tmux', '-L', 'csl-move-' + operation]
            probe = subprocess.run(tmux + ['has-session', '-t', '=agent'], capture_output=True,
                                   check=False, timeout=5)
            if probe.returncode == 0:
                stopped = subprocess.run(tmux + ['kill-session', '-t', '=agent'], capture_output=True,
                                         check=False, timeout=5)
                if stopped.returncode:
                    return {'state': 'busy', 'step': 'target_discard'}
        if state['phase'] != 'discarded':
            write_private(manifest, encode(dict(state, phase='discarded')))
        return {'state': 'discarded'}


def endpoint(root, operation, request):
    root = private_directory(root)
    operation = identifier(operation)
    host = read_private(root / 'endpoint.json')
    action = request['action']
    name = agent_name(request['name'], registration=True)
    adapter = read_private(Path(host['adapter_config']).expanduser())
    bridge = Path(adapter['connector_home']).expanduser()
    socket = (bridge / 'connector.sock').lstat()
    if not stat.S_ISSOCK(socket.st_mode) or socket.st_uid != os.getuid():
        raise BridgeError('Move preflight failed: local connector')

    if action == 'lookup':
        binding = adapter['agents'].get(name)
        if binding is None:
            raise BridgeError('Agent is not enrolled on the move source')
        route = host['agents'].get(name, {})
        source = {'thread': identifier(binding['session']), 'provider': binding.get('cli', 'codex'),
                  'machine': host['machine'], 'model': route.get('model'),
                  'permission_mode': route.get('permission_mode')}
        if request.get('retain_secret_findings') is True:
            source['transcript'] = transcript_identity(source_stamp(source['provider'], source['thread']))
        return source

    plan = request['plan']
    if plan['name'] != name:
        raise BridgeError('Move request does not match the pinned agent')
    source = identifier(plan['thread'])
    provider = plan['provider']
    retain = plan.get('retain_secret_findings', False)
    if type(retain) is not bool:
        raise BridgeError('Invalid move retention choice')
    transcript = plan.get('transcript') if retain else None
    if provider not in ('codex', 'claude'):
        raise BridgeError('Unsupported native move provider')
    if action in ('target_preflight', 'stage', 'discard'):
        if host['machine'] != plan['machine']:
            raise BridgeError('Unexpected move destination')
        route = host['agents'][name]
        runtime = route.get('runtime')
        if action == 'target_preflight':
            preflight_target(provider, route['cwd'], route['login'], runtime)
            return {'state': 'ready'}
        if action == 'stage':
            hooks = None
            if provider == 'claude':
                hooks = {'agent': name, 'mailbox': route['mailbox_home'], 'launcher': host['launcher'],
                         'tenant': adapter['tenant']}
            return stage_target(root, operation, host['machine'], provider, source, route['cwd'], route['login'],
                                runtime=runtime, claude_config=route.get('claude_config'),
                                model=plan.get('model'), permission_mode=plan.get('permission_mode'),
                                hook_binding=hooks)
        return discard_target(root, operation, host['machine'], provider, source, route['cwd'],
                              claude_config=route.get('claude_config'),
                              confirmed=request.get('target_closed') is True)

    binding = adapter['agents'].get(name)
    if action == 'finish' and host['machine'] == plan['from_machine']:
        committed = local_call(bridge, pause_request('_move_commit', name, source, operation))
        if committed.get('state') != 'finished':
            raise BridgeError('Move source route cleanup is still pending')
        warning = finish_source(root, operation, name, provider, source, retention_transcript=transcript)
        return {'state': 'finished', 'warning': warning}
    if (host['machine'] != plan['from_machine'] or binding is None or binding['session'] != source
            or binding.get('cli', 'codex') != provider):
        raise BridgeError('The move source no longer matches the pinned binding')
    claude_config = binding.get('claude_config')
    if action == 'export':
        if retain:
            actor = plan.get('retention_actor')
            audit = 'retain-secret-findings by ' + actor if isinstance(actor, str) else None
            if (actor not in ('owner', 'comms-orchestrator for owner')
                    or plan.get('retention_audit') != audit
                    or {host['machine'], plan['machine']} != {'laptop', 'threadripper'}):
                raise BridgeError('Opted-in move lacks its recorded retention audit')
            actual = local_call(bridge, pause_request('_move_retention', name, source, operation))
            expected = {'id': operation, 'state': 'recorded', 'actor': actor, 'audit': audit,
                        'name': name, 'from_machine': host['machine'], 'machine': plan['machine'],
                        'thread': source, 'transcript': transcript}
            if actual != expected or transcript != transcript_identity(source_stamp(provider, source)):
                raise BridgeError('Move retention authority does not match the exact source transcript')
        try:
            result = export_source(bridge, root, host['launcher'], name, provider, source, operation,
                                   claude_config=claude_config, retention_transcript=transcript)
        except MovePreparationError as error:
            return {'state': 'failed', 'step': error.detail['reason'], **error.detail}
        # Package path is reconstructed from the local configured root.
        return {key: value for key, value in result.items() if key != 'bundle'}
    if action == 'verify':
        if local_call(bridge, pause_request('_move_pause', name, source, operation)).get('state') != 'paused':
            raise BridgeError('Move source is no longer idle')
        verify_source(root, operation, name, provider, source, retention_transcript=transcript)
        return {'state': 'ready'}
    if action == 'resume':
        return local_call(bridge, pause_request('_move_resume', name, source, operation))
    raise BridgeError('Unsupported move endpoint action')
