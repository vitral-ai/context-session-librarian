"""Run fixed agent-move steps on a host with an owner-configured endpoint."""
import os
from pathlib import Path
import stat
import subprocess

from csl_bridge_store import BridgeError, identifier, private_directory
from csl_bridge_transport import local_call
from csl_move_package import package_path
from csl_move_source import export_source, finish_source, pause_request, verify_source
from csl_move_target import preflight_target, stage_target
from csl_nats import agent_name
from csl_nats_machine import read_private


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
        return {'thread': identifier(binding['session']), 'provider': binding.get('cli', 'codex'),
                'machine': host['machine'], 'model': route.get('model'),
                'permission_mode': route.get('permission_mode')}

    plan = request['plan']
    source = identifier(plan['thread'])
    provider = plan['provider']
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
        if host['machine'] == 'threadripper':
            manifest = package_path(root, 'incoming', operation).with_suffix('.target.json')
            if manifest.exists() and read_private(manifest)['phase'] == 'starting':
                subprocess.run(['tmux', '-L', 'csl-move-' + operation, 'kill-session', '-t', '=agent'],
                               capture_output=True, check=False, timeout=5)
        return {'state': 'discarded'}

    binding = adapter['agents'].get(name)
    if action == 'finish' and host['machine'] == plan['from_machine']:
        committed = local_call(bridge, pause_request('_move_commit', name, source, operation))
        if committed.get('state') != 'finished':
            raise BridgeError('Move source route cleanup is still pending')
        warning = finish_source(root, operation, name, provider, source)
        return {'state': 'finished', 'warning': warning}
    if (host['machine'] != plan['from_machine'] or binding is None or binding['session'] != source
            or binding.get('cli', 'codex') != provider):
        raise BridgeError('The move source no longer matches the pinned binding')
    claude_config = binding.get('claude_config')
    if action == 'export':
        result = export_source(bridge, root, host['launcher'], name, provider, source, operation,
                               claude_config=claude_config)
        # Package path is reconstructed from the local configured root.
        return {key: value for key, value in result.items() if key != 'bundle'}
    if action == 'verify':
        if local_call(bridge, pause_request('_move_pause', name, source, operation)).get('state') != 'paused':
            raise BridgeError('Move source is no longer idle')
        verify_source(root, operation, name, provider, source)
        return {'state': 'ready'}
    if action == 'resume':
        return local_call(bridge, pause_request('_move_resume', name, source, operation))
    raise BridgeError('Unsupported move endpoint action')
