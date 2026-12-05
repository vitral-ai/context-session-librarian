"""Install an authenticated CSL invitation in the local machine kit."""

import argparse
import base64
from contextlib import ExitStack, closing, contextmanager
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4

from csl_bridge_store import BridgeError, Store, identifier
from csl_comms_bootstrap import BootstrapError, MAX_REPLY, join_endpoint, relay_request, split_code

HERE = Path(__file__).resolve().parent
TENANT = 'vi'
SERVERS = [
    'tls://csl-nats-dev-primary.eastus2.cloudapp.azure.com:4222',
    'tls://csl-nats-dev-secondary.northeurope.cloudapp.azure.com:4222',
]
PLAN_FIELDS = ('id', 'machine', 'name', 'cli', 'channels', 'coordinator', 'release_sha256', 'expires_at')


def machine_kit():
    spec = spec_from_file_location('csl_join_machine_kit', HERE / 'scripts/new-machine/kit.py')
    kit = module_from_spec(spec)
    spec.loader.exec_module(kit)
    return kit


def plan_for(prepared, invite_id):
    from csl_nats import agent_name
    from csl_nats_enrollment import machine

    plan = {key: prepared.get(key) for key in PLAN_FIELDS}
    try:
        if plan['id'] != invite_id or plan['cli'] not in ('codex', 'claude'):
            raise ValueError
        machine(plan['machine'])
        agent_name(plan['name'], registration=True)
        if not isinstance(plan['channels'], list) or not plan['channels']:
            raise ValueError
        peers = [agent_name(peer, registration=True) for peer in plan['channels']]
        if len(set(peers)) != len(peers) or plan['name'] in peers:
            raise ValueError
        if plan['coordinator'] is not None:
            agent_name(plan['coordinator'], registration=True)
            if plan['coordinator'] == plan['name']:
                raise ValueError
    except (BridgeError, TypeError, ValueError):
        raise BootstrapError('Invite plan is invalid. Ask the owner to verify the scope.') from None
    return plan


def claim_request(invite_id, token, session, machine_seed, agent_seed):
    import nkeys

    with opened_key(nkeys, machine_seed) as machine, opened_key(nkeys, agent_seed) as agent:
        machine_public = machine.public_key.decode('ascii')
        agent_public = agent.public_key.decode('ascii')
        body = '\n'.join(('csl-comms-join-v1', invite_id, session, machine_public, agent_public)).encode()
        return {
            'action': 'claim', 'token': token, 'session': session,
            'machine_key': machine_public, 'agent_key': agent_public,
            'machine_proof': base64.b64encode(machine.sign(body)).decode('ascii'),
            'agent_proof': base64.b64encode(agent.sign(body)).decode('ascii'),
        }


@contextmanager
def opened_key(nkeys, seed):
    key = nkeys.from_seed(bytes(seed))
    try:
        yield key
    finally:
        key.wipe()


def confirm_claim(result, plan, request):
    if (any(result.get(key) != value for key, value in plan.items())
            or any(result.get(key) != request[key] for key in ('session', 'machine_key', 'agent_key'))):
        raise BootstrapError('Enrollment result differs from the exact invite or local keys')
    if result.get('state') not in ('enrolling', 'connected'):
        raise BootstrapError('Invite claim is recorded. Retry the same join after enrollment is available.')
    return identifier(result['test_id'])


def prepared_install(payload, kit):
    from csl_comms_bootstrap import release_descriptor
    from datetime import datetime, timezone

    invite_id, _ = split_code(payload['code'])
    prepared = payload['prepared']
    plan = plan_for(prepared, invite_id)
    release = release_descriptor(prepared, datetime.now(timezone.utc))
    version = (HERE / 'VERSION').read_text().strip() + '+' + release['revision']
    configuration = {
        'invite': invite_id, 'machine': plan['machine'], 'client': plan['cli'], 'agent': plan['name'],
        'coordinator': plan['coordinator'], 'pairs': plan['channels'], 'tenant': TENANT,
        'servers': SERVERS, 'version': version, 'bundled_ca': False,
    }
    archive = Path(payload['archive'])
    if archive.stat().st_size != release['size']:
        raise BootstrapError('Join archive length differs from the verified release')
    with archive.open('rb') as source:
        if file_digest(source, 'sha256').hexdigest() != release['sha256']:
            raise BootstrapError('Join archive digest differs from the verified release')
    with kit.locked_config():
        kit.prepare(archive=archive, join_config=configuration, join_expiry=plan['expires_at'])
    # SDK and local key generation belong to the new private venv. Pass the
    # relay exchange through the pipe, never as a process argument.
    return subprocess.run([kit.PYTHON, kit.RELEASE / 'csl_comms_join.py', '--enroll'],
                          input=json.dumps(payload), text=True, check=False).returncode


def start_app_server(kit, local):
    kit.verify_units(local)
    kit.check_runtime_path(local, handoff=True)
    kit.UNITS.mkdir(parents=True, exist_ok=True)
    for name, contents in kit.unit_files(local).items():
        path = kit.UNITS / name
        if not path.exists():
            kit.write(path, contents.encode())
    kit.ctl('daemon-reload')
    kit.ctl('start', kit.APP)
    kit.runtime_check()


def codex_session(runtime, selected, cwd, name):
    if selected:
        answer = runtime.call('thread/resume', {'threadId': selected, 'excludeTurns': True})
    else:
        answer = runtime.call('thread/start', {
            'cwd': cwd, 'approvalPolicy': 'never', 'sandbox': 'danger-full-access',
        })
    thread = answer['thread']
    session = identifier(thread['id'])
    if selected and session != selected:
        raise BootstrapError('The shared app-server loaded a different Codex session')
    if not selected:
        # An empty thread is loaded but has no rollout to resume from another
        # connection. Naming the new thread persists it without a model turn.
        runtime.call('thread/name/set', {'threadId': session, 'name': name})
    return session


def local_session(kit, local, plan, selected, runtime_stack):
    from csl_bridge_rpc import Runtime

    path = kit.ROOT / 'join-session.json'
    if path.exists():
        saved = json.loads(kit.private(path).read_text())
        if saved['id'] != plan['id'] or (selected and selected != saved['session']):
            raise BootstrapError('Resume with this invite and its original local session')
        session = identifier(saved['session'])
        cwd = saved['cwd']
    else:
        session, cwd = selected, str(Path.cwd())
    if plan['cli'] == 'codex':
        runtime = runtime_stack.enter_context(closing(Runtime(local['socket'])))
        session = codex_session(runtime, session, cwd, plan['name'])
    elif session is None:
        session = str(uuid4())
    if not path.exists():
        kit.write_json(path, {'id': plan['id'], 'session': session, 'cwd': cwd,
                              'created': selected is None})
    return session


def load_seed(kit, path):
    from csl_secrets_person import new_key, wipe

    if not os.path.lexists(path):
        seed, _ = new_key()
        try:
            kit.write(path, bytes(seed) + b'\n')
        finally:
            wipe(seed)
    return bytearray(kit.private(path).read_bytes().strip())


def install_binding(kit, local, plan, session, jwt, seed):
    import fcntl
    from csl_nats_machine import Machine, _OfflineReceivers, read_private
    from csl_secrets_person import checked_jwt, creds_text, public_of

    credential = kit.ROOT / 'credentials' / (plan['name'] + '.creds')
    checked_jwt(jwt, plan['name'], public_of(seed))
    endpoint = {'cli': plan['cli'], 'session': session, 'credentials': str(credential)}
    if plan['cli'] == 'claude':
        endpoint.update(claude_config=local['claude_home'],
                        mailbox_home=str(kit.ROOT / 'mailboxes' / plan['name']))
    lock = os.open(str(kit.ADAPTER) + '.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with closing(Store(kit.ROOT / 'bridge')) as store:
            connector = SimpleNamespace(store=store, agents={}, locks={}, waiters={}, nats_turn_routes={})
            target = Machine(_OfflineReceivers(connector, kit.ADAPTER), kit.MACHINE)
            current = read_private(kit.ADAPTER)['agents']
            if (plan['name'] in current and current[plan['name']] != endpoint
                    or any(other != plan['name'] and row['session'] == session for other, row in current.items())):
                raise BootstrapError('Local adapter already binds this name or session differently')
            pending = store.rows('SELECT action,endpoint FROM nats_provisioning WHERE name=?', (plan['name'],))
            if pending and (pending[0]['action'] != 'onboard' or json.loads(pending[0]['endpoint']) != endpoint):
                raise BootstrapError('Local adapter has a different enrollment in progress')
            if plan['cli'] == 'codex':
                with store.transaction() as db:
                    target.check_binding(db, plan['name'], session)
            target.save_change('onboard', plan['name'], endpoint)
            kit.write(credential, creds_text(jwt, seed).encode('ascii'))
            target.complete_change('onboard', plan['name'], endpoint)
    finally:
        os.close(lock)


def sync_claim_path(kit):
    """Persist the keys, intent and fresh kit path before the remote commit."""
    root, home = kit.ROOT.resolve(), kit.HOME.resolve()
    if not root.is_relative_to(home):
        raise BootstrapError('The private kit must be inside the local home directory')
    for directory in (root, *root.parents):
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        if directory == home:
            break


def claim_and_install(kit, plan, token, endpoint, local, session):
    from csl_nats_renewal import claims
    from csl_secrets_person import creds_text, wipe

    journal = kit.ROOT / 'join-claim.json'
    agent_seed = kit.ROOT / 'join-agent.seed'
    binding = {'id': plan['id'], 'session': session}
    saved = None
    if os.path.lexists(journal):
        saved = json.loads(kit.private(journal).read_text())
        if not isinstance(saved, dict) or any(saved.get(key) != value for key, value in binding.items()):
            raise BootstrapError('The earlier join attempt belongs to a different invite or session')
        if not kit.SEED.is_file() or not agent_seed.is_file():
            raise BootstrapError('The saved join keys are incomplete. Ask the owner to recover this registration.')
    machine, agent = bytearray(), bytearray()
    try:
        machine = load_seed(kit, kit.SEED)
        agent = load_seed(kit, agent_seed)
        request = claim_request(plan['id'], token, session, machine, agent)
        binding.update(machine_key=request['machine_key'], agent_key=request['agent_key'])
        if saved is None:
            kit.write_json(journal, binding)
        elif saved != binding:
            raise BootstrapError('The saved join keys changed. Ask the owner to recover this registration.')
        try:
            sync_claim_path(kit)
        except OSError:
            raise BootstrapError('Could not durably save the join keys. Check local storage and retry this invite.') from None
        result = relay_request(endpoint, request, expires_at=plan['expires_at'])
        if result.get('state') == 'claimed':
            raise BootstrapError('Invite claim is recorded. Retry the same join when issuance is available.')
        test_id = confirm_claim(result, plan, request)
        machine_jwt = result['machine_jwt']
        kit.validate_claim(claims(machine_jwt, require_expiry=False), local, request['machine_key'])
        kit.write(kit.CREDS, creds_text(machine_jwt, machine).encode('ascii'))
        install_binding(kit, local, plan, session, result['agent_jwt'], agent)
        kit.ctl('start', kit.PRIMARY, kit.STANDBY)
        kit.ctl('enable', *kit.SERVICES)
        return request, test_id
    finally:
        wipe(machine)
        wipe(agent)


def announce(kit, endpoint, request, plan, test_id):
    import time

    for attempt in range(12):
        result = relay_request(endpoint, request, expires_at=plan['expires_at'])
        if confirm_claim(result, plan, request) != test_id:
            raise BootstrapError('Enrollment delivery test changed unexpectedly')
        if result['state'] == 'connected':
            with kit.locked_config():
                kit.write_json(kit.ROOT / 'join-connected.json', {'id': plan['id'], 'test_id': test_id})
                kit.SEED.unlink(missing_ok=True)
                (kit.ROOT / 'join-agent.seed').unlink(missing_ok=True)
            print(f"connected: {plan['name']} <-> {','.join(plan['channels'])}", flush=True)
            return
        if attempt < 11:
            time.sleep(2)
    raise BootstrapError('Delivery check is pending. Keep the selected window open and retry the same invite.')


def finish_enrollment(payload, kit):
    invite_id, token = split_code(payload['code'])
    endpoint = join_endpoint(payload['origin'], invite_id)
    plan = plan_for(payload['prepared'], invite_id)
    selection = payload.get('session')
    if selection is not None:
        selection = identifier(selection)
    with ExitStack() as runtime_stack:
        with kit.locked_config():
            local = kit.load_plan()
            if local['kit'].get('invite') != invite_id:
                raise BootstrapError('The installed kit belongs to a different invite')
            confirmed = kit.ROOT / 'join-connected.json'
            if confirmed.exists():
                if json.loads(kit.private(confirmed).read_text())['id'] != invite_id:
                    raise BootstrapError('The installed kit belongs to a different invite')
                kit.check()
                print(f"connected: {plan['name']} <-> {','.join(plan['channels'])}")
                return
            start_app_server(kit, local)
            session = local_session(kit, local, plan, selection, runtime_stack)
            request, test_id = claim_and_install(kit, plan, token, endpoint, local, session)
        if plan['cli'] == 'codex' or selection:
            announce(kit, endpoint, request, plan, test_id)
        else:
            launch_claude(kit, local, plan, session, endpoint, request, test_id)


def launch_claude(kit, local, plan, session, endpoint, request, test_id):
    from csl_bridge_claude_notify import endpoint as live_endpoint

    try:
        live = live_endpoint(local['claude_home'], session, missing_ok=True)
    except (BridgeError, OSError):
        live = None
    if live:
        announce(kit, endpoint, request, plan, test_id)
        return
    state = json.loads(kit.private(kit.ROOT / 'join-session.json').read_text())
    flag = '--session-id'
    if any(Path(local['claude_home']).glob(f'projects/*/{session}.jsonl')):
        flag = '--resume'
    command = ['claude', flag, session]
    try:
        terminal = open('/dev/tty', 'r+b', buffering=0)
    except OSError:
        raise BootstrapError('Open ' + shlex.join(command) + ' in a terminal, then retry this invite.') from None
    failure = []

    def finish():
        try:
            announce(kit, endpoint, request, plan, test_id)
        except (BootstrapError, BridgeError, KeyError, OSError, ValueError):
            failure.append(True)
            print('Delivery check pending. Keep this Claude window open and retry the same invite.',
                  file=sys.stderr, flush=True)

    with terminal:
        native = subprocess.Popen(command, cwd=state['cwd'], stdin=terminal,
                                  stdout=terminal, stderr=terminal,
                                  env={**os.environ, 'CLAUDE_CONFIG_DIR': local['claude_home']})
        worker = Thread(target=finish, daemon=True)
        worker.start()
        native.wait()
        worker.join()
    if failure:
        raise BootstrapError('The Claude session did not complete the enrollment check')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument('--prepared', action='store_true')
    actions.add_argument('--enroll', action='store_true')
    actions.add_argument('--uninstall', action='store_true')
    args = parser.parse_args(argv)
    os.umask(0o077)
    kit = machine_kit()
    try:
        if args.uninstall:
            with kit.locked_config():
                kit.uninstall()
            return 0
        raw = sys.stdin.read(MAX_REPLY + 1)
        if len(raw) > MAX_REPLY:
            raise BootstrapError('Join input exceeds the allowed size')
        payload = json.loads(raw)
        if args.prepared:
            return prepared_install(payload, kit)
        finish_enrollment(payload, kit)
    except (BootstrapError, kit.KitError) as error:
        print(str(error), file=sys.stderr)
        return 1
    except Exception:
        # Never echo provider output or a relay payload containing credentials.
        print('Join could not complete. Confirm Python, Codex, and user systemd are ready, then retry the same invite.',
              file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
