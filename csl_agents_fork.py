"""`csl agents fork SOURCE --as NEW`: fork an agent's session and register the fork (slice 5 item 1).

Provisioned source machine: one owner or delegated `fork` request does the native fork,
the onboarding and the test ACK (result `forked` with the new session id).
Source on a machine without provisioning (the laptop): control answers
`unprovisioned_machine`; with --delegate-creds the CLI forks locally with
csl_nats_machine.fork_local and registers the fork through the delegated `issue`
path (installed here, test ACK awaited). Either way the result prints the exact
open command; nothing is started on the laptop.
"""
import os
from pathlib import Path
import sys

from csl_bridge_store import BridgeError, encode


def add_command(sub):
    fork = sub.add_parser('fork', help='Fork an agent and register the fork with its coordinator and pairs.')
    fork.add_argument('source_agent', metavar='SOURCE')
    fork.add_argument('--as', dest='new_name', required=True, metavar='NEW')
    fork.add_argument('--coordinator', help="Default: the source's coordinator.")
    fork.add_argument('--pairs', type=lambda value: [part for part in value.split(',') if part], default=[])
    fork.add_argument('--machine', help='Must be the source machine if given.')
    fork.add_argument('--nats-config', type=Path, required=True)
    fork.add_argument('--metadata', type=Path, help='Machine metadata for a local fork (laptop path).')
    authority = fork.add_mutually_exclusive_group(required=True)
    authority.add_argument('--owner-creds', type=Path)
    authority.add_argument('--delegate-creds', type=Path)


def runner(args):
    """Return send(body) bound to the chosen route; each call is one control request."""
    from csl_agents_ops import delegate_session
    from csl_nats import run_cli
    from csl_nats_enrollment import OWNER_TIMEOUT, call_owner

    if args.owner_creds:
        return lambda body: run_cli(call_owner(args.nats_config, args.owner_creds, body))

    def send(body):
        async def operation(client):
            return await client.request('delegated', body, timeout=OWNER_TIMEOUT)
        return run_cli(delegate_session(args.nats_config, args.delegate_creds, operation))
    return send


def agent_facts(send, name):
    """{cli, machine, coordinators} from inspect (owner and delegated); coordinators from status if answered."""
    from csl_nats import ControlRejected

    try:
        facts = send({'action': 'inspect', 'name': name})
    except ControlRejected:
        return None
    if not isinstance(facts, dict) or not facts.get('cli') or not facts.get('machine'):
        return None
    row = {'cli': facts['cli'], 'machine': facts['machine'], 'coordinators': []}
    try:
        status = send({'action': 'status'})
    except ControlRejected:
        return row  # this route has no status: --coordinator is then required
    match = next((agent for agent in (status or {}).get('agents', []) if agent.get('name') == name), {})
    row['coordinators'] = match.get('coordinators') or []
    return row


# A person opens a laptop fork by hand, so its delivery test may take minutes.
LOCAL_FORK_ACK_WAIT = 600


def open_line(cli, session):
    from csl_agents_ops import build_open

    command = build_open(cli, session, None)
    return f'open: {command}' if command else None


def local_fork(args, send, source, new, request):
    """Laptop path: fork the source session here, then register it through issue."""
    from csl_nats_enrollment import issue_onboard

    if not args.delegate_creds:
        raise BridgeError('A fork on a machine without provisioning needs --delegate-creds (issue path)')
    try:
        from csl_nats_machine import fork_local
    except ImportError:
        raise BridgeError('This CSL build cannot fork locally; update CSL first') from None
    row = agent_facts(send, source)
    if row is None:
        return {'state': 'failed', 'step': 'validate', 'detail': 'unknown source agent'}
    if row.get('cli') != 'claude':
        # Only Claude can be forked and installed without an app server here; refuse before anything is created.
        return {'state': 'failed', 'step': 'validate', 'detail': 'local forks support Claude sources only for now'}
    metadata = args.metadata or (Path(os.environ['CSL_NATS_MACHINE_CONFIG'])
                                 if os.environ.get('CSL_NATS_MACHINE_CONFIG') else None)
    if metadata is None or not Path(metadata).expanduser().is_file():
        raise BridgeError("Set CSL_NATS_MACHINE_CONFIG or --metadata to this machine's metadata file")
    # Every check runs before the fork exists: a fork that cannot be registered would be left behind.
    coordinator = request.get('coordinator') or next(iter(row.get('coordinators') or []), None)
    if not coordinator:
        return {'state': 'failed', 'step': 'validate', 'detail': 'the source has no coordinator; give --coordinator'}
    forked = fork_local(metadata, args.nats_config, source, new)
    if not isinstance(forked, dict) or forked.get('state') == 'failed' or not forked.get('session'):
        step = forked.get('step', 'native_fork') if isinstance(forked, dict) else 'native_fork'
        return {'state': 'failed', 'step': step}
    args.metadata, args.role, args.delivery = metadata, None, None
    # Nothing is started on this machine: the owner opens the fork now, and its
    # delivery test is ACKed once the session is live.
    line = open_line('claude', forked['session'])
    if line:
        print(f'{line}\nOpen the fork now; waiting up to {LOCAL_FORK_ACK_WAIT}s for its delivery test.',
              file=sys.stderr, flush=True)
    result = issue_onboard(args, {'action': 'onboard', 'name': new, 'cli': 'claude', 'machine': row['machine'],
                                  'thread': forked['session'], 'coordinator': coordinator,
                                  'pairs': request.get('pairs', []), 'forked_from': source},
                           ack_wait=LOCAL_FORK_ACK_WAIT)
    if result.get('state') == 'onboarded':
        return {'state': 'forked', 'id': forked['session'], 'cli': 'claude'}
    return result


def execute(args):
    from csl_nats import agent_name
    from csl_nats_enrollment import machine as machine_label

    source = agent_name(args.source_agent, registration=True)
    new = agent_name(args.new_name, registration=True)
    if source == new:
        raise BridgeError('A fork needs a new name')
    request = {'action': 'fork', 'source': source, 'name': new}
    if args.coordinator:
        request['coordinator'] = agent_name(args.coordinator, registration=True)
    if args.pairs:
        request['pairs'] = [agent_name(peer, registration=True) for peer in args.pairs]
    if args.machine:
        request['machine'] = machine_label(args.machine)
    send = runner(args)
    try:
        result = send(request)
    except BridgeError:
        raise
    except Exception as error:
        raise BridgeError(f'Fork outcome unconfirmed ({type(error).__name__})') from None
    cli = result.get('cli') if isinstance(result, dict) else None
    if isinstance(result, dict) and result.get('state') == 'failed' and result.get('step') == 'unprovisioned_machine':
        result = local_fork(args, send, source, new, request)
        cli = result.get('cli')
    if not isinstance(result, dict):
        raise BridgeError('Invalid fork reply')
    if result.get('state') == 'forked' and cli is None:
        cli = (agent_facts(send, new) or {}).get('cli')
    print(encode(result))
    if result.get('state') != 'forked':
        detail = f": {result['detail']}" if result.get('detail') else ''
        raise BridgeError(f"Fork failed at {result.get('step', 'unknown')}{detail}")
    line = open_line(cli, result.get('id'))
    if line:
        print(line)
    return 0
