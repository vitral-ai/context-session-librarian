"""Owner commands for the NATS control service."""

from pathlib import Path

from csl_bridge_store import MAX_WIRE, BridgeError, decode, encode
from csl_nats import run_cli
from csl_nats_enrollment import call_owner


def add_commands(sub):
    admin = sub.add_parser('admin', help='Run an authorized NATS owner operation.')
    operations = admin.add_subparsers(dest='operation', required=True)
    from csl_nats_drain import add_command as add_drain
    add_drain(operations)
    delegations = operations.add_parser('delegations', help='Manage the published hierarchy delegation policy.')
    actions = delegations.add_subparsers(dest='delegation_action', required=True)
    for action in ('set', 'show'):
        command = actions.add_parser(action)
        command.add_argument('--nats-config', type=Path, required=True)
        command.add_argument('--owner-creds', type=Path, required=True)
        if action == 'set':
            command.add_argument('--file', type=Path, required=True, help='JSON owner and orchestrator delegation policy.')
        command.set_defaults(func=delegation_command)


def delegation_command(args):
    request = {'action': 'delegations-' + args.delegation_action}
    try:
        if args.delegation_action == 'set':
            with args.file.expanduser().open('rb') as source:
                raw = source.read(MAX_WIRE + 1)
            if len(raw) > MAX_WIRE:
                raise BridgeError('Delegation policy exceeds 64 KiB')
            request['delegations'] = decode(raw)
        result = run_cli(call_owner(args.nats_config, args.owner_creds, request))
    except (BridgeError, ValueError, OSError) as error:
        raise SystemExit(str(error)) from None
    print(encode(result))
