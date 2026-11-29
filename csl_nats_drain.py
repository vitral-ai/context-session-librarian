"""Machine-local connector maintenance with an authenticated control lease."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import uuid

from csl_bridge_store import BridgeError, encode, identifier, private_directory
from csl_nats import config, run_cli
from csl_nats_enrollment import call_owner
from csl_nats_machine import read_private, write_private

UNITS = {
    'laptop': 'csl-codex-connector',
    'threadripper': 'csl-threadripper-connector',
}
MAX_SECONDS = 30 * 60
TIMER_PREFIX = 'csl-drain-restart-'


def interval(value):
    match = re.fullmatch(r'([1-9][0-9]{0,3})([sm])', value)
    if match:
        seconds = int(match[1]) * (60 if match[2] == 'm' else 1)
        if seconds <= MAX_SECONDS:
            return seconds
    raise ValueError('Drain duration must be 1s to 30m')


def add_command(operations):
    drain = operations.add_parser('drain', help='Lease a local connector stop with automatic restart.')
    drain.add_argument('--machine', choices=UNITS, required=True)
    drain.add_argument('--nats-config', type=Path, required=True)
    authority = drain.add_mutually_exclusive_group(required=True)
    authority.add_argument('--owner-creds', type=Path)
    authority.add_argument('--delegate-creds', type=Path)
    action = drain.add_mutually_exclusive_group()
    action.add_argument('--renew', action='store_true')
    action.add_argument('--release', action='store_true')
    action.add_argument('--status', action='store_true')
    deadline = drain.add_mutually_exclusive_group()
    deadline.add_argument('--for', dest='duration', type=interval)
    deadline.add_argument('--until', help='Replay the exact deadline printed for a previous request.')
    drain.add_argument('--id', help='Use an exact lease UUID to retry that lease.')
    drain.add_argument('--force', action='store_true')
    drain.set_defaults(func=execute)


def utc(value):
    if not isinstance(value, str) or not value.endswith('Z'):
        raise ValueError('Expected a UTC drain timestamp')
    return datetime.fromisoformat(value[:-1] + '+00:00')


def system(*argv):
    try:
        return subprocess.check_output(argv, text=True, stderr=subprocess.DEVNULL, timeout=60).strip()
    except (subprocess.SubprocessError, OSError):
        raise BridgeError('Local user systemd operation failed') from None


def connector_units(machine):
    base = UNITS[machine]
    main = base + '.service'
    standby = base + '-standby.service'
    if system('systemctl', '--user', 'show', main, '-p', 'LoadState', '--value') != 'loaded':
        raise BridgeError('The selected machine connector is not configured on this host')
    state = system('systemctl', '--user', 'show', standby, '-p', 'LoadState', '--value')
    return [main, standby] if state == 'loaded' else [main]


def restart_units(units, home):
    system('systemctl', '--user', 'start', *units)
    for unit in units:
        if system('systemctl', '--user', 'is-active', unit) != 'active':
            raise BridgeError('Drain lease retained because the connector has not restarted')
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                conn.settimeout(.25)
                conn.connect(str(home / 'connector.sock'))
            return
        except OSError:
            time.sleep(.05)
    raise BridgeError('Drain lease retained because the connector socket is not ready')


def verify_local_owner(units, home):
    matched = False
    expected = os.fsencode(home.resolve())
    for unit in units:
        pid = int(system('systemctl', '--user', 'show', unit, '-p', 'MainPID', '--value'))
        if pid:
            argv = (Path('/proc') / str(pid) / 'cmdline').read_bytes().split(b'\0')
            if b'--home' not in argv or argv[argv.index(b'--home') + 1] != expected:
                raise BridgeError('Selected connector home does not match the local process')
            matched = True
    if not matched:
        raise BridgeError('No configured connector is running on this host')


def timer_active(timer):
    return system('systemctl', '--user', 'show', timer + '.service',
                  '-p', 'ActiveState', '--value') == 'active'


def cancel_timer(timer):
    if timer_active(timer):
        try:
            system('systemctl', '--user', 'stop', timer + '.service')
        except BridgeError:
            if timer_active(timer):
                raise


def units_stopped(units):
    return all(system('systemctl', '--user', 'show', unit, '-p', 'ActiveState', '--value') == 'inactive'
               for unit in units)


def verify_renewal_guard(previous, units, timers):
    if not previous or previous.get('timer') not in timers or not timer_active(previous['timer']) or (
            boot_time() * 1_000_000_000 >= previous['restart_at']) or not units_stopped(units):
        raise BridgeError('Renewal requires a confirmed local stop under the original live guard')


def remaining(receipt, elapsed):
    seconds = (utc(receipt['expires_at']) - utc(receipt['now'])).total_seconds() - elapsed
    if not 0 < seconds <= MAX_SECONDS:
        raise BridgeError('Confirmed drain lease has no usable restart interval')
    return seconds


def boot_time():
    return time.clock_gettime(time.CLOCK_BOOTTIME)


def wait_until_boot_time(deadline):
    # clock_nanosleep with CLOCK_BOOTTIME counts time spent suspended. An
    # absolute deadline is independent of wall-clock edits and process startup.
    import ctypes
    import errno

    class Timespec(ctypes.Structure):
        _fields_ = [('seconds', ctypes.c_long), ('nanoseconds', ctypes.c_long)]

    seconds, nanoseconds = divmod(deadline, 1_000_000_000)
    expires = Timespec(seconds, nanoseconds)
    clock_nanosleep = ctypes.CDLL(None).clock_nanosleep
    while True:
        result = clock_nanosleep(time.CLOCK_BOOTTIME, 1, ctypes.byref(expires), None)
        if result == 0:
            return
        if result != errno.EINTR:
            raise OSError(result, os.strerror(result))


def restart_guard():
    _, machine, deadline, standby = sys.argv
    if machine not in UNITS or standby not in ('0', '1') or not deadline.isdecimal():
        raise SystemExit('Invalid connector restart guard')
    unit = UNITS[machine]
    units = [unit + '.service']
    if standby == '1':
        units.append(unit + '-standby.service')
    wait_until_boot_time(int(deadline))
    os.execvp('systemctl', ['systemctl', '--user', 'start', *units])


def receipt_for(call, machine, mode, lease=None, **fields):
    request = {'action': 'drain', 'machine': machine, 'mode': mode, **fields}
    if lease is not None:
        request['id'] = lease
    receipt = call(request)
    if not isinstance(receipt, dict) or receipt.get('machine') != machine:
        raise BridgeError('Drain receipt does not match the requested machine')
    if lease is not None and receipt.get('id') != lease:
        raise BridgeError('Drain receipt does not match the requested lease')
    utc(receipt['now'])
    return receipt


def manage(args, call, home, path):
    machine = args.machine
    units = connector_units(machine)
    try:
        previous = read_private(path)
    except FileNotFoundError:
        previous = {}
    timers = previous.get('timers', [])
    prefix = TIMER_PREFIX + machine + '-'
    if not isinstance(timers, list) or any(
            not isinstance(timer, str) or not re.fullmatch(
                re.escape(prefix) + r'[a-f0-9-]{36}-[a-f0-9]{16}', timer) for timer in timers):
        raise BridgeError('Invalid local drain timer journal')
    if args.renew or args.release:
        lease = identifier(args.id or previous.get('id'))
        if previous and previous.get('id') != lease:
            raise BridgeError('Local drain belongs to a different lease')
    else:
        lease = identifier(args.id or str(uuid.uuid4()))
    if args.release:
        restart_units(units, home)
        result = receipt_for(call, machine, 'release', lease)
        if result.get('state') != 'released':
            raise BridgeError('Restart timer retained because control did not confirm drain release')
        for timer in timers:
            cancel_timer(timer)
        write_private(path, encode({'id': lease, 'timers': [], 'released': True}))
        return result

    if not args.duration and not args.until:
        raise BridgeError('Acquisition and renewal require --for or an exact retry --until')
    mode = 'renew' if args.renew else 'acquire'
    renew_from = None
    if args.renew:
        if previous.get('stop_confirmed'):
            renew_from = {key: previous[key] for key in ('timer', 'restart_at')}
        else:
            renew_from = previous.get('renew_from')
        verify_renewal_guard(renew_from, units, timers)
    if mode == 'acquire' and (previous.get('id') != lease or not previous.get('timer')):
        verify_local_owner(units, home)
    if args.until:
        until = utc(args.until)
    else:
        observed = receipt_for(call, machine, 'status')
        until = utc(observed['now']) + timedelta(seconds=args.duration)
    until_wire = until.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')
    suffix = sha256(until_wire.encode()).hexdigest()[:16]
    timer = prefix + lease + '-' + suffix
    exact_replay = previous.get('id') == lease and previous.get('timer') == timer
    if args.renew and previous.get('renew_from') and not exact_replay:
        raise BridgeError('Retry the original renewal deadline or explicitly release the lease')
    print(f'drain_id={lease} until={until_wire}', file=sys.stderr, flush=True)
    started = boot_time()
    fields = {'until': until_wire}
    if args.force:
        fields['force'] = True
    result = receipt_for(call, machine, mode, lease, **fields)
    if result.get('state') != 'active' or utc(result.get('expires_at')) != until:
        raise BridgeError('Control did not confirm the exact active drain deadline')
    checked = boot_time()
    restart_at = math.floor((checked + remaining(result, checked - started)) * 1_000_000_000)
    if exact_replay:
        if previous.get('stop_confirmed'):
            for old_timer in timers:
                if old_timer != timer:
                    cancel_timer(old_timer)
            if timers != [timer]:
                write_private(path, encode(dict(previous, timers=[timer])))
            return result
        restart_at = min(restart_at, previous['restart_at'])
    all_timers = list(dict.fromkeys([*timers, timer]))
    entry = {'id': lease, 'timers': all_timers, 'timer': timer, 'restart_at': restart_at,
             'stop_confirmed': False}
    if args.renew:
        entry['renew_from'] = renew_from
    if not exact_replay:
        # An ambiguous systemd reply may leave a running or elapsed guard.
        # Publish its identity before dispatch so replay never launches it again.
        write_private(path, encode(entry))
    if not timer_active(timer):
        if exact_replay or restart_at <= boot_time() * 1_000_000_000:
            raise BridgeError('Drain lease elapsed before the local restart was armed')
        system('systemd-run', '--user', '--unit=' + timer, '--property=Type=exec',
               sys.executable, str(Path(__file__).resolve()), machine, str(restart_at), str(int(len(units) > 1)))
    if not timer_active(timer) or boot_time() * 1_000_000_000 >= restart_at:
        raise BridgeError('Local restart timer is not active')
    if args.renew:
        verify_renewal_guard(renew_from, units, timers)
        cancel_timer(renew_from['timer'])
        if (boot_time() * 1_000_000_000 >= renew_from['restart_at'] or not units_stopped(units)
                or not timer_active(timer)):
            raise BridgeError('Previous restart guard may have started the connector during renewal')
        del entry['renew_from']
    else:
        try:
            system('systemctl', '--user', 'stop', *units)
        finally:
            if boot_time() * 1_000_000_000 >= restart_at or not timer_active(timer):
                restart_units(units, home)
    entry['stop_confirmed'] = True
    write_private(path, encode(entry))
    for old_timer in timers:
        if old_timer != timer:
            cancel_timer(old_timer)
    write_private(path, encode(dict(entry, timers=[timer])))
    return result


def execute(args):
    try:
        if args.force and (not args.owner_creds or args.status or args.release):
            raise BridgeError('Only the owner may force an acquisition or renewal')
        if (args.status or args.release) and (args.duration or args.until):
            raise BridgeError('A drain deadline applies only to acquisition and renewal')
        if args.until and not args.id:
            raise BridgeError('Retrying a drain deadline requires --id')
        if args.status and args.id:
            raise BridgeError('Drain status accepts only a machine selector')
        from csl_move_operator import call_delegate

        def call(request):
            if args.owner_creds:
                return run_cli(call_owner(args.nats_config, args.owner_creds, request))
            return run_cli(call_delegate(args.nats_config, args.delegate_creds, request))

        home = config(args.nats_config, load_agents=False)['connector_home']
        if args.status:
            result = receipt_for(call, args.machine, 'status')
        else:
            if sys.platform != 'linux':
                raise BridgeError('Connector drain requires a Linux user systemd instance')
            import fcntl

            root = private_directory(private_directory(home) / 'drain', create=True)
            fd = os.open(root / 'local.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                result = manage(args, call, home, root / (args.machine + '.json'))
    except (BridgeError, KeyError, OSError, ValueError) as exc:
        raise SystemExit(str(exc)) from None
    print(encode(result))


if __name__ == '__main__':
    restart_guard()
