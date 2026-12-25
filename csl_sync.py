"""Explicit opt-in sync CLI. No startup side effects, daemon or provider parsing."""
from csl_sync_fs import NO_WINDOW
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
import uuid
import threading
import urllib.parse
import webbrowser

from csl_sync_auth import Tokens, discover
from csl_sync_engine import Collector, PROVIDERS, Providers
from csl_sync_fs import WINDOWS, protect_fd, protect_path, reparse, replace
from csl_sync_http import HTTP, Registry, checked_url
from csl_sync_state import State, SyncError, exclusive, now, private_json, read_private_json
from csl_sync_watch import FIRST_PASS_ENV, LOCK_ENV, WATCH_TERMINAL_EXIT, pass_lock

WARNING = ('Raw sync uploads the complete transcript bytes and supported companion files, '
           'including any secrets they contain. It does not scrub or encrypt them for the registry. '
           'Only enable it for a registry and account you trust. Nothing syncs until you sign in and run sync.')



def sign_in_retry_command(argv, windows=None):
    if windows is None:
        windows = os.name == 'nt'
    if windows:
        # PowerShell needs the call operator for a quoted executable path.
        return '& ' + ' '.join("'" + arg.replace("'", "''") + "'" for arg in argv)
    return shlex.join(argv)


def launch_collector_browser(url):
    # Desktop launchers can block. They must not delay callback handling,
    # progress or the approval deadline. No worker output may outlive sign-in.
    def launch():
        try:
            webbrowser.open(url)
        except (webbrowser.Error, OSError):
            pass
    worker = threading.Thread(target=launch, daemon=True)
    worker.start()
    return worker


def headless_sign_in():
    # Only infer absence on Linux without a graphical session or an explicitly
    # configured browser. Remote/manual callback setups retain their own mode.
    return (sys.platform.startswith('linux') and not any(
        os.environ.get(key) for key in ('DISPLAY', 'WAYLAND_DISPLAY', 'BROWSER')))


def sign_in_identity(state, settings, value, expected_account=None, *, tokens=None, device_id=None):
    """Validate fresh approval before saving tokens; no registration or uploads."""
    url = urllib.parse.urlsplit(settings['token_endpoint'])
    origin = urllib.parse.urlunsplit((url.scheme, url.netloc, '', '', ''))
    if tokens is not None:
        # Reuse retains ordinary forced-refresh and local-revocation handling.
        identity = Registry(origin, tokens).call('POST', '/session-registry/authorize', body={'action': 'write'})
    else:
        identity = HTTP().request(origin + '/session-registry/authorize', 'POST', data=b'{"action":"write"}',
            headers={'Authorization': 'Bearer ' + value['access_token'], 'Content-Type': 'application/json'}, retry=False)
    account = identity.get('account_id')
    if (identity.get('kind') != 'collector' or identity.get('device_id') != (device_id or state.get('device_id')) or
            not isinstance(account, str) or re.fullmatch(r'[0-9a-f]{24}', account) is None or
            (expected_account is not None and account != expected_account)):
        raise SyncError('sign_in_owner_mismatch')
    return {'account_id': account, 'device_id': identity['device_id']}


def reuse_sign_in(state, args):
    """Explicit setup fast path, also safe while watch owns the profile lock."""
    settings = state.get('settings', {})
    tokens = Tokens(state.root, settings)
    if not settings.get('enabled') or not tokens.status()['signed_in']:
        return False
    expected = {'endpoint': checked_url(args.endpoint), 'discovery_url': checked_url(args.discovery_url),
                'client_id': args.client_id, 'scope': args.scope, 'audience': args.audience,
                'kind': args.kind, 'environment': args.environment_name, 'label': args.label}
    if any(settings.get(key) != value for key, value in expected.items()):
        raise SyncError('sign_in_profile_mismatch')
    # Refresh uses oauth.lock; no settings, checkpoint or registration writes.
    identity = sign_in_identity(state, settings, None,
                                getattr(args, 'expected_account_id', None), tokens=tokens)
    print(json.dumps({'authentication': tokens.status(), 'enabled': True,
                      'sync_started': False, 'reused': True, **identity}))
    return True


def collector_launcher():
    """Argv prefix that starts this collector exactly as typed in a normal terminal."""
    entry = Path(__file__).resolve().with_name('csl')
    found = shutil.which('csl')
    if found and Path(found).resolve() == entry:
        return ['csl']
    # Guided setups do not put csl on PATH (and Windows cannot run the
    # extensionless entry), so name the private runtime and entry point.
    runtime = sys.executable
    if runtime.lower().endswith('pythonw.exe'):
        # A windowless runtime would hide the device code from the user.
        runtime = runtime[:-len('pythonw.exe')] + 'python.exe'
    return [runtime, '-E', str(entry)]


def device_removed(state):
    """This installation was removed from the account (Devices -> Remove).
    Only a sign-in with a new installation ID can bring the machine back."""
    removed = state.get('removed_device_id')
    return removed is not None and removed == state.get('device_id')


MAX_REMOVED_INSTALLATIONS = 8


def record_removed_installation(state):
    """R9-11c: before a new installation ID replaces this profile's, keep the
    old one when the Registry reported it removed (device_removed), so this
    machine's Host can still accept what that installation recorded here. A
    re-enrollment without that report records nothing."""
    previous = state.get('device_id')
    if not isinstance(previous, str) or state.get('removed_device_id') != previous:
        return
    history = [d for d in (state.get('removed_installations') or []) if isinstance(d, str) and d != previous]
    state.set('removed_installations', (history + [previous])[-MAX_REMOVED_INSTALLATIONS:])


def removed_installations(state):
    """Local only: this profile's earlier installation IDs the Registry removed."""
    current = state.get('device_id')
    return [d for d in (state.get('removed_installations') or []) if isinstance(d, str) and d != current]


def recovery_action(state, settings, authentication):
    reason = state.get('last_error')
    auth_state = authentication.get('state')
    if device_removed(state):
        reason = 'device_removed'
    elif auth_state == 'inflight' and not settings.get('refresh_replay_grace_seconds'):
        reason = 'refresh_outcome_unknown'  # retried renewals are not a sign-in
    elif auth_state in ('revoked', 'signed_out'): reason = 'sign_in_required'
    if reason not in ('refresh_outcome_unknown', 'sign_in_required', 'credential_revoked', 'device_removed'):
        return None
    keys = ('endpoint', 'discovery_url', 'client_id')
    if not all(isinstance(settings.get(key), str) and settings[key] for key in keys):
        return {'reason': reason, 'command': None, 'argv': None}
    argv = collector_launcher() + ['sync', '--home', str(state.root), 'sign-in']
    for key in keys + ('scope', 'audience', 'label', 'kind', 'environment'):
        value = settings.get(key)
        if value:
            option = 'environment-name' if key == 'environment' else key.replace('_', '-')
            argv.extend(['--' + option, str(value)])
    # R9-8: a removed installation is often re-enrolled from another screen
    # (a Vitral terminal or SSH), where no local browser can complete a
    # loopback callback: its recovery always uses the device code, on every OS.
    device_code = bool(settings.get('device_code')) or reason == 'device_removed'
    if settings.get('manual_browser') and not device_code:
        argv.append('--manual-browser')
    if device_code:
        argv.append('--device-code')
    if settings.get('expected_account_id'):
        argv.extend(['--expected-account-id', settings['expected_account_id']])
    if type(settings.get('callback_port')) is int and not device_code:
        argv.extend(['--callback-port', str(settings['callback_port'])])
    if type(settings.get('refresh_replay_grace_seconds')) is int:
        argv.extend(['--refresh-replay-grace-seconds', str(settings['refresh_replay_grace_seconds'])])
    if WINDOWS:
        # A Windows collector task ends while signed out and only starts at
        # logon; the person who runs this command expects syncing to resume.
        argv.append('--start-service')
    if reason == 'device_removed':
        argv.append('--new-installation')
    instructions = None
    if not device_code and ('manual_browser' not in settings or 'callback_port' not in settings):
        instructions = 'On a headless host, add --manual-browser --callback-port PORT and forward that loopback port to your browser.'
    return dict(reason=reason, argv=argv, instructions=instructions,
                command=sign_in_retry_command(argv))


REFRESH_RUNNING_SECONDS = 60


def authentication_status(root, settings):
    """Token status, telling a refresh that is running from one that was left
    unfinished. A refresh saves refresh_state='inflight' before it contacts the
    issuer and holds oauth.lock until it saves the result; only an inflight
    state with that lock free has an unknown outcome and needs sign-in (T111)."""
    tokens = Tokens(root, settings)
    status = tokens.status()
    if status['state'] != 'inflight':
        return status
    # The lock alone is not enough: sign-in holds it while the browser waits.
    # A refresh exchange is at most two 15 s requests, so only one that began
    # within REFRESH_RUNNING_SECONDS can be the lock holder.
    started = (read_private_json(tokens.path) or {}).get('refresh_started_at')
    if type(started) not in (int, float) or not 0 <= time.time() - started < REFRESH_RUNNING_SECONDS:
        return status
    try:
        with exclusive(root, 'oauth.lock'):
            status = tokens.status()  # It may have finished just before the lock was free.
    except SyncError as error:
        if error.code != 'collector_busy': raise
        status['state'] = 'refreshing'
    return status


class _ReadOnlyState:
    """Saved collector settings, read without the collector or OAuth lock."""
    def __init__(self, root):
        self.root = root
        self.db = sqlite3.connect((root / 'state.sqlite').resolve().as_uri() + '?mode=ro', uri=True)

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM config WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default


def sign_in_state(home):
    """The sign-in way out only, for a Host that checks it often. Takes no
    lock, writes nothing and never makes this collector look busy."""
    root = Path(home).expanduser().absolute()
    result = {'schema_version': 1, 'device_id': None, 'paired': False, 'recovery': None}
    path = root / 'state.sqlite'
    if not path.is_file() or reparse(path):
        return result
    state = _ReadOnlyState(root)
    try:
        settings = state.get('settings', {})
        tokens = Tokens(root, settings)
        authentication = tokens.status()
        if authentication['state'] == 'inflight':
            # As authentication_status, without its lock: a refresh that began
            # within REFRESH_RUNNING_SECONDS is running, not lost (T111).
            started = (read_private_json(tokens.path) or {}).get('refresh_started_at')
            if type(started) in (int, float) and 0 <= time.time() - started < REFRESH_RUNNING_SECONDS:
                authentication['state'] = 'refreshing'
        result.update(device_id=state.get('device_id'),
                      paired=bool(authentication['signed_in'] and state.get('registered', False)))
        recovery = recovery_action(state, settings, authentication)
        if recovery:
            result.update(recovery=recovery, paired=False)
    finally:
        state.db.close()
    return result


def status_snapshot(state):
    settings = state.get('settings', {})
    result = state.status()
    result['authentication'] = authentication_status(state.root, settings)
    result['enabled'] = bool(settings.get('enabled'))
    result.update(schema_version=1, paired=bool(result['authentication']['signed_in'] and state.get('registered', False)),
                  policy=state.get('selection_policy', {'selection': 'legacy', 'configured_at': None, 'limit': None, 'folders': []}))
    try:
        with exclusive(state.root): running = False
    except SyncError as error:
        if error.code != 'collector_busy': raise
        running = True
    busy = running
    running = busy and state.get('lock_action') in ('run', 'watch')
    result['collector'] = {'running': running, 'busy': busy}
    from csl_sync_watch import WATCH_ERROR_REPEATS
    watch_error = state.get('watch_error')
    if isinstance(watch_error, dict) and watch_error.get('repeats', 0) >= WATCH_ERROR_REPEATS:
        result['collector']['watch_error'] = watch_error
    from csl_sync_watch import watch_identity
    owner = watch_identity(state) if busy else None
    if owner is not None:
        result['collector'].update(running=True, watch_pid=owner['pid'], watch_birth=owner['birth'])
    rows = result['sessions']
    included = [row for row in rows if row['selected']]
    result['totals'] = dict(selected=len(included), synced=sum(row['status'] == 'synced' for row in included),
                            pending=sum(row['status'] not in ('synced', 'moved') for row in included),
                            moved=sum(row['status'] == 'moved' for row in included),
                            excluded=state.db.execute('SELECT COUNT(*) FROM selections WHERE included=0').fetchone()[0],
                            synced_bytes=sum(row['synced_bytes'] for row in included),
                            planned_bytes=sum(row['planned_bytes'] for row in included))
    recovery = recovery_action(state, settings, result['authentication'])
    if recovery:
        result['recovery'] = recovery
        result['paired'] = False
    return result


def print_status(result, *, verbose=False):
    totals = result['totals']
    running = result['collector']['running']
    print(f"Collector {'running' if running else 'stopped'}; {'paired' if result['paired'] else 'not paired'}; policy {result['policy']['selection']}.")
    moved = f", {totals['moved']} moved to another machine" if totals.get('moved') else ''
    print(f"{totals['synced']} synced, {totals['pending']} pending{moved}, {totals['excluded']} excluded; {totals['synced_bytes']}/{totals['planned_bytes']} bytes uploaded.")
    if result.get('last_error'): print('Last error: ' + result['last_error'])
    if result['collector'].get('watch_error'):
        fault = result['collector']['watch_error']
        print(f"Collector retrying after a repeated error: {fault['error']}"
              f"{' (' + fault['message'] + ')' if fault.get('message') else ''}, {fault['repeats']} times since {fault['since']}.")
    if result.get('last_error') == 'workload_text_format_refused':
        print('Upload refused: unsupported workload transcript schema or version; update the managed collector. Source files are unchanged.')
    recovery = result.get('recovery')
    if recovery:
        print('Sign in again: ' + (recovery['command'] or 'csl sync sign-in --help'))
        if recovery.get('instructions'): print(recovery['instructions'])
    if verbose:
        for row in result['sessions']:
            if row['status'] == 'moved':
                where = f" (device {row['moved_to'][:8]})" if row.get('moved_to') else ''
                print(f"{row['provider']} {row['native_id']} moved to another machine{where}")
                continue
            print(f"{row['provider']} {row['native_id']} {row['status']} {row['last_error'] or ''}")
    if running:
        print('You can close this status view; the collector continues running.')
    else:
        print('This view does not start uploads; start your configured collector service to sync.')


def configure_choice(state, selection=None, *, limit=None, folders=()):
    from csl_sync_policy import configure
    if selection is None:
        if not sys.stdin.isatty():
            raise SyncError('selection_required')
        print('Upload sessions: 1) New only [default]  2) Last N and new  3) Everything  4) By folder', file=sys.stderr)
        def answer(prompt):
            try: return input(prompt).strip()
            except EOFError: raise SyncError('selection_cancelled') from None
        choice = answer('Choice [1]: ') or '1'
        selection = {'1': 'new', '2': 'last', '3': 'all', '4': 'folders'}.get(choice)
        if selection is None: raise SyncError('invalid_selection_policy')
        if selection == 'last':
            try: limit = int(answer('How many recent sessions? [30]: ') or '30')
            except ValueError: raise SyncError('invalid_selection_limit') from None
        elif selection == 'folders':
            paths = []
            while True:
                value = answer('Folder (empty to finish): ')
                if not value: break
                paths.append(value)
            folders = paths
    rows = []
    if selection == 'last':
        sources = Providers(state.root)
        for provider in PROVIDERS:
            rows.extend({**row, 'provider': provider} for row in sources.list_sessions(provider))
    return configure(state, selection, limit=limit, folders=folders, rows=rows)


def command(args, csl):
    _command(args, csl)
    if args.sync_action == 'sign-in' and getattr(args, 'start_service', False) and WINDOWS:
        start_windows_collector(args.sync_home)


# Start this user's own collector task for this state directory, if it is not
# running. Runs after sign-in has released the collector lock. Best effort: a
# failure only tells the person how to start it.
START_WINDOWS_COLLECTOR = r'''
$ErrorActionPreference = 'Stop'
$me = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$want = [IO.Path]::GetFullPath($env:CSL_SYNC_HOME).TrimEnd('\')
foreach ($task in @(Get-ScheduledTask -TaskPath '\')) {
    $sid = [string]$task.Principal.UserId
    if ($sid -notmatch '^S-1-') {
        try { $sid = ([Security.Principal.NTAccount]::new($sid)).Translate([Security.Principal.SecurityIdentifier]).Value } catch { continue }
    }
    if ($sid -ine $me -or @($task.Actions).Count -ne 1) { continue }
    $match = [regex]::Match([string]$task.Actions[0].Arguments, '^"([^"]+)" "([^"]+)" ([A-Za-z0-9+/]+=*)$')
    if (-not $match.Success -or [IO.Path]::GetFileName($match.Groups[1].Value) -ine 'run-sync-task.py') { continue }
    if ([IO.Path]::GetFullPath($match.Groups[2].Value).TrimEnd('\') -ine $want) { continue }
    if ($task.State -ne 'Running') { Start-ScheduledTask -TaskName $task.TaskName -TaskPath '\' }
    'started'; exit 0
}
'missing'
'''


def start_windows_collector(home):
    import base64
    import subprocess
    env = dict(os.environ, CSL_SYNC_HOME=str(home))
    # Encoded, so no command-line quoting can change the script.
    script = base64.b64encode(START_WINDOWS_COLLECTOR.encode('utf-16-le')).decode('ascii')
    try:
        result = subprocess.run(['powershell.exe', '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass',
                                 '-EncodedCommand', script], env=env, capture_output=True, text=True, timeout=60, creationflags=NO_WINDOW)
        outcome = result.stdout.strip().splitlines()[-1:] if result.returncode == 0 else []
    except (OSError, subprocess.SubprocessError):
        outcome = []
    if outcome == ['started']:
        print('Collector service started; syncing resumes.', file=sys.stderr, flush=True)
    else:
        print('Signed in. Start your collector service (or sign out of Windows and back in) to resume syncing.',
              file=sys.stderr, flush=True)


def _command(args, csl):
    state = None
    workspace = args.sync_action in ('workspace-push', 'workspace-fetch')
    workspace_request = None
    try:
        standalone_request = None
        if args.sync_action == 'standalone-writer':
            from csl_sync_mutation import read_wire
            standalone_request = read_wire(sys.stdin.buffer)
            if standalone_request.get('action') == 'source-release-evidence':
                from csl_standalone_preflight import observe_source
                print(json.dumps(observe_source(args.sync_home, standalone_request), separators=(',', ':')), flush=True)
                return
            if standalone_request.get('action') == 'target-probe':
                from csl_standalone_preflight import observe
                print(json.dumps(observe(args.sync_home, standalone_request), separators=(',', ':')), flush=True)
                return
            if standalone_request.get('action') == 'cancel-readback':
                from csl_standalone_cancel import observe
                print(json.dumps(observe(args.sync_home, standalone_request), separators=(',', ':')), flush=True)
                return
        if workspace:
            from csl_sync_mutation import read_wire
            from csl_workspace import validate_push, validate_fetch
            workspace_request = (validate_fetch if args.sync_action == 'workspace-fetch' else validate_push)(read_wire(sys.stdin.buffer))
        if (workspace or args.sync_action in ('attest-installation', 'removed-installations', 'recover-connect-enrollment', 'standalone-writer', 'bind-host-environment')) and not (Path(args.sync_home).expanduser() / 'state.sqlite').is_file():
            raise SyncError('sign_in_required')
        if args.sync_action == 'sign-in-state':
            print(json.dumps(sign_in_state(args.sync_home), separators=(',', ':')), flush=True)
            return
        state = State(args.sync_home)
        action = args.sync_action
        if (action == 'sign-in' and getattr(args, 'reuse_existing', False) and not getattr(args, 'new_installation', False)
                and not device_removed(state) and reuse_sign_in(state, args)):
            return
        if action == 'bind-host-environment':
            from csl_sync_mutation import read_wire
            from csl_sync_host_binding import validate, bind
            request = validate(read_wire(sys.stdin.buffer))
            print(json.dumps(bind(state, request), separators=(',', ':')), flush=True)
            return
        if workspace:
            from csl_sync_mutation import submit
            receipt = submit(state, workspace_request)
            print(json.dumps(receipt, separators=(',', ':')), flush=True)
            if 'error' in receipt:
                raise SystemExit(75 if receipt['retryable'] else 1)
            return
        if action == 'standalone-writer':
            from csl_sync_mutation import read_wire, submit
            if standalone_request.get('action') == 'cancel':
                from csl_standalone_cancel import validate
            else:
                from csl_standalone_writer import validate
            request = validate(standalone_request)
            receipt = submit(state, request)
            print(json.dumps(receipt, separators=(',', ':')), flush=True)
            if 'error' in receipt:
                raise SystemExit(1)
            return
        if action == 'recover-connect-enrollment':
            from csl_sync_recovery import read_request, recover
            request = read_request(sys.stdin.buffer)
            print(json.dumps(recover(state, request, consent=args.consent), separators=(',', ':')))
            return
        if action == 'attest-installation':
            print(json.dumps(attest_installation(state), separators=(',', ':')))
            return
        if action == 'removed-installations':
            print(json.dumps({'removed_installations': removed_installations(state)}, separators=(',', ':')))
            return
        if action == 'status':
            while True:
                result = status_snapshot(state)
                if args.json:
                    print(json.dumps(result, separators=(',', ':')), flush=True)
                else:
                    print_status(result, verbose=args.verbose)
                    sys.stdout.flush()
                if not getattr(args, 'follow', False): return
                time.sleep(args.interval)
        if action == 'watch':
            notice_from = getattr(args, 'notice_from', None)
            notice_machine = getattr(args, 'notice_machine', None)
            if (notice_from or notice_machine) and not all(
                    isinstance(value, str) and re.fullmatch(r'[a-z0-9][a-z0-9-]{1,62}', value)
                    for value in (notice_from, notice_machine)):
                raise SyncError('invalid_stop_notice_config')
            settings = state.get('settings', {})
            if not settings.get('enabled') or not Tokens(state.root, settings).status()['signed_in']:
                raise SyncError('sign_in_required')
            from csl_sync_cache import CachedProviders
            from csl_sync_watch import watch, wait_while_removed
            import csl_sync_providers
            while True:
                # A removed installation idles here, without the collector lock,
                # so its new-installation sign-in can run; it never crash-loops.
                wait_while_removed(state, device_removed)
                from csl_sync_writer import adopt_previous_installation
                adopt_previous_installation(state)
                settings = state.get('settings', {})
                if not settings.get('enabled') or not Tokens(state.root, settings).status()['signed_in']:
                    raise SyncError('sign_in_required')
                try:
                    watch(args, state, CachedProviders(csl_sync_providers, state.root))
                    return
                except SyncError as error:
                    if error.code != 'device_removed':
                        raise
                    state.set('removed_device_id', state.get('device_id'))
        if action == 'pull':
            # Read-only download with this device's own sign-in. It must not take the
            # collector lock, or it would fail on every host where sync watch runs;
            # token refresh serializes on its own lock.
            settings = state.get('settings', {})
            if not settings.get('enabled'):
                raise SyncError('sign_in_required')
            tokens = Tokens(state.root, settings)
            if not tokens.status()['signed_in']:
                raise SyncError('sign_in_required')
            print(json.dumps(pull(Registry(settings['endpoint'], tokens), args.session_id,
                                  args.out_dir or state.root / 'pulled'), separators=(',', ':')))
            return
        under_watcher = action == 'run' and LOCK_ENV in os.environ
        if under_watcher:
            from csl_sync_watchdog import start as start_watchdog
            start_watchdog(state.root)
        watch_startup = (action == 'run' and LOCK_ENV in os.environ
                         and os.environ.pop(FIRST_PASS_ENV, None) == '1')
        with pass_lock(state.root):
            state.set('lock_action', action)
            if action == 'configure':
                policy = configure_choice(state, args.selection, limit=args.limit, folders=args.folder or [])
                print(json.dumps({'policy': policy, 'remote_deleted': False}))
                return
            if action in ('include', 'exclude'):
                state.select(args.provider, args.native_id, action == 'include')
                print(json.dumps({'provider': args.provider, 'included': action == 'include', 'remote_deleted': False}))
                return
            if action == 'sign-in':
                print(WARNING, file=sys.stderr)
                # Preserve installed collectors' legacy selection; new installs anchor once.
                if state.get('selection_policy') is None and not state.get('settings'):
                    configure_choice(state, None if sys.stdin.isatty() else 'new')
                state.set('registered', False)
                settings = {'endpoint': checked_url(args.endpoint), 'client_id': args.client_id,
                            'discovery_url': checked_url(args.discovery_url), 'scope': args.scope,
                            'audience': args.audience, 'refresh_replay_grace_seconds': args.refresh_replay_grace_seconds,
                            'label': args.label, 'kind': args.kind, 'environment': args.environment_name,
                            'enabled': False, 'manual_browser': bool(getattr(args, 'manual_browser', False)),
                            'device_code': bool(getattr(args, 'device_code', False)),
                            'expected_account_id': getattr(args, 'expected_account_id', None),
                            'callback_port': getattr(args, 'callback_port', 0)}
                state.set('settings', settings)
                settings.update(discover(settings['discovery_url']))
                device_code = (settings['device_code'] or (
                    not settings['manual_browser'] and not settings['callback_port'] and
                    settings.get('device_authorization_endpoint') and headless_sign_in()))
                settings['device_code'] = bool(device_code)
                requested_grace = args.refresh_replay_grace_seconds
                advertised_grace = settings.get('refresh_replay_grace_seconds')
                settings['refresh_replay_grace_seconds'] = (
                    min(requested_grace, advertised_grace) if requested_grace is not None and advertised_grace is not None
                    else requested_grace if requested_grace is not None else advertised_grace or 0)
                state.set('settings', settings)
                # A removed installation can never sync again under its old ID:
                # approve a new one, and keep the old ID until approval succeeds.
                new_installation = getattr(args, 'new_installation', False) or device_removed(state)
                options = {'device_id': str(uuid.uuid4()) if new_installation else state.get('device_id'),
                           'device_label': args.label,
                           'callback_port': getattr(args, 'callback_port', 0),
                           'timeout': getattr(args, 'sign_in_timeout', 180)}
                print('COLLECTOR approval: allow this collector to sync sessions. Machine approval is a separate setup step.', file=sys.stderr, flush=True)
                options['progress'] = lambda remaining: print(
                    f'Waiting for COLLECTOR approval in your browser ({remaining}s remaining)...',
                    file=sys.stderr, flush=True)
                def open_collector_browser(url):
                    print('COLLECTOR sign-in URL (open this link if the browser does not appear):\n' + url,
                          file=sys.stderr, flush=True)
                    print('This collector uses a browser link; no user code is required.', file=sys.stderr, flush=True)
                    print('Requesting browser open; if it does not appear, open the COLLECTOR sign-in URL above.',
                          file=sys.stderr, flush=True)
                    launch_collector_browser(url)
                    return True  # Manual approval can still complete the loopback flow.
                options['browser'] = open_collector_browser
                authorization_file = state.root / 'authorization.json'
                if getattr(args, 'manual_browser', False):
                    def manual_browser(url):
                        private_json(authorization_file, {'authorization_url': url})
                        print('Open authorization.json in the selected private sync state directory with your browser; waiting for the loopback callback.', file=sys.stderr)
                        return True
                    options['browser'] = manual_browser
                try:
                    tokens = Tokens(state.root, settings)
                    identity = {}
                    def validate_identity(value):
                        identity.update(sign_in_identity(state, settings, value, settings['expected_account_id'],
                                                         device_id=options['device_id']))
                    if device_code:
                        print('Use a browser on any device to approve this COLLECTOR.', file=sys.stderr, flush=True)
                        def display_device_code(url, code):
                            print('COLLECTOR verification URL: ' + url + '\nCOLLECTOR user code: ' + code,
                                  file=sys.stderr, flush=True)
                        try:
                            result = tokens.sign_in_device_code(display=display_device_code,
                                device_id=options['device_id'], device_label=args.label,
                                expected_account_id=settings['expected_account_id'],
                                timeout=options['timeout'], progress=options['progress'],
                                validate=validate_identity)
                        except SyncError as error:
                            if getattr(args, 'device_code', False) or error.code != 'device_code_unavailable':
                                raise
                            device_code = False
                            settings['device_code'] = False
                            state.set('settings', settings)
                            print('Device approval is unavailable for this client; using COLLECTOR browser sign-in.',
                                  file=sys.stderr, flush=True)
                    if not device_code:
                        if settings['expected_account_id'] or new_installation:
                            options['validate'] = validate_identity
                        result = tokens.sign_in(**options)
                finally:
                    if getattr(args, 'manual_browser', False): authorization_file.unlink(missing_ok=True)
                if new_installation:
                    from csl_sync_writer import adopt_previous_installation
                    record_removed_installation(state)
                    state.set('device_id', options['device_id'])
                    state.set('removed_device_id', None)
                    adopt_previous_installation(state)
                state.reset_checkpoints()
                settings.update(enabled=True, enabled_at=now())
                state.set('settings', settings)
                state.set('last_error', None)
                print(json.dumps({'authentication': result, 'enabled': True, 'sync_started': False, **identity}))
                return
            settings = state.get('settings', {})
            if action == 'sign-out':
                Tokens(state.root, settings).revoke_locally()
                settings['enabled'] = False
                state.set('settings', settings)
                print(json.dumps({'signed_in': False, 'remote_revocation': False, 'sync_enabled': False}))
                return
            if not settings.get('enabled'):
                raise SyncError('sign_in_required')
            tokens = Tokens(state.root, settings, watch_startup=watch_startup)
            if not tokens.status()['signed_in']:
                raise SyncError('sign_in_required')
            registry = Registry(settings['endpoint'], tokens)
            if action == 'register-device':
                # Registration needs no provider discovery or transcript reads.
                result = Collector(state, registry, None).register()
                print(json.dumps({'device_id': state.get('device_id'), 'registered': True}))
                return
            if action == 'release-writer':
                from csl_sync_writer import Writer, native_id, native_lock, require_stopped
                from csl_sync_providers import _resolve, _metadata
                native_id(args.native_id)
                native_id(args.registry_session_id)
                native_id(args.expected_snapshot_id)
                native_id(args.expected_device_id)
                if not 0 <= args.expected_generation < 2**63 - 1:
                    raise SyncError('invalid_writer_generation')
                with native_lock(args.provider, args.native_id):
                    require_stopped(args.provider, args.native_id)
                    writer = Writer(state, registry)
                    writer.attest(args.expected_device_id)
                    local = state.session(args.provider, args.native_id).get('writer', {})
                    if local.get('state') not in ('releasing', 'released'):
                        root, path = _resolve(args.provider, args.native_id, None)
                        metadata = _metadata(args.provider, path, root, 0)
                        # Keep the same native lock through flush and remote release.
                        Collector(state, registry, Providers())._sync_session(args.provider, args.native_id, metadata)
                    result = writer.release(args.provider, args.native_id,
                        registry_id=args.registry_session_id, snapshot=args.expected_snapshot_id,
                        generation=args.expected_generation, expected_device=args.expected_device_id)
                print(json.dumps(result))
                return
            from csl_standalone_writer import publish_writer_location
            providers = Providers(state.root)
            # Under the watcher, a pass gives way to a queued move request
            # (release, readback, stage...) instead of making it wait it out.
            from csl_sync_mutation import queued_kind
            directory = state.root / 'writer-mutation'
            collector = Collector(state, registry, providers, on_writer_synced=publish_writer_location,
                                  yield_probe=(lambda: queued_kind(directory)) if under_watcher else None)
            result = collector.run(days=None if args.all else args.days, providers=args.providers or PROVIDERS,
                                   budget_seconds=args.budget_seconds, budget_bytes=args.budget_bytes)
            print(json.dumps(result, separators=(',', ':')), flush=True)
            if result['errors']: raise SystemExit(2)
    except SyncError as error:
        if workspace and workspace_request is not None:
            from csl_workspace_response import failure
            receipt = failure(workspace_request, error)
            print(json.dumps(receipt, separators=(',', ':')), flush=True)
            raise SystemExit(75 if receipt['retryable'] else 1) from None
        attesting = workspace or args.sync_action in ('attest-installation', 'removed-installations', 'recover-connect-enrollment', 'standalone-writer', 'bind-host-environment')
        if state is not None and not workspace and args.sync_action not in ('status', 'attest-installation', 'removed-installations', 'recover-connect-enrollment', 'standalone-writer', 'bind-host-environment'): state.set('last_error', error.code)
        if state is not None and error.code == 'device_removed':
            state.set('removed_device_id', state.get('device_id'))
        if args.sync_action == 'sign-in' and error.code == 'sign_in_timeout' and state is not None:
            recovery = recovery_action(state, state.get('settings', {}), {'state': 'signed_out'})
            retry = recovery['argv'] + ['--sign-in-timeout', str(getattr(args, 'sign_in_timeout', 180))]
            retry_command = sign_in_retry_command(retry)
            print("sign_in_timeout: the code expired or wasn't approved; run " + retry_command + ' to try again',
                  file=sys.stderr, flush=True)
        print(json.dumps({'state': 'stopped', 'error': error.code, 'retryable': error.retryable}), file=sys.stderr)
        if args.sync_action == 'watch' and not error.retryable and error.code != 'collector_busy':
            from csl_sync_watch import send_stop_notice
            send_stop_notice(args, error.code)
            raise SystemExit(WATCH_TERMINAL_EXIT) from None
        raise SystemExit((75 if error.retryable or error.code == 'collector_busy' else 1) if attesting else 2) from None
    except KeyboardInterrupt:
        print(json.dumps({'state': 'stopped', 'reason': 'interrupted'}), file=sys.stderr)
        raise SystemExit(130) from None
    except (OSError, ValueError, KeyError, sqlite3.Error):
        if workspace and workspace_request is not None:
            from csl_workspace_response import failure
            print(json.dumps(failure(workspace_request, SyncError('workspace_outcome_unknown', retryable=True)), separators=(',', ':')), flush=True)
            raise SystemExit(75) from None
        print(json.dumps({'state': 'stopped', 'error': 'sync_failed'}), file=sys.stderr)
        raise SystemExit(1 if args.sync_action in ('attest-installation', 'removed-installations', 'recover-connect-enrollment', 'standalone-writer', 'bind-host-environment') else 2) from None
    finally:
        if state is not None: state.close()


def attest_installation(state):
    """Server-attested installation identity; never reads or uploads transcripts.

    The embedding host enforces a seven-second wall-clock limit. Each network
    operation uses two seconds, including the existing bounded refresh replay.
    """
    import uuid
    from csl_sync_writer import Writer
    settings = state.get('settings', {})
    if not settings.get('enabled'):
        raise SyncError('sign_in_required')
    device = state.get('device_id')
    try:
        if not isinstance(device, str) or str(uuid.UUID(device)) != device:
            raise ValueError
    except (ValueError, AttributeError):
        raise SyncError('writer_device_required') from None
    http = HTTP(timeout=2, attempts=1)
    tokens = Tokens(state.root, settings, http=http, allow_inflight_replay=False)
    account = Writer(state, Registry(settings['endpoint'], tokens, http=http)).attest(device)
    if not isinstance(account, str) or re.fullmatch(r'[0-9a-f]{24}', account) is None:
        raise SyncError('writer_device_required')
    return {'account_id': account, 'device_id': device}


MAX_PULL = 2 * 1024 ** 3
SESSION_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}')


def output_directory(path):
    """Use an existing directory as it is; only a directory we create gets mode 0700."""
    path = Path(path).expanduser().absolute()
    if reparse(path):
        raise SyncError('unsafe_output_directory')
    if WINDOWS:
        from csl_sync_state import private_directory
        return private_directory(path)
    if not path.exists():
        path.mkdir(parents=True, mode=0o700)
    info = path.stat()
    if info.st_uid != os.getuid() or not stat.S_ISDIR(info.st_mode):
        raise SyncError('unsafe_output_directory')
    return path


PULL_RETRY_DELAYS = (1, 2, 4, 8, 16, 16)


def _pull_once(registry, session_id, directory, target):
    fd, temporary = tempfile.mkstemp(prefix='.pull-', suffix='.part', dir=directory)
    try:
        protect_fd(fd)
        if WINDOWS:
            protect_path(Path(temporary))
        digest = hashlib.sha256()
        class Sink:
            def write(self, chunk):
                digest.update(chunk)
                os.write(fd, chunk)
        size = registry.download('/sessions/' + urllib.parse.quote(session_id, safe='') + '/package', Sink(), MAX_PULL)
        os.fsync(fd)
        os.close(fd); fd = None
        with open(temporary, 'rb') as check:
            if check.read(4) != b'PK\x03\x04':
                raise SyncError('invalid_server_response')
        replace(temporary, target); temporary = None
    finally:
        if fd is not None: os.close(fd)
        if temporary is not None: os.unlink(temporary)
    return size, digest


def pull(registry, session_id, out_dir):
    """Fetch one package the signed-in account owns into a private file.

    The registry derives the owner from this device's own token, so another
    account's session id is not_found. Nothing is written for a refused request.
    """
    if SESSION_ID.fullmatch(session_id) is None:
        raise SyncError('invalid_session_id')
    directory = output_directory(out_dir)
    filename = session_id + '.zip'
    if WINDOWS and (filename != filename.lower() or os.path.isreserved(filename)):
        # '%' separates opaque names from the lowercase canonical registry IDs.
        filename = 'session%' + hashlib.sha256(session_id.encode('ascii')).hexdigest() + '.zip'
    target = directory / filename
    # The same session can be resumed again (or retried after a failed import): replace
    # a previous pull of it atomically, but never follow a symlink or replace a non-file.
    if reparse(target) or (target.exists() and not target.is_file()):
        raise SyncError('unsafe_output_file')
    # A brief outage (a backend restart, a busy sign-in lock) must not fail a
    # Fork: the download is a read, so it is retried with backoff (~47 s).
    delays = list(PULL_RETRY_DELAYS)
    while True:
        try:
            size, digest = _pull_once(registry, session_id, directory, target)
            break
        except SyncError as error:
            if not (error.retryable or error.code == 'collector_busy') or not delays:
                raise
            delay = delays.pop(0)
            attempt = len(PULL_RETRY_DELAYS) - len(delays)
            print(f'Waiting for Vitral... retry {attempt} of {len(PULL_RETRY_DELAYS)}', file=sys.stderr, flush=True)
            time.sleep(delay)
    return {'session_id': session_id, 'path': str(target), 'bytes': size, 'sha256': digest.hexdigest()}


def positive(value):
    value = int(value)
    if not 1 <= value <= 86400: raise argparse.ArgumentTypeError('Choose a value from 1 to 86400')
    return value


def grace(value):
    value = int(value)
    if not 0 <= value <= 30: raise argparse.ArgumentTypeError('Choose 0..30 seconds, only when the issuer guarantees successor replay')
    return value


def byte_budget(value):
    value = int(value)
    if not 1 <= value <= 1024**4:
        raise argparse.ArgumentTypeError('Choose 1 to 1099511627776 bytes')
    return value


def port(value):
    value = int(value)
    if not 0 <= value <= 65535: raise argparse.ArgumentTypeError('Choose a port from 0 to 65535')
    return value


def account_id(value):
    if re.fullmatch(r'[0-9a-f]{24}', value) is None:
        raise argparse.ArgumentTypeError('Expected 24 lowercase hex account ID')
    return value


def add_commands(subparsers, csl):
    parser = subparsers.add_parser('sync', help='Explicit opt-in raw session sync to a configured registry; no automatic service.')
    base = os.environ.get('LOCALAPPDATA') if WINDOWS else os.environ.get('XDG_STATE_HOME')
    default = (Path(base) if base else Path.home() / '.local/state') / 'csl' / 'sync'
    parser.add_argument('--home', dest='sync_home', type=Path, default=default, help='Private state and credentials directory.')
    actions = parser.add_subparsers(dest='sync_action', required=True)
    signin = actions.add_parser('sign-in', help=WARNING, description=WARNING)
    signin.add_argument('--endpoint', required=True, help='Registry base URL, including its API prefix; no default.')
    signin.add_argument('--discovery-url', required=True, help='OAuth server metadata URL; no default.')
    signin.add_argument('--client-id', required=True, help='Registered public PKCE client; no client secret.')
    signin.add_argument('--scope', default='session_sync offline_access')
    signin.add_argument('--audience')
    signin.add_argument('--refresh-replay-grace-seconds', type=grace, default=None,
                        help='Limit issuer-advertised successor replay; 0 opts out. If omitted, use discovery (otherwise 0). Set a nonzero value only for a documented issuer policy.')
    signin.add_argument('--label', default='CSL device')
    signin.add_argument('--kind', choices=['local','environment'], default='local')
    signin.add_argument('--environment-name')
    signin.add_argument('--sign-in-timeout', type=int, default=180,
                        help='Seconds to wait for the browser login before giving up (default 180).')
    signin.add_argument('--callback-port', type=port, default=0, help='Loopback port; 0 chooses a free port. Useful with an explicit SSH forward.')
    mode = signin.add_mutually_exclusive_group()
    mode.add_argument('--manual-browser', action='store_true', help='Write the authorization URL to a private state file, never logs; open it in your own system browser.')
    mode.add_argument('--device-code', action='store_true', help='Approve with a verification URL and user code on another device; no local browser or callback needed.')
    signin.add_argument('--expected-account-id', type=account_id, help='Refuse approval by a different account (24 lowercase hex characters).')
    signin.add_argument('--new-installation', action='store_true', help='Enroll this collector under a new installation ID (after it was removed from Devices).')
    signin.add_argument('--reuse-existing', action='store_true', help='Verify and reuse an enabled sign-in with matching profile settings and owner, without new consent or checkpoint reset.')
    signin.add_argument('--start-service', action='store_true', help='Windows: after sign-in, start this user\'s collector task for this state directory.')
    status = actions.add_parser('status', help='Short local collector status; no network calls or credentials.')
    status.add_argument('--follow', action='store_true', help='Read-only progress view; Ctrl-C closes this view, not the collector.')
    status.add_argument('--interval', type=positive, default=2, help='Seconds between local progress snapshots.')
    status.add_argument('--json', action='store_true', help='Versioned machine-readable status.')
    status.add_argument('--verbose', action='store_true', help='Include the per-session table.')
    actions.add_parser('sign-in-state', help='JSON: whether this machine needs a new sign-in, and the command. Lock-free, read-only.')
    config = actions.add_parser('configure', help='Choose local upload selection; never deletes remote sessions. Stop watch first.')
    config.add_argument('--selection', choices=['new', 'last', 'all', 'folders'])
    config.add_argument('--limit', type=positive)
    config.add_argument('--folder', action='append')
    actions.add_parser('register-device', help='Register this signed-in installation without uploading sessions.')
    attest = actions.add_parser('attest-installation', help='Read server-attested account/device identity; may refresh this installation sign-in. No transcript upload.')
    attest.add_argument('--json', required=True, action='store_true', help='Only account_id and device_id on success; no stdout on failure.')
    removed = actions.add_parser('removed-installations', help="List this profile's earlier installation IDs the Registry removed (local; read-only).")
    removed.add_argument('--json', required=True, action='store_true')
    mutation = actions.add_parser('standalone-writer', help='Serialize a fixed standalone writer operation through the verified running watcher.')
    mutation.add_argument('--json-stdin', required=True, action='store_true', help='Read a closed writer request, at most 16 KiB; no stdout on failure.')
    binding = actions.add_parser('bind-host-environment', help='Compare-and-set an owner-attested local Host display association, preserving collector identity and checkpoints.')
    binding.add_argument('--json-stdin', required=True, action='store_true', help='Read a closed v1 binding request, at most 16 KiB; no stdout on failure.')
    for verb in ('workspace-push', 'workspace-fetch'):
        workspace = actions.add_parser(verb, help='Transfer a bounded installed Host workspace through the verified watcher; credentials stay in CSL.')
        workspace.add_argument('--json-stdin', required=True, action='store_true', help='Read one closed request, at most 16 KiB; emit a request-bound receipt.')
    recovery = actions.add_parser('recover-connect-enrollment', help='Submit a fixed Connect recovery proof using this personal installation; never outputs credentials.')
    recovery.add_argument('--json-stdin', required=True, action='store_true', help='Read one closed recovery request, at most 32 KiB.')
    recovery.add_argument('--consent', action='store_true', help='Only obtain fresh same-device browser consent, preserving sync checkpoints; do not submit recovery.')
    release = actions.add_parser('release-writer', help='Flush and release a positively ended managed native session. Unmanaged sessions must Fork.')
    release.add_argument('provider', choices=['codex', 'claude'])
    release.add_argument('native_id')
    release.add_argument('--registry-session-id', required=True)
    release.add_argument('--expected-snapshot-id', required=True)
    release.add_argument('--expected-generation', required=True, type=int)
    release.add_argument('--expected-device-id', required=True)
    pull_parser = actions.add_parser('pull', help='Download one of this signed-in account\'s sessions as a package ZIP for csl import. Uses this installation\'s own sign-in; no token in arguments or output.')
    pull_parser.add_argument('session_id')
    pull_parser.add_argument('--out-dir', type=Path, help='Private output directory (default: <sync home>/pulled); created with mode 0700.')
    actions.add_parser('sign-out', help='Disable this local installation and erase stored tokens; stop watch first. Does not revoke remotely.')
    for action in ('include','exclude'):
        selector = actions.add_parser(action, help='Local selection only; never deletes remote content.')
        selector.add_argument('provider', choices=PROVIDERS); selector.add_argument('native_id')
    for action in ('run','watch'):
        runner = actions.add_parser(action, help='One pass.' if action == 'run' else 'Continuous foreground sync; no daemon or timer installed.')
        runner.add_argument('--budget-seconds', type=positive, default=30, help='Cooperative pass deadline; an in-flight request may finish.')
        runner.add_argument('--budget-bytes', type=byte_budget, default=256*1024*1024, help='Maximum transcript I/O and upload bytes per pass (includes verification reads).')
        runner.add_argument('--days', type=positive, default=30)
        runner.add_argument('--all', action='store_true', help='Include older sessions too, except explicit exclusions.')
        runner.add_argument('--provider', dest='providers', action='append', choices=PROVIDERS)
        if action == 'watch':
            runner.add_argument('--interval', type=positive, default=30)
            runner.add_argument('--notice-from', help='Locally enrolled CSL agent for the terminal stop notice.')
            runner.add_argument('--notice-machine', help='Machine label included in the terminal stop notice.')
            runner.add_argument('--notice-csl', type=Path, default=Path.home() / '.local' / 'bin' / 'csl',
                                help='Local NATS-enabled CSL launcher for sending watchdog notices.')
    parser.set_defaults(func=lambda args: command(args, csl))


def main(argv=None):
    parser = argparse.ArgumentParser(prog='csl')
    add_commands(parser.add_subparsers(required=True), None)
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == '__main__':
    main()
