"""Local drain orchestration with a fake control route and user systemd."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import csl_nats_drain as drain
from csl_bridge_store import BridgeError


LEASE = 'bd7a5314-b36b-4bd9-912f-f63b5962172c'
OBSERVED = '2026-11-29T12:00:00Z'


class DrainTests(unittest.TestCase):
    def setUp(self):
        fixture = TemporaryDirectory()
        self.addCleanup(fixture.cleanup)
        self.home = Path(fixture.name)
        self.path = self.home / 'drain.json'
        self.events = []
        self.timers = set()
        self.args = SimpleNamespace(machine='laptop', id=LEASE, renew=False, release=False,
                                    force=False, duration=60, until=None)
        for name, replacement in (
            ('connector_units', lambda machine: ['csl-codex-connector.service']),
            ('verify_local_owner', lambda units, home: None),
            ('timer_active', self.timers.__contains__),
            ('restart_units', lambda units, home: self.events.append('start-and-verify')),
            ('system', self.system),
        ):
            mock = patch.object(drain, name, side_effect=replacement)
            mock.start()
            self.addCleanup(mock.stop)

    def system(self, program, user, action, *args):
        if program == 'systemd-run':
            self.events.append('arm')
            self.timers.add(action.split('=', 1)[1])
        elif args[0].startswith(drain.TIMER_PREFIX):
            self.events.append('cancel')
            self.timers.remove(args[0].removesuffix('.service'))
        elif action == 'show':
            return 'inactive'
        else:
            self.events.append(action)

    def control(self, request):
        action = request['mode']
        self.events.append(action)
        receipt = {'machine': 'laptop', 'now': OBSERVED, 'state': 'idle'}
        if action in ('acquire', 'renew'):
            receipt.update(id=request['id'], expires_at=request['until'], state='active')
        if action == 'release':
            receipt.update(id=request['id'], state='released')
        return receipt

    def test_arm_before_stop_release_after_local_ready(self):
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'acquire', 'arm', 'stop'])
        self.events.clear()
        self.args.release, self.args.duration = True, None
        self.args.id = None  # release infers the saved exact lease
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['start-and-verify', 'release', 'cancel'])
        self.assertFalse(self.timers)

    def test_lease_stops_both_units_and_arms_a_two_unit_restart(self):
        primary, standby = 'csl-codex-connector.service', 'csl-codex-connector-standby.service'
        commands = []

        def system(program, user, action, *args):
            commands.append((program, action, args))
            return self.system(program, user, action, *args)

        with (patch.object(drain, 'connector_units', return_value=[primary, standby]),
              patch.object(drain, 'system', side_effect=system)):
            drain.manage(self.args, self.control, self.home, self.path)
        arm, stop = commands
        self.assertEqual(arm[0], 'systemd-run')
        self.assertEqual(arm[2][-3], 'laptop')
        self.assertEqual(arm[2][-1], '1')
        self.assertEqual(stop, ('systemctl', 'stop', (primary, standby)))

    def test_renew_arms_replacement_before_cancelling_existing_timer(self):
        drain.manage(self.args, self.control, self.home, self.path)
        old, = self.timers
        self.events.clear()
        self.args.renew, self.args.duration = True, 300
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'renew', 'arm', 'cancel'])
        self.assertNotIn(old, self.timers)
        self.assertEqual(len(self.timers), 1)

    def test_confirmed_exact_replay_cannot_stop_receiver_again(self):
        first = drain.manage(self.args, self.control, self.home, self.path)
        self.timers.clear()  # timer fired and systemd started the connector
        self.events.clear()
        self.args.duration, self.args.until = None, first['expires_at']
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['acquire'])

    def test_unconfirmed_release_retains_timer_and_exact_lease(self):
        drain.manage(self.args, self.control, self.home, self.path)
        previous = self.path.read_bytes()
        self.events.clear()
        self.args.release, self.args.duration = True, None

        def unavailable(_):
            self.events.append('release')
            raise BridgeError('Control unavailable')

        with self.assertRaisesRegex(BridgeError, 'Control unavailable'):
            drain.manage(self.args, unavailable, self.home, self.path)
        self.assertEqual(self.events, ['start-and-verify', 'release'])
        self.assertEqual(self.path.read_bytes(), previous)
        self.assertEqual(len(self.timers), 1)

    def test_exact_retry_reconciles_a_rejected_stop_while_guard_is_active(self):
        def first_stop_fails(program, user, action, *args):
            if action == 'stop':
                raise BridgeError('Local stop refused')
            return self.system(program, user, action, *args)

        with (patch.object(drain, 'system', side_effect=first_stop_fails),
              self.assertRaisesRegex(BridgeError, 'Local stop refused')):
            drain.manage(self.args, self.control, self.home, self.path)
        entry = drain.read_private(self.path)
        self.assertFalse(entry['stop_confirmed'])
        self.events.clear()
        self.args.duration, self.args.until = None, '2026-11-29T12:01:00Z'
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['acquire', 'stop'])
        self.assertTrue(drain.read_private(self.path)['stop_confirmed'])

    def test_unconfirmed_stop_cannot_rearm_after_the_restart_guard_fires(self):
        def first_stop_fails(program, user, action, *args):
            if action == 'stop':
                raise BridgeError('Local stop refused')
            return self.system(program, user, action, *args)

        with (patch.object(drain, 'system', side_effect=first_stop_fails), self.assertRaises(BridgeError)):
            drain.manage(self.args, self.control, self.home, self.path)
        self.timers.clear()
        self.events.clear()
        self.args.duration, self.args.until = None, '2026-11-29T12:01:00Z'
        previous = self.path.read_bytes()
        for _ in range(2):
            with self.assertRaisesRegex(BridgeError, 'elapsed'):
                drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['acquire', 'acquire'])
        self.assertEqual(self.path.read_bytes(), previous)

    def test_ambiguous_arm_only_reconciles_the_original_guard(self):
        def lose_arm_reply(program, user, action, *args):
            self.system(program, user, action, *args)
            if program == 'systemd-run':
                raise BridgeError('Unconfirmed systemd launch')

        with (patch.object(drain, 'system', side_effect=lose_arm_reply),
              self.assertRaisesRegex(BridgeError, 'Unconfirmed systemd launch')):
            drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'acquire', 'arm'])
        previous = self.path.read_bytes()
        guard, = self.timers
        self.timers.clear()  # unknown arm had succeeded and the guard ran
        self.events.clear()
        self.args.duration, self.args.until = None, '2026-11-29T12:01:00Z'
        with self.assertRaisesRegex(BridgeError, 'elapsed'):
            drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['acquire'])
        self.assertEqual(self.path.read_bytes(), previous)

        self.timers.add(guard)  # same intent with the original guard still active
        self.events.clear()
        drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['acquire', 'stop'])

    def test_unconfirmed_control_or_timer_never_stops_receiver(self):
        def bad_control(request):
            receipt = self.control(request)
            if request['mode'] == 'acquire':
                receipt['id'] = 'unconfirmed'
            return receipt
        with self.assertRaisesRegex(BridgeError, 'requested lease'):
            drain.manage(self.args, bad_control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'acquire'])
        self.events.clear()
        with patch.object(drain, 'timer_active', return_value=False):
            with self.assertRaisesRegex(BridgeError, 'timer is not active'):
                drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'acquire', 'arm'])

    def test_remaining_uses_control_clock_and_conservative_rtt(self):
        control_now = datetime(2026, 11, 29, tzinfo=timezone.utc)
        expiry = control_now + timedelta(seconds=30)
        stamp = lambda value: value.isoformat().replace('+00:00', 'Z')
        receipt = {'now': stamp(control_now), 'expires_at': stamp(expiry)}
        self.assertEqual(drain.remaining(receipt, .75), 29.25)
        with self.assertRaises(BridgeError):
            drain.remaining(receipt, 35)

    def test_renewal_refuses_an_unconfirmed_original_stop(self):
        def reject_stop(program, user, action, *args):
            if action == 'stop':
                raise BridgeError('Local stop refused')
            return self.system(program, user, action, *args)

        with (patch.object(drain, 'system', side_effect=reject_stop), self.assertRaises(BridgeError)):
            drain.manage(self.args, self.control, self.home, self.path)
        previous = self.path.read_bytes()
        self.events.clear()
        self.args.renew, self.args.duration = True, None
        self.args.until = '2026-11-29T12:01:00Z'
        with self.assertRaisesRegex(BridgeError, 'confirmed local stop'):
            drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, [])
        self.assertEqual(self.path.read_bytes(), previous)

    def test_renewal_refuses_when_the_original_guard_fires_during_arm(self):
        drain.manage(self.args, self.control, self.home, self.path)
        original, = self.timers

        def trigger_previous_guard(program, user, action, *args):
            response = self.system(program, user, action, *args)
            if program == 'systemd-run':
                self.timers.remove(original)
            return response

        self.events.clear()
        self.args.renew, self.args.duration = True, 300
        with (patch.object(drain, 'system', side_effect=trigger_previous_guard),
              self.assertRaisesRegex(BridgeError, 'confirmed local stop')):
            drain.manage(self.args, self.control, self.home, self.path)
        self.assertEqual(self.events, ['status', 'renew', 'arm'])
        self.assertFalse(drain.read_private(self.path)['stop_confirmed'])
