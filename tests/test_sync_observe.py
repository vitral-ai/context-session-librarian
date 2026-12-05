"""Observational state must see committed WAL without changing live files."""
from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from csl_sync_state import State, SyncError
from csl_sync_observe import ObservedState, committed_image


class ObservationTests(unittest.TestCase):
    def test_passive_checkpoint_reuses_wal_with_stale_tail(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            for number in range(12): state.set('cycle', number)
            state.db.execute('PRAGMA wal_checkpoint(PASSIVE)')
            state.set('cycle', 'reused')
            before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in state.root.iterdir()}
            wal = before['state.sqlite-wal'][0]
            page = int.from_bytes(wal[8:12], 'big')
            self.assertNotEqual(wal[16:24], wal[32+page+24+8:32+page+24+16])
            with closing(ObservedState(state.root)) as observed:
                self.assertEqual(observed.get('cycle'), 'reused')
            self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in state.root.iterdir()}, before)

    def test_live_wal_and_checkpoint_are_read_without_any_file_change(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            state.set('settings', {'enabled': True, 'endpoint': 'https://registry.invalid'})
            state.save_session('claude', 'synthetic', {'status': 'synced', 'writer': {'generation': 4}})
            def files():
                return {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in state.root.iterdir()}
            device, settings = state.get('device_id'), state.get('settings')
            session = state.session('claude', 'synthetic')
            before = files()
            self.assertTrue(before['state.sqlite-wal'][0])
            with closing(ObservedState(state.root)) as observed:
                self.assertEqual(observed.get('device_id'), device)
                self.assertEqual(observed.get('settings'), settings)
                self.assertEqual(observed.session('claude', 'synthetic'), session)
                with self.assertRaises(SyncError): observed.set('settings', {})
                with self.assertRaises(Exception): observed.db.execute('DELETE FROM config')
            self.assertEqual(files(), before)
            state.db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            before = files()
            with closing(ObservedState(state.root)) as observed:
                self.assertEqual(observed.get('settings'), settings)
            self.assertEqual(files(), before)

    def test_missing_profile_and_corrupt_wal_stay_unverified_without_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            absent = Path(directory) / 'absent'
            with self.assertRaises(SyncError): ObservedState(absent)
            self.assertFalse(absent.exists())
            with closing(State(Path(directory) / 'profile')) as state:
                raw = (state.root / 'state.sqlite').read_bytes()
                wal = bytearray((state.root / 'state.sqlite-wal').read_bytes())
                wal[-1] ^= 1
                with self.assertRaises(ValueError): committed_image(raw, wal)
                with patch('csl_sync_observe.committed_image', side_effect=ValueError):
                    with self.assertRaises(SyncError) as error: ObservedState(state.root)
                self.assertEqual(error.exception.code, 'observation_unverified')

    def test_existing_locks_are_never_created_and_contending_watch_is_observed(self):
        from csl_sync_observe import existing_lock, watcher
        from csl_sync_watch import watch_owner
        from csl_sync_state import exclusive
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            absent = state.root / 'absent.lock'
            with self.assertRaises(OSError), existing_lock(absent): pass
            self.assertFalse(absent.exists())
            with exclusive(state.root), watch_owner(state):
                before = {p.name: p.read_bytes() for p in state.root.iterdir()}
                with closing(ObservedState(state.root)) as observed:
                    self.assertEqual(watcher(observed)['pid'], __import__('os').getpid())
                self.assertEqual({p.name: p.read_bytes() for p in state.root.iterdir()}, before)

    def test_concurrent_copy_change_is_not_accepted(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            from csl_sync_observe import _read
            calls = 0
            def moving(path, **kwargs):
                nonlocal calls
                value, stamp = _read(path, **kwargs)
                calls += 1
                if calls == 3: stamp = ('changed',)
                return value, stamp
            with patch('csl_sync_observe._read', side_effect=moving), self.assertRaises(SyncError):
                ObservedState(state.root)
