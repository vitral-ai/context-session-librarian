"""Observational state must see committed WAL without changing live files."""
from contextlib import closing
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from csl_sync_state import State, SyncError
from csl_sync_observe import ObservedState, committed_image


class ObservationTests(unittest.TestCase):
    @unittest.skipIf(os.name == 'nt', 'POSIX FIFO boundary')
    def test_observational_fifo_files_refuse_within_subprocess_bound(self):
        # Use a real FIFO with no writer, not a mocked read. The child timeout
        # also catches regressions that would otherwise hang the test runner.
        script = '''
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from csl_sync_observe import _read, ObservedTokens
from csl_sync_fs import observational_reads
from csl_sync_state import read_private_json, SyncError
path = Path(sys.argv[2])
try:
    if path.name == 'credentials.json':
        ObservedTokens(path.parent).access_token()
    elif path.name.startswith('state.sqlite'):
        _read(path, optional=path.name.endswith('-wal'))
    else:
        with observational_reads():
            read_private_json(path)
except (OSError, SyncError):
    pass
else:
    raise AssertionError('FIFO accepted')
'''
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('state.sqlite', 'state.sqlite-wal', 'credentials.json',
                         'old-release.json', 'recovery.json', 'retirement.json', 'fence.json'):
                with self.subTest(name=name):
                    path = root/name
                    os.mkfifo(path, 0o600)
                    subprocess.run([sys.executable, '-I', '-B', '-c', script,
                                    str(Path(__file__).resolve().parent.parent), str(path)],
                                   check=True, timeout=3, capture_output=True)
                    self.assertTrue(__import__('stat').S_ISFIFO(path.lstat().st_mode))

    @unittest.skipIf(os.name == 'nt', 'POSIX nonblocking replacement')
    def test_observational_open_handles_fifo_replacement_and_optional_absence(self):
        from csl_sync_observe import _read
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'file'
            self.assertEqual(_read(path, optional=True), (None, None))
            path.write_bytes(b'{}')
            path.chmod(0o600)
            real_open = os.open
            def replace(path, flags):
                self.assertTrue(flags & os.O_NONBLOCK)
                self.assertTrue(flags & os.O_NOFOLLOW)
                path.unlink()
                os.mkfifo(path, 0o600)
                return real_open(path, flags)
            with patch('csl_sync_fs.os.open', side_effect=replace), self.assertRaises(OSError):
                _read(path)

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

    def test_a_write_during_the_read_is_retried_not_unverified(self):
        # R8-6: the live watcher commits while a target probe copies its database.
        import csl_sync_observe as observe
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            state.set('cycle', 'before')
            real, calls = observe._read, []
            def racing(path, **kw):
                calls.append(path.name)
                if len(calls) == 3:  # after the first copy, before its recheck
                    state.set('cycle', 'during')
                return real(path, **kw)
            with patch.object(observe, '_read', racing), patch.object(observe.time, 'sleep') as sleep:
                with closing(ObservedState(state.root)) as observed:
                    self.assertEqual(observed.get('cycle'), 'during')
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [observe.OPEN_BACKOFF_SECONDS])

    def test_a_database_that_keeps_changing_gives_up_within_its_bound(self):
        import csl_sync_observe as observe
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            state.set('cycle', 0)
            real, calls = observe._read, []
            def busy(path, **kw):
                calls.append(path.name)
                if len(calls) % 4 == 3:
                    state.set('cycle', len(calls))
                return real(path, **kw)
            with patch.object(observe, '_read', busy), patch.object(observe.time, 'sleep') as sleep:
                with self.assertRaises(SyncError) as error:
                    ObservedState(state.root)
            # R8-6 long pass: a watcher mid-pass is busy (asked again), not unverified.
            self.assertEqual((error.exception.code, error.exception.retryable), ('collector_busy', True))
            waits = [c.args[0] for c in sleep.call_args_list]
            self.assertEqual(len(waits), observe.OPEN_ATTEMPTS - 1)
            self.assertLessEqual(sum(waits), 3.2)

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

    @unittest.skipIf(os.name == 'nt', 'POSIX directory symlink control')
    def test_required_native_lock_rejects_linked_parent_without_opening_leaf(self):
        from csl_sync_observe import existing_lock
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            locks = root/'.csl-writers'
            relocated = root/'retained-locks'
            relocated.mkdir(mode=0o700)
            (relocated/'native.lock').touch(mode=0o600)
            locks.symlink_to(relocated, target_is_directory=True)
            before = {str(p): p.read_bytes() for p in relocated.iterdir()}
            with patch('csl_sync_observe.os.open', side_effect=AssertionError('must not follow parent')):
                with self.assertRaises(SyncError), existing_lock(locks/'native.lock', native_root=root): pass
            self.assertEqual({str(p): p.read_bytes() for p in relocated.iterdir()}, before)
            locks.unlink()
            relocated.rename(locks)
            with existing_lock(locks/'native.lock', native_root=root): pass
            with self.assertRaises(SyncError), existing_lock(locks/'absent.lock', native_root=root): pass
            self.assertFalse((locks/'absent.lock').exists())

    @unittest.skipIf(os.name == 'nt', 'POSIX directory-handle race controls')
    def test_native_lock_parent_replacement_never_bypasses_original_flock(self):
        import csl_sync_observe as observe
        for boundary in ('checked', 'anchored', 'held'):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                locks, other = root/'.csl-writers', root/'other'
                locks.mkdir(mode=0o700)
                other.mkdir(mode=0o700)
                lock = locks/'native.lock'
                lock.touch(mode=0o600)
                (other/lock.name).touch(mode=0o600)
                def replace():
                    locks.rename(root/'original')
                    locks.symlink_to(other, target_is_directory=True)
                real_missing, real_open = observe.missing_lock, os.open
                def checked(*args):
                    result = real_missing(*args)
                    replace()
                    return result
                def anchored(path, flags, **kwargs):
                    result = real_open(path, flags, **kwargs)
                    if path == '.csl-writers': replace()
                    return result
                if boundary == 'held':
                    with self.assertRaises(SyncError):
                        with observe.existing_lock(lock, native_root=root): replace()
                else:
                    with observe.existing_lock(lock):
                        with patch.object(observe, 'missing_lock', side_effect=checked) if boundary == 'checked' else patch.object(observe.os, 'open', side_effect=anchored):
                            with self.assertRaises((SyncError, OSError)):
                                with observe.existing_lock(lock, native_root=root):
                                    self.fail('entered unrelated lock namespace')

    @unittest.skipIf(os.name == 'nt', 'POSIX rename with an open flock')
    def test_regular_namespace_replacement_cannot_reuse_initial_admission(self):
        import csl_sync_observe as observe
        for replace_parent in (True, False):
            with self.subTest(parent=replace_parent), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                locks = root/'.csl-writers'
                locks.mkdir(mode=0o700)
                lock = locks/'native.lock'
                lock.touch(mode=0o600)
                original_missing = observe.missing_lock
                def replace_after_check(*args):
                    result = original_missing(*args)
                    if replace_parent:
                        locks.rename(root/'original')
                        locks.mkdir(mode=0o700)
                    else:
                        lock.rename(locks/'original.lock')
                    lock.touch(mode=0o600)
                    return result
                with observe.existing_lock(lock):
                    with patch.object(observe, 'missing_lock', side_effect=replace_after_check):
                        with self.assertRaises(SyncError):
                            with observe.existing_lock(lock, native_root=root):
                                self.fail('entered replacement lock')

    @unittest.skipIf(os.name == 'nt', 'POSIX rename with an open flock')
    def test_lock_leaf_replacement_invalidates_observation_on_exit(self):
        from csl_sync_observe import existing_lock
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            locks = root/'.csl-writers'
            locks.mkdir(mode=0o700)
            lock = locks/'native.lock'
            lock.touch(mode=0o600)
            with self.assertRaises(SyncError):
                with existing_lock(lock, native_root=root):
                    lock.rename(locks/'original.lock')
                    lock.touch(mode=0o600)
                    with existing_lock(lock, native_root=root): pass

    @unittest.skipIf(os.name == 'nt', 'POSIX FIFO lock admission')
    def test_effectful_native_lock_refuses_fifo_and_nonprivate_file(self):
        import hashlib
        from csl_sync_writer import native_lock
        from csl_sync_observe import existing_lock
        identifier = 'synthetic'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            locks = root/'.csl-writers'
            locks.mkdir(mode=0o700)
            lock = locks/(hashlib.sha256(identifier.encode()).hexdigest()+'.lock')
            for kind in ('fifo', 'nonprivate'):
                with self.subTest(kind=kind):
                    if kind == 'fifo': os.mkfifo(lock, 0o600)
                    else:
                        lock.touch()
                        lock.chmod(0o644)
                    with patch('csl_sync_providers.provider_home', return_value=root):
                        with self.assertRaises(SyncError), native_lock('claude', identifier): pass
                    with self.assertRaises((SyncError, OSError)), existing_lock(lock, native_root=root): pass
                    lock.unlink()

    @unittest.skipIf(os.name == 'nt', 'POSIX rename at flock admission')
    def test_effectful_native_lock_rechecks_name_after_flock(self):
        import hashlib
        from contextlib import ExitStack
        import csl_sync_state as state_module
        from csl_sync_writer import native_lock
        from csl_sync_observe import existing_lock
        with tempfile.TemporaryDirectory() as directory, ExitStack() as observers:
            root = Path(directory)
            locks = root/'.csl-writers'
            locks.mkdir(mode=0o700)
            lock = locks/(hashlib.sha256(b'synthetic').hexdigest()+'.lock')
            lock.touch(mode=0o600)
            original_try_lock = state_module.try_lock
            def replace_at_flock(fd):
                lock.rename(locks/'retired.lock')
                lock.touch(mode=0o600)
                observers.enter_context(existing_lock(lock, native_root=root))
                original_try_lock(fd)
            with patch('csl_sync_providers.provider_home', return_value=root), \
                    patch.object(state_module, 'try_lock', side_effect=replace_at_flock):
                with self.assertRaises(SyncError) as raised:
                    with native_lock('claude', 'synthetic'):
                        self.fail('effectful lock entered alongside replacement observer')
                self.assertEqual(raised.exception.code, 'unsafe_lock_file')

    @unittest.skipUnless(os.name == 'nt', 'Windows deny-delete directory handles')
    def test_native_observation_holds_windows_directory_namespace(self):
        from csl_sync_observe import existing_lock
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)/'native'
            locks = root/'.csl-writers'
            locks.mkdir(parents=True)
            lock = locks/'native.lock'
            lock.touch()
            with existing_lock(lock, native_root=root):
                for path in (root, locks):
                    with self.assertRaises(OSError): path.rename(path.with_name(path.name+'-moved'))
            locks.rename(root/'moved-locks')
            self.assertTrue((root/'moved-locks'/lock.name).is_file())

    def test_concurrent_copy_change_is_not_accepted(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            from csl_sync_observe import _read
            calls = 0
            def moving(path, **kwargs):
                nonlocal calls
                value, stamp = _read(path, **kwargs)
                calls += 1
                # Every recheck sees a change: no copy is ever accepted (R8-6 retries
                # a changed copy; it never substitutes it).
                if calls % 4 == 3: stamp = ('changed',)
                return value, stamp
            with patch('csl_sync_observe._read', side_effect=moving), patch('csl_sync_observe.time.sleep'), \
                    self.assertRaises(SyncError):
                ObservedState(state.root)
