"""Closed advisory probes, with no acquisition or durable intent creation."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid
from unittest.mock import patch

import csl_standalone_preflight as preflight
import csl_standalone_writer as writer
from csl_sync_state import SyncError
import test_sync_return as fixtures


def envelope():
    source = dict(host_id='host-'+'1'*16, environment_id=str(uuid.uuid4()), device_id=str(uuid.uuid4()),
                  setup_sha256='a'*64, writer_generation=2, keeper_session_id='live-'+str(uuid.uuid4()),
                  process=dict(pid=123, start_identity='linux:123'))
    target = dict(host_id='host-'+'2'*16, environment_id=str(uuid.uuid4()), device_id=str(uuid.uuid4()),
                  setup_sha256='b'*64, writer_generation=3)
    intent = dict(schema_version=1, request_id=str(uuid.uuid4()), owner='a'*24, provider='claude',
                  native_id=str(uuid.uuid4()), source=source, target=target,
                  recording=dict(registry_session_id='session-1', snapshot_id='snapshot-2', package_manifest_sha256='c'*64),
                  workspace=dict(generation=0, manifest_id='d'*64))
    return dict(schema_version=1, action='target-probe', intent=intent, request_sha256=writer.manifest_digest(intent),
                nonce=str(uuid.uuid4()), expires_at=int(time.time())+60)


class PreflightTests(unittest.TestCase):
    @unittest.skipIf(os.name == 'nt' or os.getuid() == 0, 'ordinary POSIX permissions and symlinks')
    def test_fresh_observation_refuses_unreadable_tree_and_dangling_lock_parent(self):
        from unittest.mock import Mock
        q = dict(provider='claude', native_id=str(uuid.uuid4()))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            project = root/'projects'/'hidden'
            project.mkdir(parents=True)
            (project/(q['native_id']+'.jsonl')).write_text('{}\n')
            project.chmod(0)
            try:
                with patch('csl_sync_providers.provider_home', return_value=root), \
                        self.assertRaises(PermissionError):
                    preflight.fresh_without_lock(Mock(), q)
                from csl_sync_observe import existing_lock
                locks = root/'.csl-writers'
                locks.mkdir(mode=0o700)
                lock = locks/'native.lock'
                lock.touch(mode=0o600)
                with existing_lock(lock), patch('csl_sync_providers.provider_home', return_value=root), \
                        self.assertRaises(PermissionError):
                    preflight.eligibility(Mock(), Mock(), q)
                lock.unlink()
                locks.rmdir()
            finally:
                project.chmod(0o700)
            (root/'.csl-writers').symlink_to(root/'missing', target_is_directory=True)
            with self.assertRaises(SyncError):
                preflight.missing_lock(root, root/'.csl-writers'/'native.lock')
            with patch('csl_sync_providers.provider_home', return_value=root), \
                    patch('csl_standalone_return.inspect_retirement', side_effect=AssertionError('unlocked return inspection')):
                self.assertFalse(preflight.fresh_without_lock(Mock(), q))

    @unittest.skipIf(os.name == 'nt', 'POSIX FIFO and nonblocking open')
    def test_observational_lock_rejects_fifo_and_fifo_replacement_without_blocking(self):
        from csl_sync_observe import existing_lock
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            locks = root/'.csl-writers'
            locks.mkdir(mode=0o700)
            lock = locks/'native.lock'
            os.mkfifo(lock, 0o600)
            with self.assertRaises(SyncError): preflight.missing_lock(root, lock)
            with patch('csl_sync_observe.os.open', side_effect=AssertionError('must reject before open')):
                with self.assertRaises(OSError), existing_lock(lock): pass
            lock.unlink()
            lock.touch(mode=0o600)
            real_open = os.open
            def replace_before_open(path, flags):
                self.assertTrue(flags & os.O_NONBLOCK)
                self.assertTrue(flags & os.O_NOFOLLOW)
                lock.unlink()
                os.mkfifo(lock, 0o600)
                return real_open(path, flags)
            with patch('csl_sync_observe.os.open', side_effect=replace_before_open):
                with self.assertRaises(OSError), existing_lock(lock): pass

    @unittest.skipIf(os.name == 'nt', 'POSIX executable fixture; Windows uses installed Host')
    def test_observational_stopped_proof_uses_bounded_memory_capture(self):
        from test_sync_mutation import request
        from csl_sync_mutation import MAX_WIRE
        q = request()
        receipt = {k: q[k] for k in ('host_id', 'environment_id', 'provider', 'native_id')}
        receipt.update(schema_version=1, collector=dict(account_id=q['account_id'],
            device_id=q['expected_device_id'], setup_sha256=q['setup_sha256']), **q['stopped_proof'])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root/'vitral-host'
            for raw, succeeds in ((json.dumps(receipt), True),
                    (json.dumps(receipt | {'native_id': str(uuid.uuid4())}), False),
                    ('x'*(MAX_WIRE+1), False)):
                binary.write_text('#!'+sys.executable+'\nimport sys\nassert sys.argv[1:] == '+
                    repr(['standalone-keeper-receipt', '--provider', q['provider'],
                          '--native-id', q['native_id'], '--observe'])+
                    '\nsys.stdout.write('+repr(raw)+')\n')
                binary.chmod(0o700)
                before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in root.iterdir()}
                with patch.object(writer, 'installed_host', return_value=(root, binary)), \
                        patch.object(writer.tempfile, 'TemporaryFile', side_effect=AssertionError('disk capture')):
                    if succeeds:
                        writer.probe(None, q, observational=True)
                    else:
                        with self.assertRaises(SyncError) as error:
                            writer.probe(None, q, observational=True)
                        self.assertEqual(error.exception.code, 'resume_stop_proof_required')
                self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in root.iterdir()}, before)

    def test_closed_digest_and_no_watch_or_cwd_fields(self):
        value = envelope()
        self.assertEqual(preflight.validate(value), value)
        variants = [value | {'expected_watch_pid': 1}, value | {'cwd': '/tmp'}, value | {'request_sha256': '0'*64}]
        changed = copy.deepcopy(value)
        changed['intent']['workspace']['generation'] = True
        changed['request_sha256'] = writer.manifest_digest(changed['intent'])
        variants.append(changed)
        for bad in variants:
            with self.assertRaises(SyncError): preflight.validate(bad)

    def test_absent_profile_and_expired_nonce_do_not_create_files(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory)/'missing'
            value = envelope()
            self.assertEqual(preflight.observe(missing,value)['status'], 'unverified')
            self.assertFalse(missing.exists())
            with patch('csl_sync_observe.ObservedState', side_effect=AssertionError('must not read expired profile')):
                self.assertEqual(preflight.observe(missing,value | {'expires_at': 0})['status'], 'unverified')
            self.assertFalse(missing.exists())

    def test_live_watch_probe_reads_committed_state_and_leaves_all_files_unchanged(self):
        from contextlib import closing
        import hashlib
        from csl_sync_state import State, exclusive
        from csl_sync_watch import watch_owner
        value = envelope()
        target = value['intent']['target']
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            native = Path(directory)/'native'
            locks = native/'.csl-writers'
            locks.mkdir(parents=True, mode=0o700)
            lock = locks/(hashlib.sha256(value['intent']['native_id'].encode()).hexdigest()+'.lock')
            lock.touch(mode=0o600)
            state.set('device_id', target['device_id'])
            state.set('settings', dict(enabled=True, endpoint='https://registry.invalid', kind='local'))
            state.set('host_binding', dict(account_id=value['intent']['owner'], device_id=target['device_id'],
                binding={k: target[k] for k in ('host_id', 'environment_id')}))
            with exclusive(state.root), watch_owner(state):
                before = {str(p): (p.read_bytes(), p.stat().st_mtime_ns) for p in Path(directory).rglob('*') if p.is_file()}
                with patch('csl_sync_providers.provider_home', return_value=native), \
                        patch('csl_sync_writer.Writer.attest', return_value=value['intent']['owner']), \
                        patch.object(preflight, 'eligibility', return_value=('eligible_return', 'e'*64)), \
                        patch('csl_sync_state.State.__init__', side_effect=AssertionError('mutating State')):
                    answer = preflight.observe(state.root, value)
                self.assertEqual(answer['status'], 'eligible_return')
                self.assertEqual(answer['retirement_proof_sha256'], 'e'*64)
                self.assertEqual(set(answer), {'schema_version','request_id','request_sha256','nonce','expires_at','status','retirement_proof_sha256'})
                self.assertEqual({str(p): (p.read_bytes(),p.stat().st_mtime_ns) for p in Path(directory).rglob('*') if p.is_file()}, before)
                lock.unlink()
                before = {str(p): (p.read_bytes(),p.stat().st_mtime_ns) for p in Path(directory).rglob('*') if p.is_file()}
                with patch('csl_sync_providers.provider_home', return_value=native), \
                        patch('csl_sync_writer.Writer.attest', return_value=value['intent']['owner']):
                    answer = preflight.observe(state.root, value)
                self.assertEqual(answer['status'], 'eligible_fresh')
                self.assertFalse(lock.exists())
                self.assertEqual({str(p): (p.read_bytes(),p.stat().st_mtime_ns) for p in Path(directory).rglob('*') if p.is_file()}, before)

    def test_probe_names_why_it_is_unverified_and_retries_races(self):
        """R9-2: an unverified probe names its reason; a race is a busy collector."""
        from contextlib import closing
        from csl_sync_state import State, exclusive
        from csl_sync_watch import watch_owner
        value = envelope()
        target = value['intent']['target']
        self.assertEqual(preflight.observe(Path('/nonexistent-r92'), value | {'expires_at': 0})['reason'], 'expired')
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            native = Path(directory)/'native'
            (native/'.csl-writers').mkdir(parents=True, mode=0o700)
            state.set('device_id', target['device_id'])
            state.set('settings', dict(enabled=True, endpoint='https://registry.invalid', kind='local'))
            state.set('host_binding', dict(account_id=value['intent']['owner'], device_id=target['device_id'],
                binding={k: target[k] for k in ('host_id', 'environment_id')}))
            with exclusive(state.root), watch_owner(state):
                def probe(**patches):
                    attest = patches.get('attest', dict(return_value=value['intent']['owner']))
                    fresh = patches.get('fresh', dict(return_value=True))
                    with patch('csl_sync_providers.provider_home', return_value=native), \
                            patch('csl_sync_writer.Writer.attest', **attest), \
                            patch.object(preflight, 'fresh_without_lock', **fresh):
                        return preflight.observe(state.root, value)
                self.assertEqual(probe()['status'], 'eligible_fresh')
                self.assertNotIn('reason', probe())
                answer = probe(fresh=dict(return_value=False))
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'fresh_known_here'))
                answer = probe(attest=dict(return_value='b'*24))
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'attestation'))
                answer = probe(fresh=dict(side_effect=SyncError('observation_unverified', retryable=True)))
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'observation_unverified'))
                answer = probe(fresh=dict(side_effect=PermissionError()))
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'os_error'))
                for race in (dict(fresh=dict(side_effect=FileNotFoundError())),
                             dict(attest=dict(side_effect=SyncError('registry_unavailable', retryable=True))),
                             dict(attest=dict(side_effect=SyncError('server_error', status=503, retryable=True))),
                             dict(fresh=dict(side_effect=[True, False])),
                             dict(fresh=dict(side_effect=SyncError('collector_busy', retryable=True)))):
                    with self.assertRaises(SyncError) as busy:
                        probe(**race)
                    self.assertEqual((busy.exception.code, busy.exception.retryable), ('collector_busy', True))

    def test_a_conversation_lock_held_now_is_busy_and_any_other_failure_unverified(self):
        """.63: the target's probe while its own collector holds the conversation's
        writer lock is busy (asked again), not a final unverified."""
        from contextlib import closing
        from csl_sync_fs import WINDOWS
        from csl_sync_state import State, exclusive
        from csl_sync_watch import watch_owner
        if WINDOWS: self.skipTest('flock holder')
        import fcntl
        value = envelope()
        target = value['intent']['target']
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            native = Path(directory)/'native'
            locks = native/'.csl-writers'
            locks.mkdir(parents=True, mode=0o700)
            lock = locks/(hashlib.sha256(value['intent']['native_id'].encode()).hexdigest()+'.lock')
            lock.touch(mode=0o600)
            state.set('device_id', target['device_id'])
            state.set('settings', dict(enabled=True, endpoint='https://registry.invalid', kind='local'))
            state.set('host_binding', dict(account_id=value['intent']['owner'], device_id=target['device_id'],
                binding={k: target[k] for k in ('host_id', 'environment_id')}))
            with exclusive(state.root), watch_owner(state):
                def probe(**eligible):
                    with patch('csl_sync_providers.provider_home', return_value=native), \
                            patch('csl_sync_writer.Writer.attest', return_value=value['intent']['owner']), \
                            patch.object(preflight, 'eligibility', **eligible):
                        return preflight.observe(state.root, value)
                with open(lock, 'rb') as holder:  # the collector's own writer, live
                    fcntl.flock(holder, fcntl.LOCK_EX)
                    with self.assertRaises(SyncError) as busy:
                        probe(return_value=('eligible_return', 'e'*64))
                self.assertEqual((busy.exception.code, busy.exception.retryable), ('collector_busy', True))
                self.assertEqual(probe(return_value=('eligible_return', 'e'*64))['status'], 'eligible_return')
                answer = probe(side_effect=PermissionError())
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'os_error'))
                answer = probe(side_effect=TimeoutError())
                self.assertEqual((answer['status'], answer['reason']), ('unverified', 'os_error'))

    def test_retired_exact_checkpoint_is_only_advisory_and_drift_conflicts(self):
        fixture = fixtures.ReturnTests('runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.fixture('claude')
        q = fixture.q | {'action': 'target-probe'}
        q.pop('cwd')
        before = {str(p.relative_to(fixture.root)): p.read_bytes() for p in fixture.root.rglob('*') if p.is_file()}
        with patch.object(writer,'probe') as stopped:
            status, digest = preflight.eligibility(fixture.state, fixture, q)
        self.assertEqual(status, 'eligible_return')
        self.assertRegex(digest, '^[0-9a-f]{64}$')
        self.assertTrue(stopped.call_args.kwargs['observational'])
        self.assertEqual({str(p.relative_to(fixture.root)):p.read_bytes() for p in fixture.root.rglob('*') if p.is_file()}, before)
        self.assertFalse(any(call[0]=='POST' for call in fixture.calls if call[1].endswith('/acquire')))
        # v0.4.62: complete records appended after the release (an agent
        # stopped on a moved conversation) no longer block the return.
        fixture.target.write_bytes(fixture.old_raw+b'{}\n')
        with patch.object(writer,'probe'):
            self.assertEqual(preflight.eligibility(fixture.state, fixture, q)[0], 'eligible_return')
        fixture.target.write_bytes(fixture.old_raw+b'{"partial":')
        with self.assertRaises(SyncError) as error:
            preflight.eligibility(fixture.state, fixture, q)
        self.assertEqual(error.exception.code, 'native_destination_conflict')


class SourceReleaseEvidenceTests(unittest.TestCase):
    def test_source_evidence_requires_complete_exact_release_and_is_read_only(self):
        for workspace in (True, False):
            with self.subTest(workspace=workspace):
                self.check_source_evidence(workspace)

    def check_source_evidence(self, workspace):
        from contextlib import closing
        import hashlib
        from csl_sync_state import State, exclusive, private_json
        from csl_sync_watch import watch_owner
        from test_sync_mutation import request
        value = envelope()
        value['action'] = 'source-release-evidence'
        if not workspace:
            del value['intent']['workspace']
            value['request_sha256'] = writer.manifest_digest(value['intent'])
        intent, source = value['intent'], value['intent']['source']
        release = request(action='release', request_id=intent['request_id'],
            request_sha256=value['request_sha256'], provider=intent['provider'], native_id=intent['native_id'],
            account_id=intent['owner'], expected_device_id=source['device_id'], source_device_id=source['device_id'],
            target_device_id=intent['target']['device_id'], source_generation=source['writer_generation'],
            host_id=source['host_id'], environment_id=source['environment_id'], setup_sha256=source['setup_sha256'],
            registry_session_id=intent['recording']['registry_session_id'], snapshot_id=intent['recording']['snapshot_id'],
            manifest_sha256=intent['recording']['package_manifest_sha256'])
        release['stopped_proof']['keeper_session_id'] = source['keeper_session_id']
        release['stopped_proof']['process'] = source['process']
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory)/'profile')) as state:
            native = Path(directory)/'native'
            locks = native/'.csl-writers'
            locks.mkdir(parents=True, mode=0o700)
            lock = locks/(hashlib.sha256(intent['native_id'].encode()).hexdigest()+'.lock')
            lock.touch(mode=0o600)
            state.set('device_id', source['device_id'])
            state.set('settings', dict(enabled=True, endpoint='https://registry.invalid', kind='local'))
            state.set('host_binding', dict(account_id=intent['owner'], device_id=source['device_id'],
                binding={k: source[k] for k in ('host_id', 'environment_id')}))
            state.save_session(release['provider'], release['native_id'], dict(snapshot_id=release['snapshot_id']))
            journal = state.root/'standalone-writer'/(intent['request_id']+'-release.json')
            saved = dict(binding=writer.binding(release), state='complete')
            private_json(journal, saved, durable=True)
            with patch('csl_sync_providers.provider_home', return_value=native):
                writer.record_writer(state, release, 'released', source['writer_generation'])
                with exclusive(state.root), watch_owner(state):
                    def files():
                        return {str(p): (p.read_bytes(), p.stat().st_mtime_ns) for p in Path(directory).rglob('*') if p.is_file()}
                    def observe():
                        before = files()
                        with patch('csl_sync_writer.Writer.attest', return_value=intent['owner']), \
                                patch.object(writer, 'probe') as stopped, \
                                patch('csl_sync_state.State.__init__', side_effect=AssertionError('mutating State')):
                            reply = preflight.observe_source(state.root, value)
                        self.assertEqual(files(), before)
                        if reply['status'] == 'stopped_released':
                            self.assertTrue(stopped.call_args.kwargs['observational'])
                        return reply
                    reply = observe()
                    self.assertEqual(reply['status'], 'stopped_released')
                    self.assertEqual(reply['release_record_sha256'], writer.manifest_digest(saved))
                    self.assertEqual(reply['source_stopped_proof'], dict(
                        collector=dict(account_id=intent['owner'], device_id=source['device_id'], setup_sha256=source['setup_sha256']),
                        recording=intent['recording'], writer_generation=source['writer_generation'], **release['stopped_proof']))
                    self.assertEqual(set(reply), {'schema_version','request_id','request_sha256','nonce','expires_at',
                        'status','source_stopped_proof','release_record_sha256'})
                    for bad in (saved | {'state':'pending'}, saved | {'binding': saved['binding'] | {'setup_sha256':'f'*64}}):
                        private_json(journal, bad)
                        self.assertEqual(observe()['status'], 'unverified')
                    private_json(journal, saved)
                    with patch('csl_sync_writer.Writer.attest', return_value=intent['owner']), \
                            patch.object(writer, 'probe', side_effect=SyncError('resume_stop_proof_required')):
                        self.assertEqual(preflight.observe_source(state.root, value)['status'], 'unverified')
                    lock.unlink()
                    self.assertEqual(observe()['status'], 'unverified')
                    self.assertFalse(lock.exists())
                    lock.touch(mode=0o600)
                    local = state.session(release['provider'], release['native_id'])
                    state.save_session(release['provider'], release['native_id'], local | {'snapshot_id':'drift'})
                    self.assertEqual(observe()['status'], 'unverified')
                    state.save_session(release['provider'], release['native_id'], local)
                    if os.name != 'nt':
                        relocated = native/'relocated-locks'
                        locks.rename(relocated)
                        locks.symlink_to(relocated, target_is_directory=True)
                        try:
                            self.assertEqual(observe()['status'], 'unverified')
                        finally:
                            locks.unlink()
                            relocated.rename(locks)
                        self.assertEqual(observe()['status'], 'stopped_released')
                    state.set('host_binding', None)
                    self.assertEqual(observe()['status'], 'unverified')

    def test_source_evidence_binds_workspace_choice_and_never_creates_absent_profile(self):
        value = envelope() | {'action':'source-release-evidence'}
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory)/'absent'
            self.assertEqual(preflight.observe_source(missing, value)['status'], 'unverified')
            self.assertFalse(missing.exists())
        del value['intent']['workspace']
        with self.assertRaises(SyncError): preflight.validate(value)
        value['request_sha256'] = writer.manifest_digest(value['intent'])
        self.assertEqual(preflight.validate(value), value)
