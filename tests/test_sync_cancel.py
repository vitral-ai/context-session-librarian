"""Cancellation binds the complete existing Host stopped checkpoint."""
import copy
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from test_sync_mutation import request
from csl_sync_state import SyncError, State, private_json
import csl_standalone_cancel as cancel
from csl_standalone_cancel import stopped_checkpoint


class CancelCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.release = request(action='release', source_generation=2,
                               target_device_id='77777777-7777-4777-8777-777777777777')
        self.proof = dict(
            collector=dict(account_id=self.release['account_id'],
                           device_id=self.release['expected_device_id'],
                           setup_sha256=self.release['setup_sha256']),
            recording=dict(registry_session_id=self.release['registry_session_id'],
                           snapshot_id=self.release['snapshot_id'],
                           package_manifest_sha256=self.release['manifest_sha256']),
            writer_generation=2, **copy.deepcopy(self.release['stopped_proof']))

    def intent(self):
        return dict(schema_version=1, recovery_id='88888888-8888-4888-8888-888888888888',
            owner=self.release['account_id'], recording_id=self.release['registry_session_id'],
            native_id=self.release['native_id'], snapshot_id=self.release['snapshot_id'],
            request_id=self.release['request_id'], request_sha256=self.release['request_sha256'],
            source_device_id=self.release['source_device_id'], target_device_id=self.release['target_device_id'],
            source_generation=2, target_generation=3, workspace_manifest_id='e'*64, workspace_generation=0)

    def busy_receipt(self, absent):
        intent = self.intent()
        if absent:
            del intent['workspace_generation'], intent['workspace_manifest_id']
            intent['workspace_absent'] = True
        value = intent | dict(cancel_sha256=cancel.writer.manifest_digest(intent),
            state='canceled', restored_device_id=intent['source_device_id'], restored_generation=4,
            source_stopped_proof_sha256=stopped_checkpoint(self.proof, self.release)[1],
            target_terminal_evidence_sha256='f'*64, evidence_kind='target_provider_busy_v1')
        if not absent:
            value['workspace_preparation_sha256'] = '0'*64
        return intent, value

    def test_busy_workspace_choice_is_explicit_and_digest_bound(self):
        self.assertIs(cancel.PROVIDER_BUSY_RECOVERY_V1, True)
        absent, bare = self.busy_receipt(True)
        pinned, full = self.busy_receipt(False)
        digest = bare['source_stopped_proof_sha256']
        self.assertNotEqual(cancel.registry_path(absent, readback=True), cancel.registry_path(pinned, readback=True))
        for bad in (pinned | dict(workspace_absent=True), absent | dict(workspace_generation=0),
                    absent | dict(workspace_manifest_id='e'*64), pinned | dict(workspace_generation=False),
                    {k: v for k, v in absent.items() if k != 'workspace_absent'},
                    *(absent | dict(workspace_absent=v) for v in (False, None, 1, 'true'))):
            with self.subTest(intent=bad), self.assertRaises(SyncError):
                cancel.validate_intent(bad)
        for intent, bad in (
                (absent, full), (pinned, bare), (absent, bare | dict(workspace_absent=1)),
                (absent, bare | dict(workspace_preparation_sha256='0'*64)),
                (absent, bare | dict(evidence_kind='target_terminal_v1')),
                (absent, bare | dict(evidence_kind='legacy_target_terminal_v1')),
                (absent, bare | dict(target_terminal_evidence_sha256='')),
                (absent, bare | dict(cancel_sha256=full['cancel_sha256'])),
                (pinned, full | dict(workspace_generation=False)),
                (pinned, {k: v for k, v in full.items() if k != 'workspace_preparation_sha256'})):
            with self.subTest(receipt=bad), self.assertRaises(SyncError):
                cancel.receipt(intent, bad, digest)

    def test_busy_lost_ack_restores_only_exact_current_stopped_source(self):
        for absent in (False, True):
            with self.subTest(absent=absent), tempfile.TemporaryDirectory() as directory:
                native = Path(directory)/'native'
                native.mkdir()
                with closing(State(Path(directory)/'profile')) as state, \
                        patch('csl_sync_providers.provider_home', return_value=native):
                    self.check_busy_replay(state, absent)

    def test_busy_receipt_only_repair_after_interrupted_local_commit(self):
        for absent in (False, True):
            for fault in ('csl_sync_writer.save_fence', 'csl_standalone_cancel.private_json'):
                with self.subTest(absent=absent, fault=fault), tempfile.TemporaryDirectory() as directory:
                    native = Path(directory)/'native'
                    native.mkdir()
                    with closing(State(Path(directory)/'profile')) as state, \
                            patch('csl_sync_providers.provider_home', return_value=native):
                        self.check_busy_replay(state, absent, fault)

    def check_busy_replay(self, state, absent, fault=None):
        from csl_sync_writer import write_headers
        intent, rc = self.busy_receipt(absent)
        q = dict(schema_version=1, action='cancel', intent=intent,
                 authorization='opaque.payload.signature', source_stopped_proof=self.proof,
                 expected_watch_pid=123, expected_watch_birth=['fixture'])
        state.set('settings', dict(enabled=True, endpoint='https://registry.invalid/session-registry/v1'))
        state.set('device_id', intent['source_device_id'])
        release = cancel.writer.binding(self.release)
        journal = state.root/'standalone-writer'/(intent['request_id']+'-release.json')
        private_json(journal, dict(binding=release, state='complete'), durable=True)
        original = journal.read_bytes()
        cancel.writer.record_writer(state, release, 'released', 2)
        registry = Mock()
        row = dict(id=intent['recording_id'], provider=release['provider'], native_id=intent['native_id'],
                   snapshot_id=intent['snapshot_id'], writer=dict(state='active',
                   device_id=intent['target_device_id'], generation=3))
        posts = []

        def exchange(method, path, **kwargs):
            if method == 'POST':
                self.assertEqual(path, cancel.registry_path(intent))
                self.assertEqual(kwargs['body']['intent'], intent)
                posts.append(kwargs['key'])
                raise SyncError('response_lost', retryable=True)
            self.assertEqual(method, 'GET')
            if path == cancel.registry_path(intent, readback=True):
                if not posts:
                    raise SyncError('not_found', status=404)
                return rc
            self.assertEqual(path, '/sessions/'+intent['recording_id'])
            return row

        registry.call.side_effect = exchange
        with patch('csl_sync_http.Registry', return_value=registry), \
                patch('csl_sync_writer.Writer.attest', return_value=intent['owner']), \
                patch.object(cancel.writer, 'probe', side_effect=SyncError('resume_stop_proof_required')) as probe:
            with self.assertRaises(SyncError):
                cancel.execute(state, q)
            registry.call.assert_not_called()
            probe.side_effect = None
            repair = q | dict(authorization='vitral.reconcile_only.v1')
            if fault:
                with self.assertRaises(SyncError):
                    cancel.execute(state, repair)
                self.assertFalse(cancel.recovery_path(state, intent).exists())
                registry.call.assert_not_called()
            with self.assertRaisesRegex(SyncError, 'response_lost'):
                cancel.execute(state, q)
            if fault:
                with self.assertRaises(SyncError):
                    cancel.execute(state, repair)
            with self.assertRaises(SyncError):
                cancel.execute(state, q | dict(intent=self.busy_receipt(not absent)[0]))
            with self.assertRaisesRegex(SyncError, 'writer_fenced'):
                cancel.execute(state, q)
            with self.assertRaisesRegex(SyncError, 'writer_fenced'):
                write_headers(state, release['provider'], intent['native_id'], registry)
            row['writer'].update(device_id=intent['source_device_id'], generation=4)
            with self.assertRaises(SyncError):
                cancel.reconcile(state, registry, intent, observe=True)
            if fault:
                with patch(fault, side_effect=OSError('interrupted')), self.assertRaises(OSError):
                    cancel.execute(state, q)
                path = cancel.recovery_path(state, intent)
                before = path.read_bytes()
                self.assertEqual(json.loads(before)['state'], 'pending')
                with self.assertRaises(SyncError):
                    cancel.reconcile(state, registry, intent, observe=True)
                with patch.object(cancel, '_exchange', side_effect=AssertionError('unexpected exchange')):
                    for bad in (repair | dict(intent=intent | dict(recovery_id=intent['native_id'])),
                                repair | dict(source_stopped_proof={})):
                        with self.assertRaises(SyncError):
                            cancel.execute(state, bad)
                    with patch.object(registry, 'call', side_effect=SyncError('not_found', status=404)) as missing:
                        with self.assertRaises(SyncError):
                            cancel.execute(state, repair)
                        missing.assert_called_once_with('GET', cancel.registry_path(intent, readback=True))
                    if not absent:
                        old = json.loads(before)
                        old['receipt']['evidence_kind'] = 'target_terminal_v1'
                        private_json(path, old, durable=True)
                        with patch.dict(rc, evidence_kind='target_terminal_v1'), self.assertRaises(SyncError):
                            cancel.execute(state, repair)
                        private_json(path, json.loads(before), durable=True)
                    with patch.dict(rc, target_terminal_evidence_sha256='0'*64), self.assertRaises(SyncError):
                        cancel.execute(state, repair)
                    with patch.dict(row, snapshot_id='moved'), self.assertRaises(SyncError):
                        cancel.execute(state, repair)
                    probe.side_effect = SyncError('resume_stop_proof_required')
                    with self.assertRaises(SyncError):
                        cancel.execute(state, repair)
                    probe.side_effect = None
                    self.assertEqual(path.read_bytes(), before)
                    self.assertEqual(cancel.execute(state, repair), rc)
                    self.assertEqual(cancel.execute(state, repair), rc)
                    self.assertEqual(cancel.reconcile(state, registry, intent, observe=True), rc)
                self.assertEqual(posts, [intent['recovery_id']])
                self.assertEqual(journal.read_bytes(), original)
                return
            with patch.object(cancel.writer, 'record_writer', wraps=cancel.writer.record_writer) as restore:
                self.assertEqual(cancel.execute(state, q), rc)
                self.assertEqual(cancel.execute(state, q), rc)
                self.assertEqual(cancel.reconcile(state, registry, intent, observe=True), rc)
                restore.assert_called_once()
            self.assertEqual(write_headers(state, release['provider'], intent['native_id'], registry),
                             {'X-Vitral-Session-Writer': '4'})
        self.assertEqual(posts, [intent['recovery_id']])
        self.assertEqual(journal.read_bytes(), original)

    def test_readback_is_closed_without_watch_or_effect_fields(self):
        q = dict(schema_version=1, action='cancel-readback', intent=self.intent())
        self.assertEqual(cancel.validate(q), q)
        for key, value in dict(expected_watch_pid=123, expected_watch_birth=['fixture'],
                               authorization='a.b.c', source_stopped_proof=self.proof).items():
            with self.subTest(key=key), self.assertRaises(SyncError):
                cancel.validate(q | {key: value})
        self.assertIn('/writer/handoff/'+self.release['request_id']+'/cancel?',
                      cancel.registry_path(q['intent'], readback=True))
        self.assertIn('cancel_sha256='+cancel.writer.manifest_digest(q['intent']),
                      cancel.registry_path(q['intent'], readback=True))

    def test_explicit_post_keeps_opaque_authorization_and_combined_bound(self):
        q = dict(schema_version=1, action='cancel', intent=self.intent(),
            authorization='opaque.payload.signature', source_stopped_proof=self.proof,
            expected_watch_pid=123, expected_watch_birth=['fixture:123'])
        self.assertEqual(cancel.validate(q), q)
        for token in (None, '', 'not compact', 'a.b', 'a.b.c\n', 'a.'+'b'*16384+'.c'):
            with self.subTest(token=type(token)), self.assertRaises(SyncError):
                cancel.validate(q | dict(authorization=token))
        canonical = lambda v: json.dumps(v, ensure_ascii=True, sort_keys=True, allow_nan=False,
                                        separators=(',', ':')).encode('ascii')
        size = len(canonical(q))
        q['authorization'] += 'x' * (8192-size)
        self.assertEqual(len(canonical(q)), 8192)
        self.assertEqual(cancel.validate(q), q)
        with self.assertRaises(SyncError):
            cancel.validate(q | {'authorization': q['authorization']+'x'})

    def test_exact_receipt_binds_publication_zero_and_original_proof(self):
        intent = self.intent()
        digest = stopped_checkpoint(self.proof, self.release)[1]
        value = intent | dict(cancel_sha256=cancel.writer.manifest_digest(intent),
            state='canceled', restored_device_id=intent['source_device_id'], restored_generation=4,
            source_stopped_proof_sha256=digest, target_terminal_evidence_sha256='f'*64,
            workspace_preparation_sha256='0'*64, evidence_kind='legacy_target_terminal_v1')
        self.assertEqual(cancel.receipt(intent, value, digest), value)
        for key, replacement in dict(restored_generation=True, source_stopped_proof_sha256='1'*64,
                workspace_generation=2, recovery_id=self.release['request_id'],
                extra='no', evidence_kind='timeout').items():
            with self.subTest(key=key), self.assertRaises(SyncError):
                cancel.receipt(intent, value | {key: replacement}, digest)

    def test_intent_rejects_unknown_keys_identity_and_generation_drift(self):
        for change in ({'source_generation': True}, {'workspace_generation': True},
                       {'workspace_generation': -1}, {'target_generation': 4},
                       {'source_generation': 2**53-2, 'target_generation': 2**53-1},
                       {'recovery_id': self.release['request_id']},
                       {'source_device_id': self.release['target_device_id']}, {'extra': None}):
            with self.subTest(change=change), self.assertRaises(SyncError):
                cancel.validate_intent(self.intent() | change)

    def test_old_release_journal_works_without_return_inventory(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            state.set('device_id', self.release['source_device_id'])
            state.set('settings', {'endpoint': 'https://registry.invalid/session-registry/v1'})
            release = cancel.writer.binding(self.release)
            journal = state.root / 'standalone-writer' / (self.release['request_id'] + '-release.json')
            private_json(journal, dict(binding=release, state='complete'), durable=True)
            self.assertFalse((state.root / 'standalone-retired').exists())
            before = journal.read_bytes()
            binding = cancel.recovery_binding(state, self.intent(), release, self.proof)
            value = dict(binding=binding, receipt=None, state='pending')
            with patch('csl_sync_state.private_json', side_effect=AssertionError('readback wrote')), \
                    patch.object(state, 'set', side_effect=AssertionError('readback wrote')):
                self.assertEqual(cancel.completed_release(state, self.intent()), release)
                self.assertEqual(cancel.validate_recovery(state, self.intent(), value), value)
            self.assertEqual(journal.read_bytes(), before)
            for field in ('profile', 'release', 'source_stopped_proof_sha256'):
                bad = copy.deepcopy(value)
                bad['binding'][field] = None
                with self.subTest(field=field), self.assertRaises(SyncError):
                    cancel.validate_recovery(state, self.intent(), bad)
            other = self.intent() | dict(request_sha256='1'*64)
            with self.assertRaises(SyncError):
                cancel.completed_release(state, other)

    def test_missing_or_pending_release_cannot_bind_cancellation(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            state.set('device_id', self.release['source_device_id'])
            with self.assertRaises(SyncError):
                cancel.completed_release(state, self.intent())
            path = state.root / 'standalone-writer' / (self.release['request_id'] + '-release.json')
            private_json(path, dict(binding=cancel.writer.binding(self.release), state='pending'))
            with self.assertRaises(SyncError):
                cancel.completed_release(state, self.intent())

    def test_lost_cancel_ack_recovers_exact_receipt_without_second_post_or_fence_write(self):
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            state.set('device_id', self.release['source_device_id'])
            state.set('settings', {'endpoint': 'https://registry.invalid/session-registry/v1'})
            release = cancel.writer.binding(self.release)
            private_json(state.root / 'standalone-writer' / (release['request_id']+'-release.json'),
                         dict(binding=release, state='complete'), durable=True)
            q = dict(schema_version=1, action='cancel', intent=self.intent(),
                authorization='opaque.payload.signature', source_stopped_proof=self.proof,
                expected_watch_pid=123, expected_watch_birth=['fixture'])
            digest = stopped_checkpoint(self.proof, release)[1]
            rc = self.intent() | dict(cancel_sha256=cancel.writer.manifest_digest(self.intent()),
                state='canceled', restored_device_id=self.release['source_device_id'], restored_generation=4,
                source_stopped_proof_sha256=digest, target_terminal_evidence_sha256='f'*64,
                workspace_preparation_sha256='0'*64, evidence_kind='target_terminal_v1')
            registry = Mock()
            flushed = []
            synced = []
            real_fsync = os.fsync
            def fsync(fd):
                real_fsync(fd)
                info = os.fstat(fd)
                synced.append((info.st_dev, info.st_ino))
            real_flush = cancel.flush_directory
            def flush_profile(path):
                real_flush(path)
                flushed.append(path)
            def lost_ack(method, path, **options):
                self.assertIn(state.root, flushed)
                if os.name != 'nt':
                    for directory in (state.root, state.root/'standalone-cancel'):
                        info = directory.stat()
                        self.assertIn((info.st_dev, info.st_ino), synced)
                saved = cancel.read_private_json(cancel.recovery_path(state, self.intent()))
                self.assertEqual(saved['binding']['source_stopped_proof_sha256'], digest)
                self.assertIsNone(saved['receipt'])
                self.assertNotIn('authorization', saved['binding'])
                if method == 'GET':
                    raise SyncError('not_found', status=404)
                self.assertEqual(options['headers'], {'X-Vitral-Session-Writer': '2'})
                self.assertEqual(options['key'], self.intent()['recovery_id'])
                self.assertEqual(options['body'], {'intent': self.intent(), 'authorization': q['authorization']})
                raise SyncError('network_error', retryable=True)
            registry.call.side_effect = lost_ack
            with patch.object(state, 'save_session', side_effect=AssertionError('fence changed')), \
                    patch.object(cancel.writer, 'record_writer', side_effect=AssertionError('fence changed')), \
                    patch.object(cancel, 'flush_directory', side_effect=flush_profile), \
                    patch('os.fsync', side_effect=fsync):
                with self.assertRaises(SyncError):
                    cancel._exchange(state, registry, q, release)
                self.assertEqual([v.args[0] for v in registry.call.call_args_list], ['GET', 'POST'])
                registry.reset_mock()
                registry.call.side_effect = None
                registry.call.return_value = rc
                recovered = cancel._exchange(state, registry, q | dict(authorization='fresh.proof.signature'), release)
                self.assertEqual(recovered['receipt'], rc)
                self.assertEqual(recovered['state'], 'pending')  # Registry success is not local reconciliation.
                self.assertEqual(registry.call.call_count, 1)
                self.assertEqual(registry.call.call_args.args[0], 'GET')
                other = copy.deepcopy(q)
                other['intent']['recovery_id'] = '99999999-9999-4999-8999-999999999999'
                registry.reset_mock()
                with self.assertRaises(SyncError):
                    cancel._exchange(state, registry, other, release)
                registry.call.assert_not_called()
    def test_reconciliation_requires_current_authority_and_observation_never_repairs(self):
        from csl_sync_writer import profile_binding, writer_incarnation
        with tempfile.TemporaryDirectory() as directory, closing(State(Path(directory) / 'profile')) as state:
            state.set('device_id', self.release['source_device_id'])
            state.set('settings', {'endpoint': 'https://registry.invalid/session-registry/v1'})
            release, intent = cancel.writer.binding(self.release), self.intent()
            private_json(state.root / 'standalone-writer' / (release['request_id']+'-release.json'),
                         dict(binding=release, state='complete'), durable=True)
            binding = cancel.recovery_binding(state, intent, release, self.proof)
            rc = intent | dict(cancel_sha256=cancel.writer.manifest_digest(intent), state='canceled',
                restored_device_id=intent['source_device_id'], restored_generation=4,
                source_stopped_proof_sha256=binding['source_stopped_proof_sha256'],
                target_terminal_evidence_sha256='f'*64, workspace_preparation_sha256='0'*64,
                evidence_kind='target_terminal_v1')
            private_json(cancel.recovery_path(state, intent), dict(binding=binding, receipt=rc, state='pending'))
            local = dict(endpoint=state.get('settings')['endpoint'], registry_id=intent['recording_id'],
                snapshot_id=intent['snapshot_id'], account_id=intent['owner'], device_id=intent['source_device_id'],
                request_id=intent['request_id'], standalone_request=intent['request_sha256'],
                generation=2, state='released')
            state.save_session(release['provider'], release['native_id'], {'writer': local})
            fence = dict(state='released', binding=profile_binding(state))
            registry = Mock()
            registry.call.return_value = dict(id=intent['recording_id'], provider=release['provider'],
                native_id=intent['native_id'], snapshot_id=intent['snapshot_id'],
                writer=dict(device_id=intent['source_device_id'], generation=4, state='active'))
            def record(*args):
                local.update(state='active', generation=4)
                state.save_session(release['provider'], release['native_id'], {'writer': local})
                fence.update(state='active', writer=writer_incarnation(local))
            with patch('csl_sync_writer.check_fence', return_value=fence), \
                    patch.object(cancel.writer, 'record_writer', side_effect=record) as effect:
                with self.assertRaises(SyncError) as error:
                    cancel.reconcile(state, registry, intent, observe=True)
                self.assertEqual(error.exception.code, 'observation_unverified')
                effect.assert_not_called()
                self.assertEqual(cancel.reconcile(state, registry, intent), rc)
                effect.assert_called_once()
                with patch.object(state, 'save_session', side_effect=AssertionError('GET wrote')), \
                        patch('csl_standalone_cancel.private_json', side_effect=AssertionError('GET wrote')):
                    self.assertEqual(cancel.reconcile(state, registry, intent, observe=True), rc)
                registry.call.return_value['writer']['generation'] = 5
                with self.assertRaises(SyncError): cancel.reconcile(state, registry, intent)
                self.assertEqual(effect.call_count, 1)

    def test_cli_readback_never_constructs_mutating_state(self):
        import argparse, io
        from contextlib import redirect_stdout
        import csl_sync
        q = dict(schema_version=1, action='cancel-readback', intent=self.intent())
        args = argparse.Namespace(sync_action='standalone-writer', sync_home='/absent-observational-profile')
        with patch('csl_sync_mutation.read_wire', return_value=q) as read, \
                patch('csl_standalone_cancel.observe', return_value={'synthetic': 'receipt'}) as observe, \
                patch('csl_sync.State', side_effect=AssertionError('observation constructed State')), \
                redirect_stdout(io.StringIO()) as output:
            csl_sync.command(args, None)
        read.assert_called_once()
        observe.assert_called_once_with(args.sync_home, q)
        self.assertEqual(json.loads(output.getvalue()), {'synthetic': 'receipt'})

    def test_exact_full_checkpoint_hash_and_detached_native_subset(self):
        self.proof['recording']['snapshot_id'] = 'checkpoint-\u00e9'
        self.release['snapshot_id'] = 'checkpoint-\u00e9'
        full, digest, native = stopped_checkpoint(self.proof, self.release)
        raw = json.dumps(self.proof, ensure_ascii=True, allow_nan=False,
                         sort_keys=True, separators=(',', ':')).encode('ascii')
        self.assertEqual(digest, hashlib.sha256(raw).hexdigest())
        self.assertNotEqual(digest, hashlib.sha256(json.dumps(native, sort_keys=True,
                            separators=(',', ':')).encode('ascii')).hexdigest())
        self.proof['process']['pid'] = 999
        self.assertEqual(full['process']['pid'], 123)
        self.assertEqual(native['process']['pid'], 123)

    def test_rejects_scope_drift_and_open_or_partial_checkpoint(self):
        cases = []
        for section in ('collector', 'recording'):
            for key in self.proof[section]:
                bad = copy.deepcopy(self.proof)
                bad[section][key] = 'different'
                cases.append(bad)
            bad = copy.deepcopy(self.proof)
            bad[section]['extra'] = 'no'
            cases.append(bad)
        for change in ({'writer_generation': True}, {'writer_generation': 3},
                       {'extra': None}, {'collector': None}, {'process': None}):
            cases.append(copy.deepcopy(self.proof) | change)
        cases.append({key: self.proof[key] for key in ('keeper_session_id', 'process', 'end')})
        bad = copy.deepcopy(self.proof)
        bad['process']['pid'] += 1
        cases.append(bad)
        for bad in cases:
            with self.subTest(proof=bad), self.assertRaises(SyncError):
                stopped_checkpoint(bad, self.release)


if __name__ == '__main__':
    unittest.main()
