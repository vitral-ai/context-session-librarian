"""Return to an unchanged retired native checkpoint; never overwrite a fork."""
import copy
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import unittest
import uuid
import zipfile
from unittest.mock import patch

import test_sync_mutation as fixtures
from test_sync_mutation import request
from csl_sync_state import SyncError, read_private_json
from csl_sync_providers import raw_files, provider_home
from csl_sync_writer import read_fence
import csl_standalone_writer as writer
import csl_standalone_return as returns


class ReturnTests(unittest.TestCase):
    real_retirement = True
    download = fixtures.OperationTests.download

    def setUp(self):
        fixtures.OperationTests.setUp(self)
        self.root = self.root.resolve()
        from csl_sync_fs import extended_path
        self.native = extended_path(self.root/'native')
        self.stack.enter_context(patch('csl_sync_providers.provider_home', return_value=self.native))
        self.stack.enter_context(patch.dict(os.environ, {'CLAUDE_CONFIG_DIR':str(self.native)}))
        self.old_receipt = None

    def call(self, method, path, **kw):
        if method == 'GET' and self.old_receipt and '/writer/handoff/'+self.old_receipt['request_id']+'?' in path:
            self.calls.append((method, path, kw))
            return self.old_receipt
        return fixtures.OperationTests.call(self, method, path, **kw)

    def package(self, files):
        output = io.BytesIO()
        entries = []
        with zipfile.ZipFile(output, 'w') as archive:
            for i, item in enumerate(files):
                raw = item.pop('raw')
                member = 'sessions/'+self.q['native_id']+('/main.jsonl' if item['file_key']=='main' else '/files/'+item['relative_path'])
                entry = item | dict(file=member, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
                entries.append(entry)
                archive.writestr(member, raw)
            manifest = dict(format='codex-session-librarian', version=3, mode='raw',
                created_at='2026-12-02T12:00:00Z', sessions=[dict(id=self.q['native_id'],
                provider=self.q['provider'], primary=entries[0]['file'], files=entries)])
            if getattr(self, 'large_manifest', False): manifest['padding'] = 'x' * (256 * 1024)
            archive.writestr('manifest.json',json.dumps(manifest))
        self.q['manifest_sha256'] = writer.manifest_digest(manifest)
        self.package_bytes = output.getvalue()
        return manifest

    def fixture(self, provider='codex', companions=False):
        self.q = request(action='release', provider=provider, source_generation=1,
                         target_device_id='77777777-7777-4777-8777-777777777777')
        self.row.update(provider=provider, writer=dict(device_id=self.q['source_device_id'], generation=1, state='active'))
        if provider == 'claude':
            import csl_claude
            self.target = csl_claude.target_path(self.q['native_id'],self.root)
            record = dict(type='user', sessionId=self.q['native_id'], uuid=str(uuid.uuid4()),
                          message=dict(role='user',content='retired synthetic history'))
        else:
            self.target = self.native/'sessions'/('rollout-2026-12-02T12-00-00-'+self.q['native_id']+'.jsonl')
            record = dict(type='session_meta',payload=dict(id=self.q['native_id'],cwd=str(self.root)))
        self.target.parent.mkdir(parents=True)
        self.old_raw = (json.dumps(record)+'\n').encode()
        self.target.write_bytes(self.old_raw)
        if companions:
            sub = self.target.with_suffix('')/'subagents'/'agent-a.jsonl'
            sub.parent.mkdir(parents=True)
            sub.write_bytes(b'{"type":"user","message":{"role":"user","content":"child"}}\n')
            tool = self.target.with_suffix('')/'tool-results'/'result.txt'
            tool.parent.mkdir(parents=True)
            tool.write_bytes(b'immutable tool output')
        self.files = raw_files(provider,self.q['native_id'])
        manifest = self.package([{k:f[k] for k in ('file_key','relative_path','role')} |
                                 dict(raw=Path(f['path']).read_bytes()) for f in self.files])
        self.source.return_value = manifest
        self.state.save_session(provider,self.q['native_id'],dict(snapshot_id=self.q['snapshot_id'],status='synced'))
        self.assertEqual(writer.execute(self.state,self.q)['state'],'released')
        self.old_q = copy.deepcopy(self.q)
        self.old_receipt = copy.deepcopy(self.receipt) | dict(state='acquired')
        self.q = self.old_q | dict(action='stage', request_id=str(uuid.uuid4()), request_sha256='e'*64,
            snapshot_id='return-checkpoint', source_generation=2,
            source_device_id=self.old_q['target_device_id'],target_device_id=self.old_q['source_device_id'],cwd=str(self.root))
        self.q.pop('stopped_proof')
        self.new_raw = self.old_raw+b'{"type":"event_msg","payload":{"type":"task_complete"}}\n'
        self.incoming = [{k:f[k] for k in ('file_key','relative_path','role')} |
                         dict(raw=self.new_raw if f['file_key']=='main' else Path(f['path']).read_bytes()) for f in self.files]
        self.seal()

    def seal(self):
        self.package(copy.deepcopy(self.incoming))
        self.row['snapshot_id'] = self.q['snapshot_id']
        self.row['writer'] = dict(device_id=self.q['source_device_id'],generation=2,state='active')
        fixtures.OperationTests.call(self,'POST','/writer/handoff/release',body=writer.handoff_body(self.q))
        self.row['writer']['state'] = 'released'
        self.calls.clear()

    def posts(self):
        return [c for c in self.calls if c[0]=='POST' and not c[1].endswith('/writer/location')]

    def test_location_uses_completed_stage_and_retries_without_changing_readback(self):
        self.fixture()
        self.lose_location_reply = True
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        location = [call for call in self.calls if call[1].endswith('/writer/location')]
        self.assertEqual(len(location), 1)
        readback = self.q | dict(action='readback', readback_action='stage')
        self.calls.clear()
        self.assertEqual(writer.execute(self.state, readback)['state'], 'staged')
        self.assertFalse(any(call[0] == 'POST' for call in self.calls))
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        self.assertEqual([call for call in self.calls if call[1].endswith('/writer/location')], location)
        self.calls.clear()
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        self.assertFalse(any(call[0] == 'POST' for call in self.calls))

    def test_retirement_inspection_is_observational_and_does_not_prepare(self):
        self.fixture()
        before = {str(p): p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
        with patch.object(returns, 'save', side_effect=AssertionError('probe persisted')), \
                patch.object(writer, 'record_writer', side_effect=AssertionError('writer effect')):
            value = returns.inspect_retirement(self.state, self, self.q, self.target)
        self.assertEqual(value['retired']['binding'], writer.binding(self.old_q))
        self.assertEqual(value['prior_receipt'], self.old_receipt)
        self.assertFalse(returns.return_path(self.state, self.q).exists())
        self.assertEqual(before, {str(p): p.read_bytes() for p in self.root.rglob('*') if p.is_file()})
        self.assertTrue(self.calls)
        self.assertTrue(all(method == 'GET' for method, _, _ in self.calls))

    def test_return_to_this_machine_after_its_host_reenrolled(self):
        self.fixture()
        self.q |= dict(host_id='host-' + 'f' * 16, environment_id=str(uuid.uuid4()))
        value = returns.inspect_retirement(self.state, self, self.q, self.target)
        self.assertEqual(value['retired']['binding'], writer.binding(self.old_q))
        probed = self.probe.call_args.args[1]
        self.assertEqual((probed['host_id'], probed['environment_id']), (self.q['host_id'], self.q['environment_id']))
        for changed in (dict(host_id='host-' + 'e' * 16), dict(environment_id=str(uuid.uuid4()))):
            with self.subTest(changed=changed):
                q = self.old_q | dict(action='stage', request_id=self.q['request_id'], request_sha256=self.q['request_sha256'],
                    snapshot_id=self.q['snapshot_id'], source_generation=2, source_device_id=self.q['source_device_id'],
                    target_device_id=self.q['target_device_id'], cwd=self.q['cwd'], manifest_sha256=self.q['manifest_sha256']) | changed
                q.pop('stopped_proof')
                with self.assertRaises(SyncError) as refused:
                    returns.inspect_retirement(self.state, self, q, self.target)
                self.assertEqual(refused.exception.code, 'native_destination_conflict')

    def test_return_after_a_collector_update_changed_the_setup(self):
        self.fixture()
        self.q |= dict(setup_sha256='d' * 64)
        value = returns.inspect_retirement(self.state, self, self.q, self.target)
        self.assertEqual(value['retired']['binding'], writer.binding(self.old_q))
        self.assertEqual(self.probe.call_args.args[1]['setup_sha256'], 'd' * 64)
        for changed in (dict(account_id='f' * 24), dict(expected_device_id='99999999-9999-4999-8999-999999999999')):
            with self.subTest(changed=changed), self.assertRaises(SyncError) as refused:
                returns.inspect_retirement(self.state, self, self.q | changed, self.target)
            self.assertEqual(refused.exception.code, 'native_destination_conflict')

    def test_return_stage_after_a_collector_update_changed_the_setup(self):
        self.fixture()
        self.q |= dict(setup_sha256='d' * 64)
        self.probe.reset_mock()
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        self.assertTrue(self.probe.call_args_list)
        for call in self.probe.call_args_list:
            self.assertEqual(call.args[1]['setup_sha256'], 'd' * 64)

    def test_codex_return_and_exact_replay_archive_retired_bytes(self):
        self.fixture()
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)
        self.assertEqual((returns.return_path(self.state,self.q).parent/'archive'/'0').read_bytes(),self.old_raw)
        self.assertEqual(len(self.posts()),1)
        self.assertEqual(read_fence('codex',self.q['native_id'])['state'],'active')
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(len(self.posts()),1)

    def test_claude_return_archives_companions_and_publishes_primary_last(self):
        self.fixture('claude',companions=True)
        from csl_sync_fs import durable_replace
        seen=[]
        def replace(src,dst):
            if str(dst).startswith(str(self.native)): seen.append(str(dst))
            return durable_replace(src,dst)
        # Append-only companion grows; immutable tool output stays identical.
        self.incoming[1]['raw'] += b'{"type":"assistant","message":{"role":"assistant","content":"continued"}}\n'
        self.seal()
        with patch('csl_sync_fs.durable_replace',side_effect=replace):
            self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(seen[-1],str(self.target))
        archive=returns.return_path(self.state,self.q).parent/'archive'
        for i,f in enumerate(self.files):
            self.assertEqual(hashlib.sha256((archive/str(i)).read_bytes()).hexdigest(),f['sha256'])
        self.assertEqual(self.target.read_bytes(),self.new_raw)

    def test_missing_historical_proof_refuses_before_acquire(self):
        self.fixture()
        returns.retirement_path(self.state,self.old_q['request_id']).unlink()
        with self.assertRaisesRegex(SyncError,'native_destination_conflict'): writer.execute(self.state,self.q)
        self.assertEqual(self.posts(),[])
        self.assertEqual(read_fence('codex',self.q['native_id'])['state'],'released')

    def test_records_added_to_a_released_copy_are_kept_aside_and_replaced(self):
        # v0.4.62 (cl-win T4): an agent opened on a moved conversation wrote a
        # few records before Vitral stopped it. The return no longer refuses:
        # the newer copy replaces the file and the local bytes are archived.
        self.fixture()
        local=self.old_raw+b'{"type":"turn_context","payload":{}}\n'
        self.target.write_bytes(local)
        value=returns.inspect_retirement(self.state,self,self.q,self.target)
        self.assertFalse(value['local_messages'])
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)
        archive=returns.return_path(self.state,self.q).parent/'archive'
        self.assertIn(local,[p.read_bytes() for p in archive.iterdir()])

    def test_codex_opening_records_with_a_developer_message_are_replaced(self):
        # cl-verify (clv42l): a Codex picker refusal appended these 5 records.
        self.fixture()
        self.target.write_bytes(self.old_raw+b''.join(json.dumps(r).encode()+b'\n' for r in (
            {'type': 'event_msg', 'payload': {'type': 'thread_settings_applied'}},
            {'type': 'event_msg', 'payload': {'type': 'task_started'}},
            {'type': 'response_item', 'payload': {'type': 'message', 'role': 'developer',
                                                  'content': [{'type': 'input_text', 'text': '<tools>'}]}},
            {'type': 'world_state', 'payload': {}},
            {'type': 'turn_context', 'payload': {}})))
        value=returns.inspect_retirement(self.state,self,self.q,self.target)
        self.assertFalse(value['local_messages'])

    def test_messages_added_to_a_released_copy_still_refuse(self):
        # cl-verify on #445: real turns written here after the release are not
        # replaced silently; the return refuses and Fork stays the way out.
        self.fixture()
        for line in (b'{"type":"event_msg","payload":{"type":"user_message","message":"hi"}}\n',
                     b'{"type":"response_item","payload":{"type":"message","role":"assistant"}}\n',
                     b'{"type":"response_item","payload":{"type":"message","role":"user"}}\n',
                     b'{"type":"response_item","payload":{"type":"message"}}\n',
                     b'{"type":"user","message":{}}\n'):
            self.target.write_bytes(self.old_raw+line)
            with self.assertRaisesRegex(SyncError,'native_destination_conflict'):
                returns.inspect_retirement(self.state,self,self.q,self.target)
        self.assertEqual(self.posts(),[])

    def test_a_rewritten_or_partial_released_transcript_still_refuses(self):
        self.fixture()
        from csl_sync_providers import ProviderError
        for raw in (self.old_raw+b'{"partial":', b'X'+self.old_raw[1:]+b'{}\n', self.old_raw[:-1]):
            self.target.write_bytes(raw)
            # Refused either by the return check or the provider's own reader.
            with self.assertRaises((SyncError, ProviderError)):
                returns.inspect_retirement(self.state,self,self.q,self.target)
        self.assertEqual(self.posts(),[])

    def test_changed_metadata_in_a_released_copy_is_replaced_and_kept_as_backup(self):
        # R8-4: only non-record files changed; the incoming version replaces them
        # after publish() archives the current bytes.
        self.fixture('claude',companions=True)
        tool = self.target.with_suffix('')/'tool-results'/'result.txt'
        tool.write_bytes(b'rewritten tool output')
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)
        archive=returns.return_path(self.state,self.q).parent/'archive'
        self.assertIn(b'rewritten tool output',[p.read_bytes() for p in archive.iterdir()])

    def test_return_after_a_sign_in_reset_the_checkpoints(self):
        # R8-4: sign-in resets checkpoints; a released conversation keeps its snapshot.
        self.fixture()
        self.state.reset_checkpoints()
        self.assertEqual(self.state.session('codex',self.q['native_id'])['snapshot_id'],self.old_q['snapshot_id'])
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)

    def test_return_after_an_older_sign_in_wiped_the_snapshot(self):
        # Machines signed in before the fix lost the local snapshot id; the released
        # writer record still pins the same snapshot, so the return goes ahead.
        self.fixture()
        local = self.state.session('codex',self.q['native_id'])
        self.state.save_session('codex',self.q['native_id'],
                                {'files':{}, 'view':{}, 'status':'pending', 'writer':local['writer']})
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)

    def test_stopped_proof_refusal_precedes_acquire(self):
        self.fixture()
        self.probe.side_effect=SyncError('resume_stop_proof_required')
        with self.assertRaisesRegex(SyncError,'resume_stop_proof_required'): writer.execute(self.state,self.q)
        self.assertEqual(self.posts(),[])

    def test_unproven_package_is_durable_acquired_held_conflict(self):
        self.fixture()
        self.incoming[0]['raw']=self.new_raw.replace(b'session_meta',b'session_other')
        # Keep a matching native ID in a later record; identity alone is insufficient.
        self.incoming[0]['raw']+=self.old_raw
        self.seal()
        for q in (self.q,self.q,self.q|dict(action='readback',readback_action='stage')):
            with self.assertRaises(SyncError) as result: writer.execute(self.state,q)
            self.assertEqual((result.exception.code,result.exception.retryable),('native_return_conflict',False))
        self.assertEqual(len(self.posts()),1)
        saved=returns.load(self.state,self.q)
        self.assertTrue(saved['conflict']); self.assertEqual(saved['acquired'],self.receipt)
        local=self.state.session('codex',self.q['native_id'])['writer']
        self.assertEqual(local['registry_acquired'],self.receipt)
        self.assertEqual((local['generation'],local['state']),(3,'pending'))
        self.assertEqual(self.target.read_bytes(),self.old_raw)
        self.assertEqual(read_fence('codex',self.q['native_id'])['state'],'pending')
        self.assertFalse((returns.return_path(self.state,self.q).parent/'archive').exists())
        with self.assertRaisesRegex(SyncError,'writer_fenced'):
            writer.execute(self.state,self.q|dict(request_id=str(uuid.uuid4())))

    def held_conflict(self):
        self.fixture()
        self.incoming[0]['raw'] = self.new_raw.replace(b'session_meta', b'session_other') + self.old_raw
        self.seal()
        with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
            writer.execute(self.state, self.q)
        return writer.return_failure(self.state, self.q)

    def test_held_failure_is_closed_exact_and_identical_on_readback(self):
        answer = self.held_conflict()
        readback = self.q | dict(action='readback', readback_action='stage')
        self.assertEqual(writer.return_failure(self.state, readback), answer)
        self.assertEqual(writer.validate_response(readback, answer), answer)
        self.assertEqual(answer, dict(schema_version=1, action='stage', request_id=self.q['request_id'],
            request_sha256=self.q['request_sha256'], error='native_return_conflict', retryable=False,
            acquired_receipt=self.receipt))
        from csl_sync_mutation import read_wire, MAX_WIRE
        raw = json.dumps(answer).encode()
        self.assertLess(len(raw), MAX_WIRE)
        self.assertEqual(read_wire(io.BytesIO(raw)), answer)
        with self.assertRaises(SyncError):
            read_wire(io.BytesIO(raw[:-1]+b',"error":"native_return_conflict"}'))

    def test_failure_codec_refuses_every_authority_or_identity_difference(self):
        answer = self.held_conflict()
        mutations = [answer | {'extra':1}, answer | {'schema_version':True}, answer | {'retryable':None},
                     answer | {'action':'readback'}, answer | {'acquired_receipt':None}]
        for key in ('request_id', 'request_sha256'):
            mutations.append(answer | {key:'different'})
        for key in answer['acquired_receipt']:
            receipt = copy.deepcopy(answer['acquired_receipt'])
            receipt[key] = None
            mutations.append(answer | {'acquired_receipt':receipt})
        mutations.append(answer | {'acquired_receipt':answer['acquired_receipt'] | {'extra':1}})
        for bad in mutations:
            with self.subTest(bad=bad), self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
                writer.validate_response(self.q, bad)
        with self.assertRaises(SyncError): writer.validate_response(self.old_q, answer)

    def test_failure_requires_durable_pending_fence_and_exact_receipt(self):
        self.held_conflict()
        local = self.state.session('codex', self.q['native_id'])
        local['writer']['registry_acquired']['request_sha256'] = 'f'*64
        self.state.save_session('codex', self.q['native_id'], local)
        with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
            writer.return_failure(self.state, self.q)

    def test_ambiguous_acquisition_cannot_emit_held_authority(self):
        self.fixture()
        self.lose_reply = True
        with self.assertRaisesRegex(SyncError, 'network_error'): writer.execute(self.state, self.q)
        self.assertIsNone(returns.load(self.state, self.q)['acquired'])
        with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
            writer.return_failure(self.state, self.q)

    def test_worker_and_cli_emit_exact_held_failure_with_exit_one(self):
        answer = self.held_conflict()
        from contextlib import nullcontext
        from types import SimpleNamespace
        import csl_sync_mutation as broker
        import csl_sync_watch as watch
        import csl_sync
        for q in (self.q, self.q | dict(action='readback', readback_action='stage')):
            envelope = dict(owner={k:q['expected_watch_'+k] for k in ('pid','birth')}, request=q)
            output = io.StringIO()
            with patch('csl_sync_state.State', return_value=self.state), patch.object(self.state, 'close'), \
                    patch('csl_sync_watch.pass_lock', return_value=nullcontext()), \
                    patch.object(broker, 'valid_envelope', return_value=True), \
                    patch.dict(os.environ, {watch.LOCK_ENV:'fixture'}), \
                    patch('sys.stdin', io.TextIOWrapper(io.BytesIO(json.dumps(envelope).encode()))), \
                    patch('sys.stdout', output):
                broker.worker(self.state.root)
            self.assertEqual(json.loads(output.getvalue()), answer)
            output, errors = io.StringIO(), io.StringIO()
            args = SimpleNamespace(sync_action='standalone-writer', sync_home=str(self.state.root))
            with patch.object(csl_sync, 'State', return_value=self.state), patch.object(self.state, 'close'), \
                    patch.object(broker, 'submit', return_value=answer), \
                    patch('sys.stdin', io.TextIOWrapper(io.BytesIO(json.dumps(q).encode()))), \
                    patch('sys.stdout', output), patch('sys.stderr', errors), self.assertRaises(SystemExit) as result:
                csl_sync.command(args, None)
            self.assertEqual(result.exception.code, 1)
            self.assertEqual(json.loads(output.getvalue()), answer)
            self.assertEqual(errors.getvalue(), '')

    def test_interrupted_conflict_fence_update_needs_effectful_stage_recovery(self):
        self.fixture()
        self.incoming[0]['raw'] = self.new_raw.replace(b'session_meta', b'session_other') + self.old_raw
        self.seal()
        original = writer.record_writer
        def record(*args, **kwargs):
            if kwargs.get('return_conflict'): raise OSError('crash before conflict fence')
            return original(*args, **kwargs)
        with patch.object(writer, 'record_writer', side_effect=record):
            with self.assertRaisesRegex(OSError, 'crash before conflict fence'):
                writer.execute(self.state, self.q)
        with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
            writer.return_failure(self.state, self.q)
        with patch.object(writer, 'record_writer') as writes:
            with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
                writer.execute(self.state, self.q | dict(action='readback', readback_action='stage'))
            writes.assert_not_called()
        with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
            writer.execute(self.state, self.q)
        self.assertEqual(writer.return_failure(self.state, self.q)['acquired_receipt'], self.receipt)

    def test_unexpected_local_companion_after_partial_publish_stays_held(self):
        self.fixture('claude', companions=True)
        from csl_sync_fs import durable_replace
        def replace(src, dst):
            result = durable_replace(src, dst)
            if str(dst) == str(self.target): raise OSError('crash after primary')
            return result
        with patch('csl_sync_fs.durable_replace', side_effect=replace):
            with self.assertRaises(OSError): writer.execute(self.state, self.q)
        (self.target.with_suffix('')/'tool-results'/'extra.txt').write_bytes(b'unexpected branch')
        with self.assertRaisesRegex(SyncError, 'native_return_conflict'): writer.execute(self.state, self.q)
        self.assertEqual(read_fence('claude', self.q['native_id'])['state'], 'pending')
        self.assertEqual(writer.return_failure(self.state, self.q)['acquired_receipt'], self.receipt)

    def assert_companion_conflict(self, missing):
        self.fixture('claude',companions=True)
        if missing: self.incoming.pop()
        else: self.incoming[-1]['raw']=b'rewritten tool output'
        self.seal()
        with self.assertRaisesRegex(SyncError,'native_return_conflict'): writer.execute(self.state,self.q)
        self.assertEqual(self.target.read_bytes(),self.old_raw)
        self.assertTrue(returns.load(self.state,self.q)['conflict'])

    def test_rewritten_immutable_companion_refused(self):
        self.assert_companion_conflict(False)

    def test_missing_retired_companion_refused(self):
        self.assert_companion_conflict(True)

    def test_lost_acquire_ack_replays_same_request_without_early_swap(self):
        self.fixture()
        self.lose_reply=True
        with self.assertRaisesRegex(SyncError,'network_error'): writer.execute(self.state,self.q)
        self.assertEqual(self.target.read_bytes(),self.old_raw)
        self.assertEqual(getattr(self,'download_count',0),0)
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(len(self.posts()),1)
        self.assertEqual(self.target.read_bytes(),self.new_raw)

    def crash_replay(self, provider, fail_after):
        self.fixture(provider,companions=provider=='claude')
        if provider=='claude':
            self.incoming[1]['raw']+=b'{"continued":true}\n'
            self.seal()
        from csl_sync_fs import durable_replace
        swapped=[]
        def replace(src,dst):
            result=durable_replace(src,dst)
            if str(dst).startswith(str(self.native)):
                swapped.append(str(dst))
                if len(swapped)==fail_after: raise OSError('crash after swap')
            return result
        with patch('csl_sync_fs.durable_replace',side_effect=replace):
            with self.assertRaisesRegex(OSError,'crash after swap'): writer.execute(self.state,self.q)
        saved=returns.load(self.state,self.q)
        self.assertEqual(saved['acquired'],self.receipt)
        self.assertIsNotNone(saved['plan'])
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(self.target.read_bytes(),self.new_raw)
        self.assertEqual(len(self.posts()),1)
        self.assertEqual((returns.return_path(self.state,self.q).parent/'archive'/'0').read_bytes(),self.old_raw)

    def test_recovery_after_primary_replacement(self):
        self.crash_replay('codex',1)

    def test_recovery_after_companion_before_primary_replacement(self):
        self.crash_replay('claude',1)

    def test_archive_interruption_replays_before_any_swap(self):
        self.fixture('claude',companions=True)
        from csl_transfer import publish_session_file
        calls=[]
        def publish(src,dst):
            result=publish_session_file(src,dst)
            calls.append(dst)
            if len(calls)==1: raise OSError('crash after archive')
            return result
        with patch('csl_transfer.publish_session_file',side_effect=publish):
            with self.assertRaisesRegex(OSError,'crash after archive'): writer.execute(self.state,self.q)
        self.assertEqual(self.target.read_bytes(),self.old_raw)
        self.assertEqual(writer.execute(self.state,self.q)['state'],'staged')
        self.assertEqual(len(self.posts()),1)

    def test_settled_held_readback_does_not_write_row_or_fence(self):
        answer = self.held_conflict()
        with patch.object(writer, 'record_writer') as writes, patch('csl_sync_writer.save_fence') as fences:
            with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
                writer.execute(self.state, self.q | dict(action='readback', readback_action='stage'))
            self.assertEqual(writer.return_failure(self.state, self.q), answer)
            writes.assert_not_called(); fences.assert_not_called()

    def interrupt_download(self):
        with patch.object(self, 'download', side_effect=OSError('download interrupted')):
            with self.assertRaisesRegex(OSError, 'download interrupted'):
                writer.execute(self.state, self.q)
        self.assertEqual(returns.load(self.state, self.q)['acquired'], self.receipt)

    def test_missing_retired_primary_after_acquire_is_held(self):
        self.fixture(); self.interrupt_download()
        self.target.unlink()
        with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
            writer.execute(self.state, self.q)
        self.assertEqual(writer.return_failure(self.state, self.q)['acquired_receipt'], self.receipt)

    def test_partial_retired_record_after_acquire_is_held(self):
        self.fixture(); self.interrupt_download()
        self.target.write_bytes(self.old_raw + b'{"incomplete":')
        with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
            writer.execute(self.state, self.q)
        self.assertTrue(returns.load(self.state, self.q)['conflict'])

    def test_inventory_io_uncertainty_after_acquire_is_not_terminal(self):
        self.fixture(); self.interrupt_download()
        from csl_sync_providers import ProviderError
        with patch.object(returns, 'inventory', side_effect=ProviderError('source_unavailable')):
            with self.assertRaisesRegex(ProviderError, 'source_unavailable'):
                writer.execute(self.state, self.q)
        self.assertFalse(returns.load(self.state, self.q)['conflict'])
        with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
            writer.return_failure(self.state, self.q)

    def test_partial_record_during_publication_verification_is_held(self):
        self.fixture()
        original = returns.publish
        def publish(state, q, value, plans):
            self.target.write_bytes(self.old_raw + b'{')
            return original(state, q, value, plans)
        with patch.object(returns, 'publish', side_effect=publish):
            with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
                writer.execute(self.state, self.q)
        self.assertTrue(returns.load(self.state, self.q)['conflict'])

    def test_oversized_retirement_proof_does_not_block_forward_release(self):
        self.large_manifest = True
        self.fixture()
        self.assertFalse(returns.retirement_path(self.state, self.old_q['request_id']).exists())
        with self.assertRaisesRegex(SyncError, 'native_destination_conflict'):
            writer.execute(self.state, self.q)
        self.assertEqual(self.posts(), [])

    @unittest.skipIf(os.name == 'nt', 'POSIX directory durability fault')
    def test_archive_link_before_fsync_is_resynced_on_replay(self):
        self.fixture()
        from csl_transfer import publish_session_file
        def interrupted(src, dst):
            publish_session_file(src, dst)
            raise OSError('after link before fsync')
        with patch('csl_transfer.publish_session_file', side_effect=interrupted):
            with self.assertRaisesRegex(OSError, 'after link before fsync'):
                writer.execute(self.state, self.q)
        from csl_sync_fs import flush_directory
        seen = []
        def flush(path):
            seen.append(path); flush_directory(path)
        with patch('csl_sync_fs.flush_directory', side_effect=flush):
            self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        archive = returns.return_path(self.state, self.q).parent / 'archive'
        self.assertIn(archive, seen); self.assertIn(archive.parent, seen)

    @unittest.skipIf(os.name == 'nt', 'POSIX directory durability fault')
    def test_replacement_before_fsync_is_resynced_on_replay(self):
        self.fixture()
        from csl_sync_fs import durable_replace, flush_directory
        def interrupted(src, dst):
            durable_replace(src, dst)
            if str(dst) == str(self.target): raise OSError('after replace before fsync')
        with patch('csl_sync_fs.durable_replace', side_effect=interrupted):
            with self.assertRaisesRegex(OSError, 'after replace before fsync'):
                writer.execute(self.state, self.q)
        seen = []
        def flush(path):
            seen.append(path); flush_directory(path)
        with patch('csl_sync_fs.flush_directory', side_effect=flush):
            self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        self.assertIn(self.target.parent, seen)

    def test_comparison_eio_after_acquire_remains_unknown_then_recovers(self):
        self.fixture()
        original = returns.validate_plan
        from csl_sync_fs import open_read
        def read(path):
            if Path(path) == self.target: raise OSError(errno.EIO, 'transient comparison read')
            return open_read(path)
        def validate(*args):
            with patch('csl_sync_fs.open_read', side_effect=read):
                return original(*args)
        with patch.object(returns, 'validate_plan', side_effect=validate):
            with self.assertRaisesRegex(OSError, 'transient comparison read'):
                writer.execute(self.state, self.q)
        self.assertFalse(returns.load(self.state, self.q)['conflict'])
        with self.assertRaisesRegex(SyncError, 'writer_outcome_unknown'):
            writer.return_failure(self.state, self.q)
        self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        self.assertEqual(len(self.posts()), 1)

    def test_definitive_path_conflict_after_inventory_is_held(self):
        self.fixture()
        original = returns.publish
        verify = returns.verify_current
        from csl_resume import safe_destination
        checked = False
        def check(*args, **kwargs):
            nonlocal checked
            verify(*args, **kwargs); checked = True
        def safe(path, root):
            if checked and path == self.target: raise SyncError('native_destination_conflict')
            return safe_destination(path, root)
        def publish(*args):
            with patch.object(returns, 'verify_current', side_effect=check), \
                    patch('csl_resume.safe_destination', side_effect=safe):
                return original(*args)
        with patch.object(returns, 'publish', side_effect=publish):
            with self.assertRaisesRegex(SyncError, 'native_return_conflict'):
                writer.execute(self.state, self.q)
        self.assertEqual(writer.return_failure(self.state, self.q)['acquired_receipt'], self.receipt)
        self.assertEqual(self.target.read_bytes(), self.old_raw)

    @unittest.skipIf(os.name == 'nt', 'POSIX directory durability fault')
    def test_new_companion_ancestors_are_synced_on_exact_replay(self):
        self.fixture('claude')
        relative = 'session/tool-results/new.txt'
        self.incoming.append(dict(file_key='f-' + hashlib.sha256(relative.encode()).hexdigest(),
                                  relative_path=relative, role='tool_result', raw=b'new immutable result'))
        self.seal()
        destination = self.target.with_suffix('') / 'tool-results' / 'new.txt'
        from csl_sync_fs import flush_directory
        def interrupted(path):
            flush_directory(path)
            if path == destination.parent: raise OSError('before ancestor sync')
        with patch('csl_sync_fs.flush_directory', side_effect=interrupted):
            with self.assertRaisesRegex(OSError, 'before ancestor sync'):
                writer.execute(self.state, self.q)
        self.assertTrue(destination.exists())
        self.assertEqual(self.target.read_bytes(), self.old_raw)
        seen = []
        def flush(path):
            seen.append(path); flush_directory(path)
        with patch('csl_sync_fs.flush_directory', side_effect=flush):
            self.assertEqual(writer.execute(self.state, self.q)['state'], 'staged')
        parent = destination.parent
        while True:
            self.assertIn(parent, seen)
            if parent == self.native: break
            parent = parent.parent


if __name__=='__main__': unittest.main()
