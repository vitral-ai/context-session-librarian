"""A pass gives way to a queued move request (T8, cl-win: a move waited a whole
pass over a long history). Synthetic transcripts only."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from csl_sync_engine import Collector, Providers
from csl_sync_fs import RequestYield, YieldGate
from csl_sync_http import HTTP, Registry
from csl_sync_state import State
from sync_support import FakeTokens, Peer


class YieldTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(); self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.home = self.root/'codex'; (self.home/'sessions').mkdir(parents=True)
        env = patch.dict(os.environ, CODEX_HOME=str(self.home), CLAUDE_CONFIG_DIR=str(self.root/'claude'))
        env.start(); self.addCleanup(env.stop)
        self.state = State(self.root/'state'); self.addCleanup(self.state.close)
        self.peer = Peer(); self.addCleanup(self.peer.close)
        self.waiting = []

    def collector(self, probe=None, **options):
        return Collector(self.state, Registry(self.peer.url, FakeTokens(), http=HTTP(sleep=lambda _: None)),
                         Providers(self.state.root), yield_probe=probe, **options)

    def transcript(self, text='prompt', size=0):
        sid = str(uuid.uuid4())
        path = self.home/'sessions'/f'rollout-{sid}.jsonl'
        rows = [{'type': 'session_meta', 'timestamp': '2099-01-01T00:00:00Z', 'payload': {'id': sid}},
                {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                 'content': [{'type': 'input_text', 'text': text + 'x' * size}]}}]
        path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        return sid

    def synced(self):
        return {sid for sid in self.ids if self.state.session('codex', sid).get('status') == 'synced'}

    def test_a_pass_gives_way_once_it_has_progressed_and_goes_on_where_it_stopped(self):
        self.ids = [self.transcript(f'conversation {i}') for i in range(12)]
        handled = []
        # A request is queued all the time: each pass still handles a conversation
        # before it gives way, so the round always finishes.
        always = lambda: handled.append(1) or True
        passes = 0
        while True:
            passes += 1
            result = self.collector(always).run(days=None, providers=['codex'])
            if not result.get('yielded'):
                break
            self.assertLess(passes, 40, 'repeated requests kept the pass from finishing')
        self.assertEqual(self.synced(), set(self.ids))
        self.assertGreater(passes, 2)
        self.assertIsNone(self.state.get('yield_resume_at'))
        # cl-verify #447: the round's end keeps what its earlier passes found.
        self.assertEqual({sid for _, sid in self.state.get('selected_sessions')}, set(self.ids))
        self.assertIsNone(self.state.get('yield_carry'))
        self.assertEqual(self.state.get('budget_deferrals') or {}, {}, 'a yield is not a budget deferral')

    def test_a_pass_whose_watcher_died_stops_and_the_next_pass_carries_on(self):
        """.63 watchdog: the dead-watcher stop leaves the state as a yield, so
        the next pass finishes the round with nothing lost."""
        from csl_sync_fs import PassActivity, pass_activity

        class StopAfterOne(PassActivity):
            def mark(self, step):
                super().mark(step)
                if step == 'conversation finished':
                    self.stop = True

        self.ids = [self.transcript(f'conversation {i}') for i in range(6)]
        pass_activity(StopAfterOne())
        try:
            first = self.collector(lambda: False).run(days=None, providers=['codex'])
        finally:
            pass_activity(None)
        self.assertTrue(first.get('yielded'))
        self.assertLess(len(self.synced()), len(self.ids))
        result = self.collector(lambda: False).run(days=None, providers=['codex'])
        self.assertNotIn('yielded', result)
        self.assertEqual(self.synced(), set(self.ids))
        self.assertEqual(self.state.get('budget_deferrals') or {}, {})

    def test_an_upload_marks_progress_slice_by_slice(self):
        import csl_sync_http
        from csl_sync_fs import PassActivity, pass_activity
        steps = []

        class Activity(PassActivity):
            def mark(self, step): steps.append(step)

        class Base:
            def send(self, data): pass

        class Connection(csl_sync_http._BeforeRequest, Base):
            sock, auto_open = object(), False

        pass_activity(Activity())
        try:
            Connection().send(b'x' * (csl_sync_http.SEND_SLICE * 3 + 1))
        finally:
            pass_activity(None)
        self.assertEqual(steps, ['upload'] * 4)

    def test_without_a_queued_request_a_pass_runs_as_before(self):
        self.ids = [self.transcript(f'conversation {i}') for i in range(5)]
        result = self.collector(lambda: False).run(days=None, providers=['codex'])
        self.assertNotIn('yielded', result)
        self.assertEqual(self.synced(), set(self.ids))

    def test_a_large_upload_gives_way_between_parts_and_resumes_its_stored_parts(self):
        self.ids = [self.transcript('big', size=5 * 1024 * 1024)]
        queued = {'now': False}
        uploads = []
        original = Registry.call

        def call(registry, method, path, *args, **kwargs):
            if method == 'PUT' and '/content' in path:
                uploads.append(path)
                queued['now'] = True  # a move is asked while the first part goes up
            return original(registry, method, path, *args, **kwargs)
        with patch.object(Registry, 'call', call):
            first = self.collector(lambda: queued['now'], chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            self.assertTrue(first.get('yielded'))
            self.assertEqual(len(uploads), 1, 'gave way after one part')
            queued['now'] = False
            second = self.collector(lambda: False, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
        self.assertNotIn('yielded', second)
        self.assertEqual(self.synced(), set(self.ids))
        offsets = [p for p in uploads]
        self.assertLessEqual(len(offsets), 7, 'the stored part was sent again from the start')

    def test_a_long_view_gives_way_between_pages_and_goes_on_from_its_position(self):
        """.63 (Cold1217, DEV registry log): a 500 MB conversation's view went
        up at ~2.5 s a page for over an hour while queued saves and Resumes
        waited; a stored page is progress, like a stored part."""
        sid = str(uuid.uuid4())
        path = self.home/'sessions'/f'rollout-{sid}.jsonl'
        rows = [{'type': 'session_meta', 'timestamp': '2099-01-01T00:00:00Z', 'payload': {'id': sid}}]
        rows += [{'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                  'content': [{'type': 'input_text', 'text': f'message {i} ' + 'y' * 2000}]}} for i in range(8000)]
        path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.ids = [sid]
        queued = {'now': False}
        views = []
        original = Registry.call

        def call(registry, method, path, *args, **kwargs):
            if method == 'PUT' and path.endswith('/view'):
                views.append(kwargs.get('body', {}).get('first_seq'))
                if not queued['now']:
                    # As on Cold1217: every part was stored by earlier passes,
                    # so this pass has made no progress before its view.
                    import csl_sync_fs
                    csl_sync_fs._gate.get().progressed = False
                    csl_sync_fs._gate.get().early = None
                queued['now'] = True  # a Resume is asked while the view goes up
            return original(registry, method, path, *args, **kwargs)
        with patch.object(Registry, 'call', call):
            first = self.collector(lambda: queued['now']).run(days=None, providers=['codex'])
            self.assertTrue(first.get('yielded'), 'the pass waited out the whole view')
            before = len(views)
            # cl-verify: progress per batch, so a resumed view still sends a batch.
            import csl_sync_engine
            self.assertGreaterEqual(before, csl_sync_engine.VIEW_PROGRESS_PAGES)
            queued['now'] = False
            second = self.collector(lambda: False).run(days=None, providers=['codex'])
        self.assertNotIn('yielded', second)
        self.assertEqual(self.synced(), set(self.ids))
        self.assertGreater(len(views), before, 'the view was not left unfinished by the first pass')
        self.assertEqual(len(views), len(set(views)), 'a stored page was sent again')

    def test_the_gate_waits_for_progress_and_probes_sparingly(self):
        clock = {'t': 0.0}
        probes = []
        gate = YieldGate(lambda: probes.append(1) or True, clock=lambda: clock['t'], every=0.2)
        gate.check()
        self.assertEqual(probes, [], 'no progress yet: no yield')
        gate.progressed = True
        with self.assertRaises(RequestYield):
            gate.check()
        gate.check()  # within 0.2 s: not probed again
        self.assertEqual(len(probes), 1)


    def test_a_pass_without_progress_gives_way_after_the_early_window(self):
        """.63 (Cold1217): reading a 690 MB conversation kept a Resume out for minutes."""
        clock = {'t': 0.0}
        gate = YieldGate(lambda: True, clock=lambda: clock['t'], every=0.2, early=10)
        clock['t'] = 20.0
        gate.check()  # not yet at a conversation: goes on
        gate.arm()
        clock['t'] = 25.0
        gate.check()  # no progress, inside the window: goes on
        clock['t'] = 30.5
        with self.assertRaises(RequestYield):
            gate.check()
        self.assertTrue(gate.gave_way_early)

    def test_a_big_first_conversation_gives_way_before_its_first_part(self):
        import csl_sync_engine
        self.ids = [self.transcript('big', size=5 * 1024 * 1024)]
        uploads = []
        original = Registry.call

        def call(registry, method, path, *args, **kwargs):
            if method == 'PUT' and '/content' in path:
                uploads.append(path)
            return original(registry, method, path, *args, **kwargs)
        with patch.object(Registry, 'call', call), patch.object(csl_sync_engine, 'EARLY_YIELD_SECONDS', 0):
            first = self.collector(lambda: True, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            self.assertTrue(first.get('yielded'))
            self.assertEqual(uploads, [], 'gave way before reading through to the first part')
            self.assertTrue(self.state.get('yield_early'))
            # The next pass may not give way early again: it stores a part first.
            second = self.collector(lambda: True, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            self.assertTrue(second.get('yielded'))
            self.assertEqual(len(uploads), 1)
            self.assertFalse(self.state.get('yield_early'))

    def test_early_way_giving_cannot_keep_a_round_from_finishing(self):
        import csl_sync_engine
        self.ids = [self.transcript(f'conversation {i}') for i in range(12)]
        passes = 0
        with patch.object(csl_sync_engine, 'EARLY_YIELD_SECONDS', 0):
            while True:
                passes += 1
                result = self.collector(lambda: True).run(days=None, providers=['codex'])
                if not result.get('yielded'):
                    break
                self.assertLess(passes, 60, 'requests kept the pass from finishing')
        self.assertEqual(self.synced(), set(self.ids))


    def test_a_big_conversation_still_saves_with_a_request_in_every_pass(self):
        """Coordinator: an early yield must never make the big read start over
        forever. The pass after an early yield cannot yield early, so it reads
        through and stores parts; stored parts are kept."""
        import csl_sync_engine
        sid = str(uuid.uuid4())
        rows = [{'type': 'session_meta', 'timestamp': '2099-01-01T00:00:00Z', 'payload': {'id': sid}}]
        rows += [{'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                  'content': [{'type': 'input_text', 'text': f'turn {i} ' + 'x' * 64 * 1024}]}} for i in range(320)]
        (self.home/'sessions'/f'rollout-{sid}.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.ids = [sid]  # about 20 MB in normal-sized records
        passes = 0
        with patch.object(csl_sync_engine, 'EARLY_YIELD_SECONDS', 0):
            while True:
                passes += 1
                result = self.collector(lambda: True, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
                if not result.get('yielded'):
                    break
                self.assertLess(passes, 80, 'the big conversation never saved')
        self.assertEqual(self.synced(), set(self.ids))


    def test_a_new_small_conversation_goes_first_when_a_split_round_resumes(self):
        """.63 (Cold1217): a conversation closed during a big upload's split
        round got its row only minutes later."""
        big = self.transcript('big', size=5 * 1024 * 1024)
        queued = {'now': False}
        original = Registry.call

        puts = []

        def call(registry, method, path, *args, **kwargs):
            result = original(registry, method, path, *args, **kwargs)
            if method == 'PUT' and '/content' in path:
                puts.append(path)
                queued['now'] = True
            return result
        with patch.object(Registry, 'call', call):
            first = self.collector(lambda: queued['now'], chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            self.assertTrue(first.get('yielded'))
            big_paths = set(puts)
            small = self.transcript('closed while the big one was saving')
            queued['now'], puts[:] = False, []
            self.collector(lambda: False, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
        self.assertTrue(puts, 'nothing was uploaded')
        self.assertNotIn(puts[0], big_paths, 'the resumed big conversation went before the new small one')
        self.ids = [big, small]
        self.assertEqual(self.synced(), {big, small})

    def test_a_steady_flow_of_new_small_conversations_cannot_starve_a_big_one(self):
        big = self.transcript('big', size=5 * 1024 * 1024)
        passes = 0
        smalls = []
        while True:
            passes += 1
            for _ in range(3):  # new conversations keep appearing
                smalls.append(self.transcript(f'new {len(smalls)}'))
            result = self.collector(lambda: True, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            self.ids = [big]
            if self.synced() == {big}:
                break
            self.assertLess(passes, 60, 'new conversations kept the big one from saving')


    def test_a_queued_writer_action_gets_in_at_once_but_never_twice_without_progress(self):
        """.63 (Cold1217 R1): a Resume waited out minutes of a big first read."""
        from csl_sync_fs import URGENT
        clock = {'t': 0.0}
        kind = {'now': URGENT}
        gate = YieldGate(lambda: kind['now'], clock=lambda: clock['t'], every=0.2, early=10)
        gate.check()  # not yet at a conversation
        gate.arm()
        clock['t'] = 1.0
        with self.assertRaises(RequestYield):
            gate.check()
        self.assertTrue(gate.gave_way_early, 'giving way without progress must count')
        kind['now'] = True  # a workspace push waits for progress or the early window
        clock['t'] = 2.0
        gate.check()
        # cl-verify: right after such a pass (early None) a writer action waits
        # for progress, so repeated asks cannot keep the save from finishing.
        after = YieldGate(lambda: URGENT, clock=lambda: clock['t'], every=0.2, early=None)
        after.arm()
        clock['t'] = 3.0
        after.check()
        after.progressed = True
        clock['t'] = 4.0
        with self.assertRaises(RequestYield):
            after.check()

    def test_the_probe_tells_a_writer_action_from_a_push(self):
        from csl_sync_fs import URGENT
        from csl_sync_mutation import queued_kind
        from csl_sync_state import private_json
        from csl_workspace import PUSH_FIELDS
        directory = self.root / 'writer-mutation'
        directory.mkdir(mode=0o700)
        self.assertFalse(queued_kind(directory))
        private_json(directory / 'request.json', {'request': {name: 'x' for name in PUSH_FIELDS}})
        self.assertIs(queued_kind(directory), True)
        private_json(directory / 'request.json', {'request': {'operation': 'writer_adopt_legacy'}})
        self.assertEqual(queued_kind(directory), URGENT)


    def test_a_big_conversation_still_saves_with_a_writer_action_queued_every_pass(self):
        """cl-verify #450: a Resume asked again and again must not stop forever
        the save it waits on."""
        from csl_sync_fs import URGENT
        sid = str(uuid.uuid4())
        rows = [{'type': 'session_meta', 'timestamp': '2099-01-01T00:00:00Z', 'payload': {'id': sid}}]
        rows += [{'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                  'content': [{'type': 'input_text', 'text': f'turn {i} ' + 'x' * 64 * 1024}]}} for i in range(160)]
        (self.home/'sessions'/f'rollout-{sid}.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.ids = [sid]
        passes = 0
        while True:
            passes += 1
            result = self.collector(lambda: URGENT, chunk_size=1024 * 1024).run(days=None, providers=['codex'])
            if not result.get('yielded'):
                break
            self.assertLess(passes, 80, 'queued writer actions kept the big conversation from saving')
        self.assertEqual(self.synced(), set(self.ids))


    def test_whole_file_reads_give_way_to_a_queued_resume(self):
        """.63 (Cold1217 B2, observed live): with a 2 GB conversation a Resume
        got no answer for 190 s: validating and hashing the whole file had no
        point where the pass could give way."""
        import csl_sync_providers, csl_sync_cache, csl_sync_engine
        from csl_sync_fs import URGENT, yield_gate
        path = self.root / 'big.jsonl'
        path.write_bytes(b'{"a":1}\n' * 300000)
        calls = [
            lambda: csl_sync_providers._descriptor(path, self.root, 'big.jsonl', 'transcript'),
            lambda: csl_sync_cache.hash_prefix(path, path.stat().st_size),
            lambda: csl_sync_engine.prefix(path, path.stat().st_size),
            lambda: list(csl_sync_providers._lines(path)),
        ]
        for call in calls:
            gate = YieldGate(lambda: URGENT, every=0.0, early=10)
            gate.arm()
            with self.subTest(call=call), yield_gate(gate), self.assertRaises(RequestYield):
                call()


if __name__ == '__main__':
    unittest.main()
