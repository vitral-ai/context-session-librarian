from functools import partial
import asyncio
import io
import json
import logging
from pathlib import Path
import shlex
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, RLock
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, AsyncMock, Mock, patch
import uuid

from csl_agents import deliver as deliver_hub
from csl_bridge_engine import Connector
from csl_bridge_hooks import surface_nats
from csl_bridge_store import BridgeError, Store, encode, neutralize_headers
from csl_ci_notice import notice_request
from codex_sessions import build_parser, main
from csl_nats import (MAX_DIGEST, NATIVE_PEER, ClaudeInbox, ClaudePending, Client, CodexPending, ControlRejected, Ledger, agent_name, body_text, deliver_codex,
                      close_best_effort, codex_woken_ids, delivery_fingerprint, delivery_parts, post_saved, print_unread, raw_fingerprint, receive_one, recover_acks, remember_send,
                      replay_outbox)


class NatsAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.config_path = self.home / "adapter config.json"
        self.deliver_codex = partial(deliver_codex, config_path=self.config_path)
        self.store = Store(self.home, create=True)
        self.addCleanup(self.store.close)
        self.thread = str(uuid.uuid4())
        self.turn = str(uuid.uuid4())
        self.id = str(uuid.uuid4())
        self.ledger = Ledger(self.store, 'vi', 'alice', self.thread)
        self.connection = SimpleNamespace(request=AsyncMock())
        self.client = Client(self.connection, 'vi', 'alice', broker='primary')
        self.client.consumer_created = 'fixture-consumer'
        self.client.consumer_incarnation = AsyncMock(side_effect=lambda: self.client.consumer_created)
        self.calls = []

        async def receipt(message_id, state):
            self.assertEqual(message_id, self.id)
            self.calls.append(state)
            return state

        async def ack_sync(**_):
            self.assertEqual(self.rows()[0]['ack_state'], 'ack_intent')
            self.calls.append('broker ACK')

        self.client.receipt = receipt
        self.message = SimpleNamespace(
            subject='csl.vi.agent.alice.inbox',
            reply='$JS.ACK.CSL_MSG.agent-alice.1.42.2.1234.0',
            data=json.dumps({'v': 1, 'id': self.id, 'from': 'bob', 'to': 'alice',
                             'body': 'x' * 49152, 'kind': 'message'}).encode(),
            ack_sync=AsyncMock(side_effect=ack_sync), nak=AsyncMock(),
        )
        self.deliver = Mock(return_value=self.turn)

    def rows(self):
        return self.store.rows('SELECT * FROM nats_delivered')

    async def test_ack_order_and_replay_after_reopening_ledger(self):
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver))
        self.assertEqual(self.calls, ['delivered', 'broker ACK', 'acked'])
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        ledger = Ledger(reopened, 'vi', 'alice', self.thread)
        self.message.ack_sync.side_effect = None
        self.assertTrue(await receive_one(self.client, ledger, self.message, self.deliver))
        self.deliver.assert_called_once()
        self.assertEqual(self.message.ack_sync.await_count, 2)

    async def test_unavailable_native_does_not_ack(self):
        self.deliver.return_value = None
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, self.deliver))
        self.assertEqual(self.rows(), [])
        self.message.nak.assert_awaited_once_with(delay=60)
        self.message.ack_sync.assert_not_awaited()

    async def test_codex_holds_unloaded_mail_and_retries_after_same_consumer_reconnect(self):
        pending = CodexPending()
        self.client.consumer_created = 'fixture-consumer'
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        self.client.request = AsyncMock(return_value={'expired': [], 'busy': []})
        probe = Mock(return_value='agent_not_loaded')
        stop = Event()
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, self.deliver,
                                           defer=pending.hold))
        await pending.settle(self.client, self.ledger, self.deliver, None, probe, (OSError,), stop.is_set)
        self.deliver.assert_not_called()
        self.message.nak.assert_not_awaited()
        self.connection.publish.assert_awaited_once_with(self.message.reply, b'+WPI')
        self.assertEqual(self.rows(), [])

        async def ack(subject, payload, *, timeout):
            self.assertEqual((subject, payload), (self.message.reply, b'+ACK'))
            await self.message.ack_sync(timeout=timeout)

        connection = SimpleNamespace(request=AsyncMock(side_effect=ack), publish=AsyncMock())
        client = Client(connection, 'vi', 'alice', broker='primary')
        client.consumer_created = self.client.consumer_created
        client.consumer_incarnation = self.client.consumer_incarnation
        client.request, client.receipt = self.client.request, self.client.receipt
        pending.bind(client)
        probe.return_value = None
        await pending.settle(client, self.ledger, self.deliver, None, probe, (OSError,), stop.is_set)
        self.deliver.assert_called_once()
        self.assertEqual(self.calls, ['delivered', 'broker ACK', 'acked'])
        self.assertEqual(pending.messages, {})

    async def test_codex_old_thread_fence_keeps_first_frame_and_settles_second(self):
        native, _ = self.dual_transport()
        old_id, old_thread = str(uuid.uuid4()), str(uuid.uuid4())
        old_envelope = {'v': 1, 'id': old_id, 'from': 'bob', 'to': 'alice',
                        'body': 'Old thread item', 'kind': 'message'}
        old_frame = SimpleNamespace(subject=self.message.subject,
                                    reply='$JS.ACK.CSL_MSG.agent-alice.2.41.1.1234.0',
                                    data=encode(old_envelope).encode())
        old_ledger = Ledger(self.store, 'vi', 'alice', old_thread)
        with self.store.transaction() as db:
            db.execute("UPDATE agents SET thread=? WHERE name='alice'", (old_thread,))
            self.store.reserve(NATIVE_PEER, {'id': old_id, 'op': 'followup', 'target': 'alice'},
                               transaction=db)
            db.execute("UPDATE agents SET thread=? WHERE name='alice'", (self.thread,))
        self.store.operation(old_id, 'uncertain', {'state': 'uncertain'})
        fingerprint = delivery_fingerprint(old_envelope)
        original_handoff = dict(old_ledger.handoff(old_id, fingerprint, [old_id]))
        original_operation = self.store.native_operation(old_id, old_thread)

        pending = CodexPending()
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        self.client.request = AsyncMock(return_value={'expired': [], 'busy': []})
        deliver = partial(deliver_codex, native, self.thread, config_path=self.config_path)
        for frame in (old_frame, self.message):
            self.assertFalse(await receive_one(self.client, self.ledger, frame, deliver, defer=pending.hold))
        await pending.settle(self.client, self.ledger, deliver, None, lambda: None,
                             (BridgeError,), lambda: False, recover=partial(deliver, recover_only=True))

        self.assertEqual(list(pending.messages), [old_id])
        native.invoke.assert_called_once()
        self.assertEqual(native.invoke.call_args.args[1]['id'], self.id)
        self.connection.request.assert_awaited_once_with(self.message.reply, b'+ACK', timeout=3)
        self.assertEqual([(row['id'], row['ack_state']) for row in self.rows()], [(self.id, 'acked')])
        self.assertEqual(self.store.native_operation(old_id, old_thread), original_operation)
        self.assertEqual(dict(old_ledger.handoff(old_id, fingerprint)), original_handoff)

    async def test_codex_busy_admission_preserves_first_frame_and_settles_later_originals(self):
        pending = CodexPending()
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        blocked_id = str(uuid.uuid4())
        later = [str(uuid.uuid4()) for _ in range(3)]
        frames = {}
        for index, message_id in enumerate([blocked_id, *later], start=1):
            envelope = {'v': 1, 'id': message_id, 'from': 'bob', 'to': 'alice',
                        'body': 'Retained original', 'kind': 'message'}
            frames[message_id] = SimpleNamespace(
                subject=self.message.subject, reply=f'$JS.ACK.CSL_MSG.agent-alice.1.{index}.{index}.1234.0',
                data=encode(envelope).encode())
            self.assertFalse(await receive_one(self.client, self.ledger, frames[message_id], self.deliver,
                                               defer=pending.hold))

        blocked_fingerprint = delivery_fingerprint(json.loads(frames[blocked_id].data))
        handoff = dict(self.ledger.handoff(blocked_id, blocked_fingerprint, [blocked_id]))
        broker_token = str(uuid.uuid4())

        async def admission(subject, body, *, timeout):
            self.assertEqual((subject, body['action'], timeout), ('ctl.delivery_status', 'admit', 12))
            if body['ids'] == [blocked_id]:
                self.assertNotEqual(body['handoff'], broker_token)
                self.assertEqual(body['handoff'], handoff['token'])
                return {'expired': [], 'busy': [blocked_id]}
            return {'expired': [], 'busy': []}

        self.client.request = AsyncMock(side_effect=admission)
        self.client.receipt = AsyncMock()
        for _ in range(2):
            await pending.settle(self.client, self.ledger, self.deliver, None, lambda: None,
                                 (BridgeError,), lambda: False)
        self.assertEqual(list(pending.messages), [blocked_id])
        self.assertEqual(dict(self.ledger.handoff(blocked_id, blocked_fingerprint)), handoff)
        self.assertIsNone(self.store.native_operation(blocked_id, self.thread))
        self.assertEqual([call.args[0]['id'] for call in self.deliver.call_args_list], later)
        self.assertEqual([call.args for call in self.connection.request.await_args_list],
                         [(frames[message_id].reply, b'+ACK') for message_id in later])
        self.assertEqual([call.args for call in self.client.receipt.await_args_list],
                         [(message_id, state) for message_id in later for state in ('delivered', 'acked')])
        self.assertCountEqual([(row['id'], row['ack_state']) for row in self.rows()],
                              [(message_id, 'acked') for message_id in later])

    async def test_codex_persisted_release_only_continues_on_valid_competition(self):
        pending = CodexPending()
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        other_id = str(uuid.uuid4())
        other = SimpleNamespace(subject=self.message.subject,
                                reply='$JS.ACK.CSL_MSG.agent-alice.1.43.3.1234.0',
                                data=encode(dict(json.loads(self.message.data), id=other_id)).encode())
        for message in (self.message, other):
            await receive_one(self.client, self.ledger, message, self.deliver, defer=pending.hold)

        fingerprint = delivery_fingerprint(json.loads(self.message.data))
        self.ledger.handoff(self.id, fingerprint, [self.id])
        self.ledger.update_handoff(self.id, releasing=True)
        handoff = dict(self.ledger.handoff(self.id, fingerprint))
        self.store.close()
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        ledger = Ledger(reopened, 'vi', 'alice', self.thread)
        self.client.receipt = AsyncMock()
        settle = partial(pending.settle, self.client, ledger, self.deliver, None, lambda: None,
                         (BridgeError, OSError), lambda: False)
        release = {'ids': [self.id], 'action': 'release', 'handoff': handoff['token']}
        for result in (TimeoutError('lost release reply'), {'expired': []},
                       {'expired': [], 'busy': [other_id]},
                       {'expired': [], 'busy': [self.id, self.id]},
                       {'expired': [self.id], 'busy': [self.id]}):
            with self.subTest(result=result):
                self.client.request = AsyncMock(side_effect=[result])
                await settle()
                self.client.request.assert_awaited_once_with('ctl.delivery_status', release, timeout=12)
                self.assertEqual(list(pending.messages), [self.id, other_id])
                self.assertEqual(dict(ledger.handoff(self.id, fingerprint)), handoff)
                self.deliver.assert_not_called()
                self.client.receipt.assert_not_awaited()
                self.connection.request.assert_not_awaited()

        async def delivery_status(subject, body, *, timeout):
            self.assertEqual((subject, timeout), ('ctl.delivery_status', 12))
            if body['ids'] == [self.id]:
                self.assertEqual(body, release)
                return {'expired': [], 'busy': [self.id]}
            self.assertEqual((body['ids'], body['action']), ([other_id], 'admit'))
            return {'expired': [], 'busy': []}

        self.client.request = AsyncMock(side_effect=delivery_status)
        await settle()
        await settle()
        self.assertEqual(list(pending.messages), [self.id])
        self.assertEqual(dict(ledger.handoff(self.id, fingerprint)), handoff)
        self.assertIsNone(reopened.native_operation(self.id, self.thread))
        self.assertEqual([call.args[0]['id'] for call in self.deliver.call_args_list], [other_id])
        self.connection.request.assert_awaited_once_with(other.reply, b'+ACK', timeout=3)
        self.assertEqual([call.args for call in self.client.receipt.await_args_list],
                         [(other_id, 'delivered'), (other_id, 'acked')])
        self.assertEqual(reopened.rows('SELECT id,ack_state FROM nats_delivered'),
                         [{'id': other_id, 'ack_state': 'acked'}])

    async def test_codex_unconfirmed_admission_still_stops_pass(self):
        pending = CodexPending()
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        other_id = str(uuid.uuid4())
        other = SimpleNamespace(subject=self.message.subject,
                                reply='$JS.ACK.CSL_MSG.agent-alice.1.43.3.1234.0',
                                data=encode(dict(json.loads(self.message.data), id=other_id)).encode())
        for message in (self.message, other):
            await receive_one(self.client, self.ledger, message, self.deliver, defer=pending.hold)
        for result in (TimeoutError('lost reply'), {'expired': []}, {'expired': [], 'busy': [other_id]},
                       {'expired': [], 'busy': [self.id, self.id]}, {'expired': [self.id], 'busy': [self.id]}):
            with self.subTest(result=result):
                self.client.request = AsyncMock(side_effect=[result])
                await pending.settle(self.client, self.ledger, self.deliver, None, lambda: None,
                                     (BridgeError, OSError), lambda: False)
                self.assertEqual(list(pending.messages), [self.id, other_id])
                self.client.request.assert_awaited_once()
                self.deliver.assert_not_called()
                self.connection.request.assert_not_awaited()
                self.assertEqual(self.rows(), [])

    async def test_codex_never_sends_old_progress_to_a_recreated_consumer(self):
        pending = CodexPending()
        self.client.consumer_created = 'old-consumer'
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        await receive_one(self.client, self.ledger, self.message, self.deliver, defer=pending.hold)
        other = Client(SimpleNamespace(publish=AsyncMock()), 'vi', 'alice', broker='primary')
        other.consumer_created = 'new-consumer'
        pending.bind(other)
        self.assertEqual(pending.messages, {})
        other.connection.publish.assert_not_awaited()

    async def test_codex_expired_unloaded_delivery_acks_without_rendering(self):
        pending = CodexPending()
        self.connection.publish = AsyncMock()
        pending.bind(self.client)
        await receive_one(self.client, self.ledger, self.message, self.deliver, defer=pending.hold)
        self.client.request = AsyncMock(side_effect=[OSError('unavailable'), {'expired': [self.id]}])
        await pending.settle(self.client, self.ledger, self.deliver, None,
                             lambda: None, (OSError,), lambda: False)
        self.connection.request.assert_not_awaited()
        self.assertIn(self.id, pending.messages)
        await pending.settle(self.client, self.ledger, self.deliver, None,
                             lambda: 'agent_not_loaded', (OSError,), lambda: False)
        self.client.request.assert_awaited_with('ctl.delivery_status', {'ids': [self.id]}, timeout=2)
        self.connection.request.assert_awaited_once_with(self.message.reply, b'+ACK', timeout=3)
        self.deliver.assert_not_called()
        self.assertEqual(self.calls, [])
        self.assertEqual(pending.messages, {})

    async def test_codex_partial_digest_expires_by_exact_member_id(self):
        original = json.loads(self.message.data)
        expired_id, live_id = str(uuid.uuid4()), str(uuid.uuid4())
        expired, live = (dict(original, id=value, body=value) for value in (expired_id, live_id))
        digest = dict(original, kind='digest', body='', items=[expired, live], **{'from': 'csl-control'})
        self.message.data = encode(digest).encode()
        self.client.request = AsyncMock(return_value={'expired': [expired_id], 'busy': []})
        self.client.receipt = AsyncMock()
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver,
                                          check_expiry=True, woken_ids=lambda _: [expired_id, live_id, self.id]))
        self.client.request.assert_awaited_once_with('ctl.delivery_status', {
            'ids': [expired_id, live_id], 'action': 'admit', 'handoff': ANY,
        }, timeout=12)
        self.deliver.assert_called_once_with(dict(digest, items=[live]), delivery_fingerprint(digest))
        self.assertEqual(self.ledger.receipt_ids(self.id), [live_id, self.id])
        self.assertTrue(all(call.args[0] != expired_id for call in self.client.receipt.await_args_list))

    async def test_codex_saved_native_receipt_wins_over_expiry_before_ledger_commit(self):
        envelope = json.loads(self.message.data)
        message_id = self.id
        native, _ = self.dual_transport()
        self.id = message_id
        self.message.data = encode(envelope).encode()
        deliver = partial(deliver_codex, native, self.thread, config_path=self.config_path)
        fingerprint = delivery_fingerprint(envelope)
        self.ledger.handoff(message_id, fingerprint, [message_id])
        self.assertEqual(deliver(envelope, fingerprint), self.turn)
        self.assertEqual(self.rows(), [])
        self.client.request = AsyncMock(return_value={'expired': [message_id], 'busy': []})
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, deliver,
                                          check_expiry=True, native_ready=False,
                                          recover=partial(deliver, recover_only=True)))
        self.client.request.assert_not_awaited()
        native.invoke.assert_called_once()
        self.assertEqual(self.calls, ['delivered', 'broker ACK', 'acked'])
        self.assertIsNone(self.ledger.handoff(message_id, fingerprint))

    async def test_delayed_admission_gates_native_delivery_and_ack(self):
        requested = asyncio.Event()
        respond = asyncio.Event()

        async def delayed_reply(subject, payload, *, headers, timeout):
            self.assertEqual(subject, 'csl.vi.ctl.delivery_status.alice')
            self.assertEqual(json.loads(payload)['action'], 'admit')
            requested.set()
            if timeout < 4:
                raise TimeoutError('control was queued for four seconds')
            await respond.wait()
            return SimpleNamespace(data=b'{"expired":[],"busy":[]}')

        self.connection.request.side_effect = delayed_reply
        delivery = asyncio.create_task(receive_one(
            self.client, self.ledger, self.message, self.deliver, check_expiry=True,
        ))
        try:
            await asyncio.wait_for(requested.wait(), timeout=1)
            self.deliver.assert_not_called()
            self.message.ack_sync.assert_not_awaited()
        finally:
            respond.set()
        self.assertTrue(await delivery)
        self.deliver.assert_called_once()
        self.message.ack_sync.assert_awaited_once()

    async def test_admission_reuses_token_through_lost_replies_and_rotates_after_release(self):
        self.client.request = AsyncMock(side_effect=[
            TimeoutError('lost admission'), {'expired': [], 'busy': []}, TimeoutError('lost release'),
            {'expired': [], 'busy': []}, {'expired': [], 'busy': []},
        ])
        self.deliver.side_effect = [None, self.turn]
        original = self.ledger
        run = partial(receive_one, self.client, original, self.message, self.deliver,
                      check_expiry=True, uninvoked=lambda _: True, hold=AsyncMock())
        with self.assertRaises(TimeoutError):
            await run()
        self.deliver.assert_not_called()
        self.message.ack_sync.assert_not_awaited()
        with self.assertRaises(TimeoutError):
            await run()
        self.message.ack_sync.assert_not_awaited()
        with self.subTest('resume from durable release intent'):
            reopened = Store(self.home)
            self.addCleanup(reopened.close)
            self.assertFalse(await receive_one(
                self.client, Ledger(reopened, 'vi', 'alice', self.thread), self.message, self.deliver,
                check_expiry=True, uninvoked=lambda _: True, hold=AsyncMock(),
            ))
        self.assertTrue(await run())
        bodies = [args.args[1] for args in self.client.request.await_args_list]
        self.assertEqual([body['action'] for body in bodies],
                         ['admit', 'admit', 'release', 'release', 'admit'])
        self.assertEqual([call.kwargs['timeout'] for call in self.client.request.await_args_list], [12] * 5)
        self.assertEqual(len({body['handoff'] for body in bodies[:4]}), 1)
        self.assertNotEqual(bodies[0]['handoff'], bodies[-1]['handoff'])

    async def test_unsupported_control_cannot_confirm_release_of_an_existing_admission(self):
        self.client.request = AsyncMock(side_effect=[
            {'expired': [], 'busy': []}, ControlRejected('not_found', 'unknown control operation'),
            {'expired': [], 'busy': []},
        ])
        self.deliver.return_value = None
        run = partial(receive_one, self.client, self.ledger, self.message, self.deliver,
                      check_expiry=True, uninvoked=lambda _: True, hold=AsyncMock())
        with self.assertRaises(ControlRejected):
            await run()
        fingerprint = delivery_fingerprint(json.loads(self.message.data))
        handoff = self.ledger.handoff(self.id, fingerprint)
        self.assertTrue(handoff['releasing'])
        self.assertFalse(await run())
        self.assertEqual(self.client.request.await_args_list[-1], self.client.request.await_args_list[-2])
        self.assertIsNone(self.ledger.handoff(self.id, fingerprint))
        self.deliver.assert_called_once()

    async def test_claude_ignores_expired_digest_member_and_recovers_staged_member(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        deliver = partial(inbox.stage, config_path=self.config_path)
        pending = ClaudePending(inbox)
        env = json.loads(self.message.data)
        expired_id, staged_id = str(uuid.uuid4()), str(uuid.uuid4())
        expired = dict(env, id=expired_id, body='old body')
        staged = dict(env, id=staged_id, body='still staged')
        deliver(staged, delivery_fingerprint(staged))
        self.message.data = encode(dict(env, kind='digest', body='', items=[expired, staged],
                                        **{'from': 'csl-control'})).encode()
        self.message.in_progress = AsyncMock()
        self.client.receipt = AsyncMock()
        self.client.request = AsyncMock(return_value={'expired': [expired_id], 'busy': []})
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, deliver,
                                           check_expiry=True, unstaged=inbox.unstaged_ids,
                                           staged=True, hold=pending.hold))
        self.client.request.assert_awaited_once_with('ctl.delivery_status', {
            'ids': [expired_id], 'action': 'admit', 'handoff': ANY,
        }, timeout=12)
        output = Mock()
        inbox.surface(str, output, 10)
        self.assertIn('still staged', output.call_args.args[0])
        self.assertNotIn('old body', output.call_args.args[0])
        self.client.request.side_effect = OSError('unavailable after staging')
        await pending.settle(self.client, self.ledger, deliver, (OSError,))
        self.assertEqual(pending.messages, {})
        self.assertEqual(self.ledger.receipt_ids(self.id), [staged_id, self.id])
        self.assertEqual(self.client.request.await_count, 1)

    async def test_promoted_broker_can_reassign_session_without_rendering_again(self):
        envelope = dict(json.loads(self.message.data), session_id=str(uuid.uuid4()))
        self.message.data = encode(envelope).encode()
        await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.client.broker = 'secondary'
        self.message.data = encode(dict(envelope, session_id=str(uuid.uuid4()))).encode()
        await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_called_once()
        self.assertEqual(self.rows()[0]['ack_broker'], 'secondary')

    async def test_legacy_codex_digest_member_is_never_rendered_twice(self):
        await self.check_legacy_digest_replay('codex')

    async def test_legacy_claude_digest_member_is_never_rendered_twice(self):
        await self.check_legacy_digest_replay('claude')

    async def check_legacy_digest_replay(self, cli):
        native, _ = self.dual_transport()
        old = dict(json.loads(self.message.data), id=str(uuid.uuid4()), body='seen before upgrade')
        digest = dict(old, id=str(uuid.uuid4()), kind='digest', body='', items=[old],
                      **{'from': 'csl-control'})
        with self.store.transaction() as db:
            # The shipped ledger saved an outer hash, native receipt and member
            # IDs, with no separate historical member fingerprint.
            db.execute('''INSERT INTO nats_delivered
                (tenant,agent,id,thread,fingerprint,turn,ack_state,delivered_at)
                VALUES (?,?,?,?,?,?,'acked',1)''', ('vi', 'alice', digest['id'], self.thread,
                                                 raw_fingerprint(digest), self.turn))
            db.execute('INSERT INTO nats_digest_members VALUES (?,?,?,?)', ('vi', 'alice', digest['id'], old['id']))

        output = Mock()
        if cli == 'claude':
            inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
            with self.store.transaction() as db:
                db.execute("""INSERT INTO nats_claude_inbox
                    (tenant,agent,session,id,fingerprint,body,surfaced) VALUES (?,?,?,?,?,?,1)""",
                    ('vi', 'alice', self.thread, digest['id'], raw_fingerprint(digest),
                     encode(delivery_parts(digest, self.config_path))))
            deliver = partial(inbox.stage, config_path=self.config_path)
            payload = {'session_id': self.thread, 'hook_event_name': 'PostToolUse'}
            surface = partial(surface_nats, self.home, 'vi', 'alice', 'PostToolUse', payload, 10, output)
        else:
            self.store.reserve(NATIVE_PEER, {
                'version': 1, 'op': 'followup', 'id': digest['id'], 'source': digest['from'],
                'target': 'alice', 'text': '', 'nats_fingerprint': raw_fingerprint(digest),
                'digest_items': [old['id']],
            })
            self.store.operation(digest['id'], 'delivered', {'state': 'delivered',
                                 'request_id': digest['id'], 'thread_id': self.thread, 'turn_id': self.turn})
            deliver = partial(self.deliver_codex, native, self.thread)

        self.client.broker = 'secondary'
        self.client.receipt = AsyncMock()
        self.message.ack_sync.side_effect = None
        self.message.data = encode(dict(digest, created_at='2026-11-25T09:00:00Z')).encode()
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, deliver))
        self.message.data = encode(old).encode()
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, deliver))
        native.invoke.assert_not_called()

        fresh = dict(old, id=str(uuid.uuid4()), body='new after upgrade')
        regrouped = dict(digest, id=str(uuid.uuid4()), items=[old, fresh])
        self.message.data = encode(regrouped).encode()
        if cli == 'claude':
            self.assertFalse(await receive_one(self.client, self.ledger, self.message, deliver))
            surface()
            surface()
            output.assert_called_once()
            rendered = output.call_args.args[0]
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, deliver))
        if cli == 'codex':
            native.invoke.assert_called_once()
            rendered = native.invoke.call_args.kwargs['native_text']
        self.assertIn(fresh['body'], rendered)
        self.assertNotIn(old['body'], rendered)
        self.client.receipt.assert_any_await(old['id'], 'acked')
        self.client.receipt.assert_any_await(fresh['id'], 'acked')

    async def test_digest_keeps_member_order_and_recovers_every_receipt(self):
        items = [dict(json.loads(self.message.data), id=str(uuid.uuid4()), body=body)
                 for body in ('a' * 49000 + ' first end', 'b' * 49000 + ' second end')]
        self.message.data = json.dumps(dict(items[0], id=self.id, kind='digest', **{'from': 'csl-control'},
                                            body='', items=items)).encode()
        self.client.receipt = AsyncMock()
        self.message.ack_sync.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        text = '\n\n'.join(delivery_parts(self.deliver.call_args.args[0], self.config_path))
        self.assertLess(text.index(items[0]['body']), text.index(items[1]['body']))
        self.assertEqual({call.args for call in self.client.receipt.await_args_list},
                         {(entry['id'], 'delivered') for entry in items} | {(self.id, 'delivered')})
        self.client.receipt.reset_mock()
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        await recover_acks(self.client, Ledger(reopened, 'vi', 'alice', self.thread), (TimeoutError,))
        self.assertEqual({call.args for call in self.client.receipt.await_args_list},
                         {(entry['id'], 'acked') for entry in items} | {(self.id, 'acked')})
        self.deliver.assert_called_once()

    async def test_digest_with_duplicate_or_foreign_child_is_rejected_before_handoff(self):
        item = dict(json.loads(self.message.data), id=str(uuid.uuid4()), body='message')
        for items in ([item, item], [dict(item, to='charlie')]):
            self.message.data = json.dumps(dict(item, id=self.id, kind='digest', **{'from': 'csl-control'},
                                                body='', items=items)).encode()
            with self.assertRaises(BridgeError):
                await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_not_called()
        self.message.ack_sync.assert_not_awaited()

    async def test_claude_wake_is_batched_and_ack_waits_for_hook_output(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        deliver = partial(inbox.stage, config_path=self.config_path)
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, deliver,
                                            woken_ids=inbox.woken_ids, staged=True))
        self.assertEqual(self.calls, ['delivered'])
        self.message.ack_sync.assert_not_awaited()
        second = dict(json.loads(self.message.data), id=str(uuid.uuid4()), body='second body')
        inbox.stage(second, 'second-fingerprint', config_path=self.config_path)
        with (patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            wake.side_effect = OSError('closed socket')
            with self.assertRaises(OSError):
                inbox.wake_waiting('/fixture')
            wake.side_effect = None
            inbox.wake_waiting('/fixture')
            inbox.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)
            wake.assert_called_with(self.thread, '/fixture')
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, deliver,
                                            woken_ids=inbox.woken_ids, staged=True))
        self.assertEqual(self.calls, ['delivered', 'delivered', 'woken'])
        self.message.ack_sync.assert_not_awaited()
        self.assertEqual(self.rows(), [])

        event = 'PostToolUse'
        payload = {'session_id': self.thread, 'hook_event_name': event}
        output = Mock(side_effect=BrokenPipeError)
        with self.assertRaises(BrokenPipeError):
            surface_nats(self.home, 'vi', 'alice', event, payload, 10, output)
        self.assertEqual(self.rows(), [])
        output = Mock()
        surface_nats(self.home, 'other', 'alice', event, payload, 10, output)
        output.assert_not_called()
        with self.assertRaises(BridgeError):
            surface_nats(self.home, 'vi', 'alice', event, dict(payload, session_id=self.turn), 10, output)
        surface_nats(self.home, 'vi', 'alice', event, payload, 10, output)
        surface_nats(self.home, 'vi', 'alice', event, payload, 10, output)
        output.assert_called_once()
        body = json.loads(output.call_args.args[0])['hookSpecificOutput']['additionalContext']
        self.assertIn('x' * 49152 + '\nReply via NATS: csl reply ' + self.id, body)
        self.assertIn('\nsecond body\nReply via NATS: csl reply ', body)
        self.assertTrue(await receive_one(self.client, self.ledger, self.message,
                                           partial(inbox.stage, config_path=self.config_path),
                                           woken_ids=inbox.woken_ids))
        self.assertEqual(self.rows()[0]['turn'], self.thread)
        self.assertEqual(self.calls, ['delivered', 'delivered', 'woken',
                                      'delivered', 'woken', 'broker ACK', 'acked'])

    async def test_claude_long_tool_wait_extends_ack_without_consuming_deliveries(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        pending = ClaudePending(inbox)
        deliver = partial(inbox.stage, config_path=self.config_path)
        self.message.in_progress = AsyncMock()
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, deliver,
                                           woken_ids=inbox.woken_ids, staged=True, hold=pending.hold))
        await pending.settle(self.client, self.ledger, deliver, (OSError,))
        with patch('csl_nats.CLAUDE_PROGRESS_INTERVAL', .01):
            progress = asyncio.create_task(pending.refresh((OSError,)))
            try:
                await asyncio.sleep(.045)
                self.message.nak.assert_not_awaited()
                self.message.ack_sync.assert_not_awaited()
                self.assertGreaterEqual(self.message.in_progress.await_count, 3)
                self.assertEqual(self.calls, ['delivered'])
                event = 'PostToolUse'
                output = Mock()
                surface_nats(self.home, 'vi', 'alice', event,
                             {'session_id': self.thread, 'hook_event_name': event}, 10, output)
                output.assert_called_once()
                await pending.settle(self.client, self.ledger, deliver, (OSError,))
                self.assertEqual(pending.messages, {})
            finally:
                progress.cancel()
                await asyncio.gather(progress, return_exceptions=True)
        self.assertEqual(self.calls, ['delivered', 'delivered', 'broker ACK', 'acked'])
        self.message.ack_sync.assert_awaited_once()

    async def test_claude_releases_held_message_before_control_ack_recovers(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        pending = ClaudePending(inbox)
        deliver = partial(inbox.stage, config_path=self.config_path)
        self.message.in_progress = AsyncMock()
        self.client.receipt = AsyncMock(side_effect=['delivered', 'delivered', TimeoutError, 'acked'])
        await receive_one(self.client, self.ledger, self.message, deliver, staged=True,
                          woken_ids=inbox.woken_ids, hold=pending.hold)
        inbox.surface(str, Mock(), 10)
        await pending.settle(self.client, self.ledger, deliver, (TimeoutError,))
        self.assertEqual(pending.messages, {})
        self.assertEqual(self.rows()[0]['ack_state'], 'broker_acked')
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')
        self.message.ack_sync.assert_awaited_once()

    async def test_claude_progress_is_independent_of_slow_control_receipt(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        pending = ClaudePending(inbox)
        deliver = partial(inbox.stage, config_path=self.config_path)
        self.message.in_progress = AsyncMock()
        await receive_one(self.client, self.ledger, self.message, deliver, staged=True,
                          woken_ids=inbox.woken_ids, hold=pending.hold)
        with patch('csl_bridge_claude_notify.wake', return_value='1:100'):
            inbox.wake_waiting('/fixture')
        waiting = asyncio.Event()

        async def slow_receipt(*args):
            waiting.set()
            await asyncio.Event().wait()

        self.client.receipt = slow_receipt
        with patch('csl_nats.CLAUDE_PROGRESS_INTERVAL', .01):
            progress = asyncio.create_task(pending.refresh((OSError,)))
            settle = asyncio.create_task(pending.settle(self.client, self.ledger, deliver, (OSError,)))
            try:
                await asyncio.wait_for(waiting.wait(), timeout=1)
                await asyncio.sleep(.035)
                self.assertGreaterEqual(self.message.in_progress.await_count, 3)
                self.assertFalse(settle.done())
            finally:
                progress.cancel()
                settle.cancel()
                await asyncio.gather(progress, settle, return_exceptions=True)

    async def test_claude_hold_survives_initial_delivery_receipt_failure(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        pending = ClaudePending(inbox)
        deliver = partial(inbox.stage, config_path=self.config_path)
        self.message.in_progress = AsyncMock()
        self.client.receipt = AsyncMock(side_effect=[TimeoutError, 'delivered', 'woken'])
        await receive_one(self.client, self.ledger, self.message, deliver, staged=True,
                          woken_ids=inbox.woken_ids, hold=pending.hold)
        with patch('csl_bridge_claude_notify.wake', return_value='1:100'):
            inbox.wake_waiting('/fixture')
        await pending.settle(self.client, self.ledger, deliver, (TimeoutError,))
        self.assertIn(self.id, pending.messages)
        self.client.receipt.assert_awaited_once_with(self.id, 'delivered')
        self.message.in_progress.assert_awaited_once()
        await pending.settle(self.client, self.ledger, deliver, (TimeoutError,))
        self.assertEqual([call.args[1] for call in self.client.receipt.await_args_list],
                         ['delivered', 'delivered', 'woken'])
        self.message.nak.assert_not_awaited()
        self.message.ack_sync.assert_not_awaited()

    async def test_lost_ack_confirmation_recovers_without_second_handoff(self):
        self.message.ack_sync.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.assertEqual(self.rows()[0]['ack_state'], 'ack_intent')
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        await recover_acks(self.client, Ledger(reopened, 'vi', 'alice', self.thread), (TimeoutError,))
        self.connection.request.assert_awaited_once_with(self.message.reply, b'+ACK', timeout=1)
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')
        self.deliver.assert_called_once()

    async def test_raw_ack_waits_for_fresh_delivery_after_consumer_recreation(self):
        self.message.ack_sync.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.client.consumer_incarnation.side_effect = None
        self.client.consumer_incarnation.return_value = 'recreated-consumer'
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.assertEqual(self.client.consumer_created, 'recreated-consumer')
        self.connection.request.assert_not_awaited()
        self.message.reply = '$JS.ACK.CSL_MSG.agent-alice.1.42.1.1235.0'
        self.message.ack_sync.side_effect = None
        await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_called_once()
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')

    async def test_raw_ack_rechecks_incarnation_after_previous_control_receipt(self):
        other_id = str(uuid.uuid4())
        second_subject = '$JS.ACK.CSL_MSG.agent-alice.1.43.3.1235.0'
        for message_id, subject in ((self.id, self.message.reply), (other_id, second_subject)):
            self.ledger.delivered(message_id, 'fixture', self.turn)
            self.ledger.mark(message_id, 'ack_intent', self.client.broker, subject,
                             consumer=self.client.consumer_created)
        with self.store.transaction() as db:
            db.execute('UPDATE nats_delivered SET delivered_at=1 WHERE id=?', (self.id,))

        async def control_receipt(*_):
            self.client.consumer_incarnation.side_effect = None
            self.client.consumer_incarnation.return_value = 'replacement-after-first-ack'

        self.client.receipt = AsyncMock(side_effect=control_receipt)
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.connection.request.assert_awaited_once_with(self.message.reply, b'+ACK', timeout=1)
        self.client.receipt.assert_awaited_once_with(self.id, 'acked')
        self.assertEqual({row['id']: row['ack_state'] for row in self.rows()},
                         {self.id: 'acked', other_id: 'ack_intent'})

    async def test_enrollment_proof_gates_broker_ack_and_retries_without_second_handoff(self):
        envelope = dict(json.loads(self.message.data), kind='system', body='CSL onboarding delivery test.')
        self.message.data = encode(dict(envelope, **{'from': 'csl-control'})).encode()
        wrong_key = ControlRejected('forbidden', 'onboarding ACK requires proof from the installed credential')
        self.client.request = AsyncMock(side_effect=ControlRejected('not_found', 'unknown control operation'))
        self.client.receipt = AsyncMock(side_effect=['delivered', wrong_key, 'delivered', 'acked'])
        with self.assertRaises(ControlRejected):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.message.ack_sync.assert_not_awaited()
        self.assertEqual(self.rows()[0]['ack_state'], 'delivered')
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        ledger = Ledger(reopened, 'vi', 'alice', self.thread)
        self.assertTrue(await receive_one(self.client, ledger, self.message, self.deliver))
        self.client.receipt.assert_awaited_with(self.id, 'acked', enrollment_test=True)
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')
        self.deliver.assert_called_once()

    async def test_abandoned_witness_is_broker_acked_without_delivery_or_proof(self):
        envelope = dict(json.loads(self.message.data), kind='system', body='CSL onboarding delivery test.')
        self.message.data = encode(dict(envelope, **{'from': 'csl-control'})).encode()
        self.client.request = AsyncMock(return_value={'id': self.id, 'state': 'abandoned'})
        self.client.receipt = AsyncMock()
        self.message.ack_sync.side_effect = None
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver))
        self.client.request.assert_awaited_once_with('ctl.enrollment_witness', {'id': self.id}, timeout=10)
        self.deliver.assert_not_called()
        self.client.receipt.assert_not_awaited()
        self.message.ack_sync.assert_awaited_once()
        self.assertEqual(self.rows(), [])

    async def test_abandoned_held_claude_witness_is_released_without_a_ledger_row(self):
        envelope = dict(json.loads(self.message.data), kind='system', body='CSL onboarding delivery test.',
                        **{'from': 'csl-control'})
        self.message.data = encode(envelope).encode()
        self.message.in_progress = AsyncMock()
        self.message.ack_sync.side_effect = None
        self.client.request = AsyncMock(return_value={'id': self.id, 'state': 'abandoned'})
        self.client.receipt = AsyncMock()
        pending = ClaudePending(SimpleNamespace(surfaced=lambda _: True, woken_ids=lambda _: []))
        await pending.hold(self.message, envelope, [self.id])
        await pending.settle(self.client, self.ledger, self.deliver, (TimeoutError,))
        self.assertEqual(pending.messages, {})
        self.assertEqual(self.rows(), [])
        self.message.ack_sync.assert_awaited_once()
        self.deliver.assert_not_called()
        self.client.receipt.assert_not_awaited()

    async def test_abandoned_claude_witness_is_retired_from_the_reopened_mailbox_before_ack(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        envelope = dict(json.loads(self.message.data), kind='system', body='CSL onboarding delivery test.',
                        **{'from': 'csl-control'})
        self.message.data = encode(envelope).encode()
        self.message.in_progress = AsyncMock()
        pending = ClaudePending(inbox, retire=inbox.retire)
        self.client.request = AsyncMock(return_value={'id': self.id, 'state': 'active'})
        await receive_one(self.client, self.ledger, self.message,
                          partial(inbox.stage, config_path=self.config_path), staged=True, hold=pending.hold,
                          retire=inbox.retire)
        other = dict(envelope, id=str(uuid.uuid4()), kind='message', body='ordinary mail', **{'from': 'bob'})
        inbox.stage(other, delivery_fingerprint(other), config_path=self.config_path)
        reopened = Store(self.home)
        self.addCleanup(reopened.close)
        inbox = ClaudeInbox(reopened, 'vi', 'alice', self.thread)
        self.client.request.return_value = {'id': self.id, 'state': 'abandoned'}
        self.client.receipt = AsyncMock()
        emitted = []

        async def ack(**_):
            inbox.surface(lambda value: value, emitted.append, 10)
            self.assertEqual(len(emitted), 1)
            self.assertIn('ordinary mail', emitted[0])
            self.assertNotIn('CSL onboarding delivery test.', emitted[0])

        self.message.ack_sync.side_effect = ack
        await receive_one(self.client, self.ledger, self.message, self.deliver, staged=True, retire=inbox.retire)
        self.client.receipt.assert_not_awaited()
        self.assertEqual(inbox.store.rows('SELECT surfaced,body FROM nats_claude_inbox WHERE id=?', (self.id,)),
                         [{'surfaced': 0, 'body': ''}])

    async def test_uncertain_witness_status_leaves_the_envelope_unacknowledged(self):
        envelope = dict(json.loads(self.message.data), kind='system', body='CSL onboarding delivery test.')
        self.message.data = encode(dict(envelope, **{'from': 'csl-control'})).encode()
        self.client.request = AsyncMock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_not_called()
        self.message.ack_sync.assert_not_awaited()

    async def test_receipt_accepts_replied_redelivery(self):
        self.client.request = AsyncMock(return_value={'id': self.id, 'state': 'replied'})
        response = await Client.receipt(self.client, self.id, 'delivered')
        self.assertEqual(response, 'replied')

    async def test_failover_needs_a_fresh_broker_delivery_for_ack(self):
        self.message.ack_sync.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.client.broker = 'promoted'
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.connection.request.assert_not_awaited()
        self.message.reply = '$JS.ACK.CSL_MSG.agent-alice.1.99.3.1234.0'
        self.message.ack_sync.side_effect = None
        self.calls.clear()
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver))
        self.assertEqual(self.calls, ['delivered', 'acked'])
        self.assertEqual(self.rows()[0]['ack_broker'], 'promoted')
        self.deliver.assert_called_once()

    def test_unsurfaced_claude_batch_keeps_one_successful_wake_after_reopen(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        inbox.stage(json.loads(self.message.data), 'fingerprint', config_path=self.config_path)
        with (patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            inbox.wake_waiting('/fixture')
            reopened = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
            reopened.wake_waiting('/fixture')
            wake.assert_called_once()

    def test_lost_wake_retries_on_same_native_process_after_adapter_restart(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        envelope = dict(json.loads(self.message.data), body='Original mail')
        inbox.stage(envelope, 'initial', config_path=self.config_path)
        with (patch('csl_nats.claude_wake_clock') as clock,
              patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            clock.return_value = ('boot-1', 100)
            inbox.wake_waiting('/fixture')
            reopened = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
            extra = dict(envelope, id=str(uuid.uuid4()), body='Later mail')
            reopened.stage(extra, 'later', config_path=self.config_path)
            clock.return_value = ('boot-1', 159)
            reopened.wake_waiting('/fixture')
            wake.assert_called_once()
            for wall_time in (90, 99_999):
                with patch('csl_nats.time.time', return_value=wall_time):
                    reopened.wake_waiting('/fixture')
            wake.assert_called_once()
            clock.return_value = ('boot-1', 160)
            reopened.wake_waiting('/fixture')
            reopened.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)

            outputs = []
            for event, payload in (
                ('UserPromptSubmit', {'prompt': 'CSL: new messages'}),
                ('Stop', {}),
            ):
                surface_nats(self.home, 'vi', 'alice', event,
                             {'session_id': self.thread, 'hook_event_name': event, **payload}, 10, outputs.append)
            self.assertEqual(len(outputs), 1)
            self.assertIn('Original mail', outputs[0])
            self.assertIn('Later mail', outputs[0])
            clock.return_value = ('boot-1', 220)
            reopened.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)

    def test_pre_timeout_pending_wake_migrates_and_expires(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
            db.execute('''CREATE TABLE nats_claude_turns (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
                running INTEGER NOT NULL DEFAULT 0, wake_pending INTEGER NOT NULL DEFAULT 0,
                wake_incarnation TEXT, PRIMARY KEY (tenant,agent,session))''')
            db.execute('INSERT INTO nats_claude_turns VALUES (?,?,?,?,?,?)',
                       ('vi', 'alice', self.thread, 0, 1, '1:100'))
        with (patch('csl_nats.claude_wake_clock') as clock,
              patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            clock.return_value = ('boot-1', 100)
            inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
            inbox.stage(json.loads(self.message.data), 'fixture', config_path=self.config_path)
            clock.return_value = ('boot-1', 159)
            inbox.wake_waiting('/fixture')
            wake.assert_not_called()
            clock.return_value = ('boot-1', 160)
            with patch('csl_bridge_claude_notify.wake', side_effect=OSError):
                with self.assertRaises(OSError):
                    inbox.wake_waiting('/fixture')
            inbox.wake_waiting('/fixture')
            wake.assert_called_once()

    def test_reboot_does_not_keep_cooldown_for_reused_native_process_id(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        inbox.stage(json.loads(self.message.data), 'fixture', config_path=self.config_path)
        with (patch('csl_nats.claude_wake_clock') as clock,
              patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            clock.return_value = ('old-boot', 100)
            inbox.wake_waiting('/fixture')
            clock.return_value = ('new-boot', 101)
            inbox.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)

    def test_new_native_incarnation_replaces_unconsumed_wake(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        envelope = dict(json.loads(self.message.data), body='Before restart')
        inbox.stage(envelope, 'old', config_path=self.config_path)
        output = Mock()
        with (patch('csl_bridge_claude_notify.wake', side_effect=['1:100', '2:200']) as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='2:200')):
            inbox.wake_waiting('/fixture')
            event = 'SessionStart'
            surface_nats(self.home, 'vi', 'alice', event,
                         {'session_id': self.thread, 'hook_event_name': event, 'source': 'resume'}, 10, output)
            self.assertIn('Before restart', output.call_args.args[0])
            new = dict(envelope, id=str(uuid.uuid4()), body='After restart')
            inbox.stage(new, 'new', config_path=self.config_path)
            inbox.wake_waiting('/fixture')
            inbox.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)

    def test_legacy_unbound_wake_retires_after_its_mail_drains(self):
        envelope = dict(json.loads(self.message.data), body='Legacy mail')
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
            db.execute('''CREATE TABLE nats_claude_inbox (
                seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, agent TEXT NOT NULL, session TEXT NOT NULL,
                id TEXT NOT NULL, fingerprint TEXT NOT NULL, body TEXT NOT NULL,
                woke INTEGER NOT NULL DEFAULT 0, surfaced INTEGER NOT NULL DEFAULT 0,
                UNIQUE (tenant, agent, id))''')
            db.execute('''INSERT INTO nats_claude_inbox(tenant,agent,session,id,fingerprint,body,woke)
                VALUES (?,?,?,?,?,?,100)''',
                       ('vi', 'alice', self.thread, self.id, delivery_fingerprint(envelope), encode(['Legacy mail'])))
        output = Mock()
        for event in ('UserPromptSubmit', 'Stop'):
            surface_nats(self.home, 'vi', 'alice', event,
                         {'session_id': self.thread, 'hook_event_name': event}, 10, output)
        output.assert_called_once_with('Legacy mail')
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        inbox.stage(dict(envelope, id=str(uuid.uuid4())), 'new', config_path=self.config_path)
        with patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake:
            inbox.wake_waiting('/fixture')
        wake.assert_called_once_with(self.thread, '/fixture')

    def test_claude_prompt_surfaces_pending_mail_and_identifies_stale_wakes(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        envelope = dict(json.loads(self.message.data), body='Idle message')
        outputs = []

        def hook(event, **fields):
            payload = {'session_id': self.thread, 'hook_event_name': event, **fields}
            surface_nats(self.home, 'vi', 'alice', event, payload, 10, outputs.append)

        prompt = 'Another Claude session sent a message:\nCSL: new messages\n\nNative peer context'
        with (patch('csl_bridge_claude_notify.wake', return_value='1:100') as wake,
              patch('csl_bridge_claude_notify.wake_incarnation', return_value='1:100')):
            inbox.wake_waiting('/fixture')
            wake.assert_not_called()
            inbox.stage(envelope, 'idle', config_path=self.config_path)
            inbox.wake_waiting('/fixture')
            hook('UserPromptSubmit', prompt=prompt)
            self.assertEqual(len(outputs), 1)
            self.assertIn('Idle message', outputs.pop())

            busy = dict(envelope, id=str(uuid.uuid4()), body='Busy message')
            inbox.stage(busy, 'busy', config_path=self.config_path)
            inbox.wake_waiting('/fixture')
            hook('PostToolUse')
            self.assertEqual(len(outputs), 1)
            self.assertIn('Busy message', outputs.pop())
            inbox.wake_waiting('/fixture')
            wake.assert_called_once()

            stopping = dict(envelope, id=str(uuid.uuid4()), body='Stop message')
            inbox.stage(stopping, 'stop', config_path=self.config_path)
            hook('Stop')
            self.assertIn('Stop message', json.loads(outputs.pop())['reason'])
            wake.assert_called_once()
            hook('Stop', stop_hook_active=True)

            queued = dict(envelope, id=str(uuid.uuid4()), body='Queued wake')
            inbox.stage(queued, 'queued', config_path=self.config_path)
            inbox.wake_waiting('/fixture')
            self.assertEqual(wake.call_count, 2)
            hook('PostToolUse')
            self.assertIn('Queued wake', outputs.pop())
            hook('UserPromptSubmit', prompt=prompt)
            self.assertEqual(outputs.pop(), 'CSL: messages already shown above')
            hook('UserPromptSubmit', prompt=prompt)
            self.assertEqual(outputs, [])

        hook('UserPromptSubmit', prompt='Ordinary prompt')
        self.assertEqual(outputs, [])

    async def test_codex_steers_busy_turn_and_reports_woken_only_on_start(self):
        with self.store.transaction() as db:
            db.executemany('INSERT INTO config VALUES(?,?)', [
                ('identity', encode('alice')), ('runtime_socket', encode(str(self.home / 'fixture.sock'))),
            ])
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        connector = Connector(self.home, runtime_factory=Mock())
        self.addCleanup(connector.close)
        runtime = Mock()
        connector.runtime = runtime
        runtime.call.side_effect = [{'turn': {'id': self.turn}}, {'turnId': self.turn}]
        connector.ready = Mock(return_value=runtime)
        connector.current = Mock(side_effect=[{'status': 'idle'}, {'status': 'active', 'turn_id': self.turn}])
        deliver = partial(self.deliver_codex, connector, self.thread, tenant='vi')
        woken = partial(codex_woken_ids, self.store, self.thread)
        first_id = self.id
        self.message.data = encode(dict(json.loads(self.message.data), message_kind='task')).encode()
        await receive_one(self.client, self.ledger, self.message, deliver, woken_ids=woken)
        self.message.ack_sync.side_effect = None
        await receive_one(self.client, self.ledger, self.message, deliver, woken_ids=woken)
        self.assertEqual(self.calls, ['delivered', 'woken', 'broker ACK', 'acked'])
        from csl_nats_turns import CausalStart
        self.assertEqual(connector.nats_causal_turns['alice', self.thread],
                         CausalStart('vi', runtime, self.turn, first_id, first_id))
        self.id = str(uuid.uuid4())
        self.message.data = encode(dict(json.loads(self.message.data), id=self.id, body='Second message')).encode()
        self.message.ack_sync.side_effect = None
        await receive_one(self.client, self.ledger, self.message, deliver, woken_ids=woken)
        self.assertEqual(self.calls[-2:], ['delivered', 'acked'])
        self.assertEqual([call.args[0] for call in runtime.call.call_args_list], ['turn/start', 'turn/steer'])
        self.assertNotIn(('alice', self.thread), connector.nats_causal_turns)
        for call in runtime.call.call_args_list:
            self.assertTrue(call.args[1]['input'][0]['text'].strip())

    def test_claude_digest_bounds_rendered_json_and_preserves_whole_members(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        template = json.loads(self.message.data)
        items = [dict(template, id=str(uuid.uuid4()), body=('CSL from example\n' * 2740) + f'end {i}') for i in range(10)]
        digest = dict(template, kind='digest', body='', items=items, **{'from': 'csl-control'})
        self.assertLess(len(encode(digest).encode()), MAX_DIGEST)
        self.assertIsNone(inbox.stage(digest, 'digest', config_path=self.config_path))
        outputs = []
        event = 'PostToolUse'
        payload = {'session_id': self.thread, 'hook_event_name': event}
        surface_nats(self.home, 'vi', 'alice', event, payload, 10, outputs.append)
        self.assertIsNone(inbox.stage(digest, 'digest', config_path=self.config_path))
        surface_nats(self.home, 'vi', 'alice', event, payload, 10, outputs.append)
        self.assertEqual(inbox.stage(digest, 'digest', config_path=self.config_path), self.thread)
        surface_nats(self.home, 'vi', 'alice', event, payload, 10, outputs.append)
        self.assertEqual(len(outputs), 2)
        self.assertTrue(all(len(text.encode('utf-8')) + 1 <= MAX_DIGEST for text in outputs))
        full = '\n'.join(json.loads(text)['hookSpecificOutput']['additionalContext'] for text in outputs)
        positions = []
        for item in items:
            rendered_body = neutralize_headers(item['body'])
            self.assertEqual(full.count(rendered_body), 1)
            self.assertIn('csl reply ' + item['id'], full)
            positions.append(full.index(rendered_body))
        self.assertEqual(positions, sorted(positions))

    def test_claude_digest_footer_sends_nats_only_reply_from_the_cli(self):
        with self.store.transaction() as db:
            db.execute('INSERT INTO agents VALUES (?,?)', ('alice', self.thread))
        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)
        parent = dict(json.loads(self.message.data), body='NATS-only message')
        ci = dict(parent, id=str(uuid.uuid4()), kind='ci', body='CI completion', **{'from': 'ci-notices'})
        reminder = dict(parent, id=str(uuid.uuid4()), kind='reminder', body='Control reminder',
                        **{'from': 'csl-control'})
        digest = dict(parent, id=str(uuid.uuid4()), kind='digest', body='', items=[ci, reminder, parent],
                      **{'from': 'csl-control'})
        inbox.stage(digest, 'digest', config_path=self.config_path)
        outputs = []
        event = 'PostToolUse'
        surface_nats(self.home, 'vi', 'alice', event, {'session_id': self.thread, 'hook_event_name': event},
                     10, outputs.append)
        text = json.loads(outputs[0])['hookSpecificOutput']['additionalContext']
        self.assertIn(ci['body'], text)
        self.assertIn(reminder['body'], text)
        self.assertEqual(text.count('Reply via NATS:'), 1)
        footer = text.split('Reply via NATS: ', 1)[1]
        _, *args = shlex.split(footer)
        self.assertEqual(args[-1], '...')
        args[-1] = 'Reply without a Hub row'
        creds = self.home / 'fixture.creds'
        creds.touch(mode=0o600)
        self.config_path.touch(mode=0o600)
        self.config_path.write_text(encode({
            'tenant': 'vi', 'servers': ['tls://fixture.invalid:4222'], 'cafile': None,
            'connector_home': str(self.home),
            'agents': {'alice': {'cli': 'claude', 'session': self.thread, 'credentials': str(creds),
                                 'mailbox_home': str(self.home), 'claude_config': str(self.home)}},
        }))
        asyncio_log = logging.getLogger('asyncio')
        eof_warning = 'returning true from eof_received() has no effect when using ssl'

        async def close():
            asyncio_log.warning(eof_warning)
            asyncio_log.warning('another asyncio warning')

        self.connection.close = AsyncMock(side_effect=close)

        pending = str(uuid.uuid4())

        async def response(subject, payload, **_):
            data = json.loads(payload)
            if subject == 'csl.vi.ctl.unread.alice':
                self.assertEqual(data, {'with': 'bob'})
                return SimpleNamespace(data=encode({'ids': [pending], 'count': 1}).encode())
            self.assertIn(f'you have 1 unread message(s) from bob ({pending})', sys.stderr.getvalue())
            result = {'id': data['id'], 'state': 'queued'} if subject == 'csl.vi.send.alice' else {}
            return SimpleNamespace(data=encode(result).encode())

        self.connection.request.side_effect = response
        with (self.assertLogs(asyncio_log, level='WARNING') as logs,
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
              patch('csl_agents.call', side_effect=AssertionError('unexpected Hub request')) as hub,
              patch('sys.stdout', new_callable=io.StringIO), patch('sys.stderr', new_callable=io.StringIO)):
            self.assertEqual(main(args), 0)
        self.assertEqual([record.getMessage() for record in logs.records], ['another asyncio warning'])
        with self.assertLogs(asyncio_log, level='WARNING') as logs:
            asyncio_log.warning(eof_warning)
        self.assertEqual([record.getMessage() for record in logs.records], [eof_warning])
        hub.assert_not_called()
        (subject, payload), kwargs = self.connection.request.await_args
        self.assertEqual(subject, 'csl.vi.send.alice')
        reply = json.loads(payload)
        self.assertEqual((reply['kind'], reply['from'], reply['to'], reply['reply_to'], reply['body']),
                         ('reply', 'alice', 'bob', parent['id'], 'Reply without a Hub row'))
        self.assertNotEqual(reply['id'], parent['id'])
        self.assertEqual(kwargs['headers'], {'Nats-Msg-Id': reply['id']})

    def test_send_posts_when_unread_hint_cannot_be_written(self):
        class ClosedHint(io.StringIO):
            def write(self, text):
                if text.startswith('you have '):
                    raise BrokenPipeError
                return super().write(text)

        pending = str(uuid.uuid4())
        sent_id = str(uuid.uuid4())
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}
        client = SimpleNamespace(
            request=AsyncMock(return_value={'ids': [pending], 'count': 1}),
            connection=SimpleNamespace(close=AsyncMock()),
        )
        with (patch('csl_nats.config', return_value=settings),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=client)),
              patch('csl_nats.post_saved', new=AsyncMock(return_value={'id': sent_id, 'state': 'queued'})) as post,
              patch('sys.stderr', ClosedHint()), patch('sys.stdout', new_callable=io.StringIO) as stdout):
            self.assertEqual(main(['send', '--from', 'alice', '--to', 'bob', '--text', 'proof',
                                   '--nats-config', str(self.config_path), '--id', sent_id]), 0)
        client.request.assert_awaited_once_with('ctl.unread', {'with': 'bob'}, timeout=1)
        post.assert_awaited_once()
        self.assertEqual(post.await_args.args[4]['id'], sent_id)
        self.assertEqual(json.loads(stdout.getvalue()), {'id': sent_id, 'state': 'queued'})

    async def test_unread_passes_caller_deadline_to_control(self):
        headers = {'Trace-ID': 'fixture'}
        self.connection.request.return_value = SimpleNamespace(data=b'{"ids":[],"count":0}')
        with patch('csl_nats.time.time', return_value=100.25):
            result = await self.client.request('ctl.unread', {'with': 'bob'}, headers=headers, timeout=1)
        self.assertEqual(result, {'ids': [], 'count': 0})
        self.assertEqual(headers, {'Trace-ID': 'fixture'})
        self.assertEqual(self.connection.request.await_args.kwargs['headers'],
                         {'Trace-ID': 'fixture', 'CSL-Deadline': '101250'})

    async def test_unread_is_quiet_for_empty_invalid_and_unavailable_results(self):
        cases = ({'ids': [], 'count': 0}, {'ids': ['bad ID'], 'count': 1}, TimeoutError())
        for result in cases:
            with self.subTest(result=result), patch('sys.stderr', new_callable=io.StringIO) as stderr:
                client = SimpleNamespace(request=AsyncMock(side_effect=[result]))
                await print_unread(client, 'bob')
                client.request.assert_awaited_once_with('ctl.unread', {'with': 'bob'}, timeout=1)
                self.assertEqual(stderr.getvalue(), '')

    def test_tls_close_preserves_cli_send_outcome_and_outbox(self):
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}
        for operation, confirmed in (('send', True), ('reply', True), ('send', False)):
            with self.subTest(operation=operation, confirmed=confirmed):
                message_id = str(uuid.uuid4())
                receipt = {'id': message_id, 'state': 'queued'}
                self.client.send = AsyncMock(return_value=receipt, side_effect=None if confirmed else TimeoutError)
                self.client.request = AsyncMock(return_value={'ids': [], 'count': 0})
                self.connection.close = AsyncMock(side_effect=ssl.SSLError('APPLICATION_DATA_AFTER_CLOSE_NOTIFY'))
                args = [operation, '--from', 'alice', '--to', 'bob', '--text', 'proof',
                        '--nats-config', str(self.config_path), '--id', message_id]
                if operation == 'reply':
                    args.insert(1, self.id)
                with (patch('csl_nats.config', return_value=settings),
                      patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
                      patch('sys.stdout', new_callable=io.StringIO) as stdout,
                      patch('sys.stderr', new_callable=io.StringIO) as stderr):
                    if confirmed:
                        self.assertEqual(main(args), 0)
                    else:
                        with self.assertRaisesRegex(SystemExit, r'unconfirmed \(TimeoutError\)'):
                            main(args)
                row, = self.store.rows('SELECT state,broker FROM nats_outbox WHERE id=?', (message_id,))
                self.client.send.assert_awaited_once()
                self.connection.close.assert_awaited_once()
                self.assertNotIn('SSLError', stderr.getvalue())
                if confirmed:
                    self.assertEqual(json.loads(stdout.getvalue()), receipt)
                    self.assertEqual(row, {'state': 'queued', 'broker': 'primary'})
                else:
                    self.assertEqual(stdout.getvalue(), '')
                    self.assertEqual(row, {'state': None, 'broker': None})

    def test_held_pair_is_a_confirmed_send_receipt_and_saved_for_replay(self):
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}
        receipt = {'id': self.id, 'state': 'pending_pair'}
        self.client.send = AsyncMock(return_value=receipt)
        self.client.request = AsyncMock(return_value={'ids': [], 'count': 0})
        self.connection.close = AsyncMock()
        with (patch('csl_nats.config', return_value=settings),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
              patch('sys.stdout', new_callable=io.StringIO) as stdout,
              patch('sys.stderr', new_callable=io.StringIO) as stderr):
            self.assertEqual(main(['send', '--from', 'alice', '--to', 'bob', '--text', 'proof',
                                   '--nats-config', str(self.config_path), '--id', self.id]), 0)
        self.assertIn('held: pair alice -> bob awaiting approval', stderr.getvalue().splitlines())
        self.assertEqual(json.loads(stdout.getvalue()), receipt)
        self.assertEqual(self.store.rows('SELECT state,broker FROM nats_outbox WHERE id=?', (self.id,)),
                         [{'state': 'pending_pair', 'broker': 'primary'}])

    def test_send_now_duplicate_and_again_through_cli(self):
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}

        async def confirm(envelope, **kwargs):
            self.assertEqual(envelope['urgency'], 'now')
            self.assertNotIn('reason', envelope)
            return {'id': envelope['id'], 'state': 'queued', 'kind': 'dialog'}

        self.client.send = AsyncMock(side_effect=confirm)
        self.client.request = AsyncMock(return_value={'ids': [], 'count': 0})
        self.connection.close = AsyncMock()
        argv = ['send', '--from', 'alice', '--to', 'bob', '--text', 'same body',
                '--nats-config', str(self.config_path), '--now']
        with (patch('csl_nats.config', return_value=settings),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
              patch('sys.stdout', new_callable=io.StringIO) as stdout,
              patch('sys.stderr', new_callable=io.StringIO) as stderr):
            self.assertEqual(main(argv), 0)
            receipt = json.loads(stdout.getvalue())
            self.assertEqual(receipt['urgency'], 'now')
            self.assertEqual(receipt['kind'], 'dialog')
            stderr.seek(0)
            stderr.truncate()
            with self.assertRaisesRegex(SystemExit, f"--again.*--id {receipt['id']}"):
                main(argv)
            self.assertNotIn('message_id=', stderr.getvalue())
            self.client.send.assert_awaited_once()
            self.assertEqual(main([*argv, '--again']), 0)
            self.assertEqual(main([*argv[:-1], '--dialog', '--id', receipt['id']]), 0)
        self.assertEqual(self.client.send.await_count, 3)
        self.assertEqual(len(self.store.rows('SELECT id FROM nats_outbox')), 2)

    def test_reply_purpose_and_agreement_through_cli(self):
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}
        self.client.message_kinds = True
        self.client.request = AsyncMock(return_value={'ids': [], 'count': 0})
        self.connection.close = AsyncMock()
        argv = ['reply', self.id, '--from', 'alice', '--to', 'bob', '--text', 'proof',
                '--nats-config', str(self.config_path)]
        cases = [
            ([], 'normal', None, None, 'dialog'),
            (['--agreed', '  Keep the second option.  '], 'normal', None, 'Keep the second option.', 'dialog'),
            (['--task'], 'normal', 'task', None, 'task'),
            (['--urgent', '--reason', 'blocked'], 'urgent', None, None, 'task'),
        ]
        with (patch('csl_nats.config', return_value=settings),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
              patch('sys.stderr', new_callable=io.StringIO)):
            for options, urgency, explicit, agreed, effective in cases:
                with self.subTest(options=options), patch('sys.stdout', new_callable=io.StringIO) as stdout:
                    mid = str(uuid.uuid4())
                    self.client.send = AsyncMock(return_value={'id': mid, 'state': 'queued', 'kind': effective})
                    self.assertEqual(main([*argv, '--id', mid, *options]), 0)
                    envelope, = self.client.send.await_args.args
                    self.assertEqual(envelope['kind'], 'reply')
                    self.assertEqual(envelope['reply_to'], self.id)
                    self.assertEqual(envelope['urgency'], urgency)
                    self.assertEqual(envelope.get('message_kind'), explicit)
                    self.assertEqual(envelope.get('agreed'), agreed)
                    self.assertEqual(json.loads(stdout.getvalue())['kind'], effective)
            self.client.send.reset_mock()
            for options in (['--agreed', 'one\ntwo'], ['--agreed', 'é' * 257],
                            ['--agreed', ''], ['--task', '--agreed', 'Task decision']):
                with self.subTest(options=options), self.assertRaisesRegex(SystemExit, '--agreed requires'):
                    main([*argv, *options])
            self.client.message_kinds = False
            mid = str(uuid.uuid4())
            with self.assertRaisesRegex(SystemExit, 'require NATS control'):
                main([*argv, '--id', mid, '--task'])
            self.assertEqual(self.store.rows('SELECT id FROM nats_outbox WHERE id=?', (mid,)), [])
            self.client.send.assert_not_awaited()

    def test_invalid_urgent_reason_fails_before_resolving_reply_or_sending(self):
        argv = ['reply', self.id[:8], '--nats-config', str(self.config_path), '--from', 'alice',
                '--urgent', '--reason', 'other', '--text', 'Fix the queue', '--note', 'The test failed.']
        with (patch('csl_agents.nats_source') as source,
              patch.object(Client, 'connect_active', new=AsyncMock()) as connect):
            with self.assertRaisesRegex(SystemExit, 'Allowed values: blocked, approval, security, failure') as error:
                main(argv)
        source.assert_not_called()
        connect.assert_not_awaited()
        self.assertIn('): csl reply ' + self.id[:8], str(error.exception))
        self.assertIn('--text=Fix the queue', str(error.exception))
        self.assertIn('--note=The test failed.', str(error.exception))
        self.assertIn('CSL_URGENT_REASON', str(error.exception))

    def test_urgent_note_uses_existing_recipient_rendering_and_retry_wire(self):
        settings = {'tenant': 'vi', 'connector_home': self.home, 'agents': {'alice': {'session': self.thread}}}
        self.client.send = AsyncMock(return_value={'id': self.id, 'state': 'queued', 'kind': 'urgent'})
        self.client.request = AsyncMock(return_value={'ids': [], 'count': 0})
        self.connection.close = AsyncMock()
        argv = ['send', '--from', 'alice', '--to', 'bob', '--nats-config', str(self.config_path),
                '--id', self.id, '--urgent', '--text', 'Review the pending change.', '--note', 'Approval is needed.']
        with (patch('csl_nats.config', return_value=settings),
              patch.object(Client, 'connect_active', new=AsyncMock(return_value=self.client)),
              patch('sys.stdout', new_callable=io.StringIO), patch('sys.stderr', new_callable=io.StringIO)):
            self.assertEqual(main([*argv, '--reason', 'approval']), 0)
            self.assertEqual(main([*argv, '--reason', 'needs_approval']), 0)
        first, second = [call.args[0] for call in self.client.send.await_args_list]
        self.assertEqual(first, second)
        self.assertEqual(first['reason'], 'needs_approval')
        from csl_nats import message_text
        self.assertIn('Note: Approval is needed.\n\nReview the pending change.', message_text(first, self.config_path))

    async def test_replied_replay_preserves_sender_times_and_settles_outbox(self):
        envelope = {'id': self.id, 'from': 'alice', 'to': 'bob', 'created_at': '2026-01-01T00:00:00Z',
                    'client_version': '0.5.5'}
        remember_send(self.store, 'vi', envelope, self.thread)
        result = {'id': self.id, 'state': 'replied', 'times': {'replied': '2026-01-01T00:00:01Z'}}
        self.client.send = AsyncMock(return_value=result)
        self.assertEqual(await post_saved(self.client, self.store, self.ledger.key, self.thread,
                                         envelope, replay=True), result)
        self.assertEqual(self.store.rows('SELECT state,broker FROM nats_outbox'),
                         [{'state': 'replied', 'broker': 'primary'}])

    async def test_failed_control_receipt_retries_without_second_handoff(self):
        self.client.receipt = AsyncMock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.assertEqual(self.rows()[0]['ack_state'], 'delivered')
        self.message.ack_sync.assert_not_awaited()
        self.client.receipt.side_effect = None
        await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_called_once()

    async def test_wrong_lane_and_same_id_different_body_are_never_acked(self):
        valid = self.message.reply
        self.message.reply = '$JS.ACK.CSL_MSG.agent-charlie.1.42.2.1234.0'
        with self.assertRaises(BridgeError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.deliver.assert_not_called()
        self.message.reply = valid
        await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.message.data = self.message.data.replace(b'xxx', b'abc', 1)
        with self.assertRaises(BridgeError):
            await receive_one(self.client, self.ledger, self.message, self.deliver)
        self.message.ack_sync.assert_awaited_once()

    async def test_send_subject_and_message_id(self):
        self.connection.request.return_value = SimpleNamespace(
            data=json.dumps({'id': self.id, 'state': 'queued'}).encode())
        await self.client.send({'id': self.id})
        args, kwargs = self.connection.request.await_args
        self.assertEqual(args[0], 'csl.vi.send.alice')
        self.assertEqual(kwargs['headers'], {'Nats-Msg-Id': self.id})

    def test_native_operation_fingerprint_and_complete_body(self):
        with self.store.transaction() as db:
            db.execute("INSERT INTO agents VALUES ('alice', ?)", (self.thread,))

        def invoke(_peer, request, *, native_text):
            body, footer = native_text.rsplit('\n', 1)
            self.assertTrue(body.endswith('\nend'))
            self.assertGreater(len(body), 12000)
            label, command = footer.split(': ', 1)
            self.assertEqual(label, 'Reply via NATS')
            executable, *args = shlex.split(command)
            self.assertEqual(executable, 'csl')
            reply = build_parser().parse_args(args)
            self.assertEqual((reply.source, reply.to, reply.nats_config), ('alice', 'bob', self.config_path))
            self.assertEqual(args[:2], ['reply', self.id])
            result = {'state': 'delivered', 'request_id': request['id'],
                      'thread_id': self.thread, 'turn_id': self.turn}
            self.store.operation(request['id'], 'delivered', result)
            return result

        native = SimpleNamespace(
            stop=Event(), client_only=False, agents={'alice': self.thread},
            locks={'alice': RLock()}, store=self.store, invoke=Mock(side_effect=invoke))
        env = {'id': self.id, 'from': 'bob', 'to': 'alice', 'body': ('\t' * 48000) + '\nend'}
        self.assertEqual(self.deliver_codex(native, self.thread, env, 'hash'), self.turn)
        self.assertEqual(self.deliver_codex(native, self.thread, env, 'hash'), self.turn)
        native.invoke.assert_called_once()
        with self.assertRaises(BridgeError):
            self.deliver_codex(native, self.thread, env, 'different')

    def test_immediate_service_and_self_messages_omit_reply_footer(self):
        envelope = json.loads(self.message.data)
        for sender in ('ci-notices', 'csl-control', 'alice'):
            with self.subTest(sender=sender):
                [text] = delivery_parts(dict(envelope, body='Notice', **{'from': sender}), self.config_path)
                self.assertTrue(text.endswith('\nNotice'))
                self.assertNotIn('Reply via NATS:', text)

    def dual_transport(self):
        with self.store.transaction() as db:
            db.execute("INSERT INTO agents VALUES ('alice', ?)", (self.thread,))
        notice = notice_request({'repository': 'example/project', 'source': 'ci-notices'}, {
            'action': 'notice', 'repository': 'example/project', 'number': 100,
            'branch': 'codex/alice/test', 'workflow': 'Tests', 'run_id': 10,
            'attempt': 1, 'sha': 'a' * 40, 'results': {'completion': 'success'},
        })
        self.id = notice['id']
        packet = {
            'id': self.id, 'text': notice['text'], 'in_reply_to': None,
            'source': {'name': notice['source'], 'session': str(uuid.uuid4()), 'machine': 'ci'},
            'target': {'name': 'alice', 'session': self.thread, 'machine': 'local', 'cli': 'codex'},
        }
        envelope = {'v': 1, 'id': self.id, 'from': notice['source'], 'to': 'alice',
                    'kind': 'ci', 'body': notice['text']}
        self.message.data = json.dumps(envelope).encode()
        config = patch('csl_agents.config', return_value={'machine': 'local'})
        config.start()
        self.addCleanup(config.stop)

        def invoke(_peer, request, **_):
            result = {'state': 'delivered', 'request_id': request['id'],
                      'thread_id': self.thread, 'turn_id': self.turn}
            self.store.operation(request['id'], 'delivered', result)
            return result

        native = SimpleNamespace(
            stop=Event(), client_only=False, agents={'alice': self.thread}, peers={},
            locks={'alice': RLock()}, store=self.store, current=lambda _: {'status': 'idle'},
            invoke=Mock(side_effect=invoke),
        )

        def incoming(peer, request):
            self.store.reserve(peer, request)
            return native.invoke(peer, request)

        native.incoming = incoming
        return native, packet

    async def test_hub_first_acks_the_native_turn_from_nats(self):
        native, packet = self.dual_transport()
        receipt = deliver_hub(native, packet)
        adapter = lambda envelope, fingerprint: self.deliver_codex(native, self.thread, envelope, fingerprint)
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, adapter))
        self.assertEqual(self.rows()[0]['turn'], receipt['turn_id'])
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')
        native.invoke.assert_called_once()

    async def test_nats_first_reuses_turn_and_refuses_collisions_from_hub(self):
        native, packet = self.dual_transport()
        adapter = lambda envelope, fingerprint: self.deliver_codex(native, self.thread, envelope, fingerprint)
        await receive_one(self.client, self.ledger, self.message, adapter)
        self.assertEqual(deliver_hub(native, packet)['turn_id'], self.turn)
        for update in ({'text': 'different'}, {'in_reply_to': str(uuid.uuid4())},
                       {'source': {**packet['source'], 'name': 'someone-else'}}):
            with self.assertRaises(BridgeError):
                deliver_hub(native, {**packet, **update})
        replacement = str(uuid.uuid4())
        native.agents['alice'] = replacement
        with self.store.transaction() as db:
            db.execute("UPDATE agents SET thread=? WHERE name='alice'", (replacement,))
        with self.assertRaisesRegex(BridgeError, 'original thread differs'):
            deliver_hub(native, {**packet, 'target': {**packet['target'], 'session': replacement}})
        native.invoke.assert_called_once()

    async def test_other_transport_cannot_take_over_a_pending_handoff(self):
        native, packet = self.dual_transport()
        native.invoke.side_effect = None
        native.invoke.return_value = {'state': 'pending'}
        deliver_hub(native, packet)
        adapter = lambda envelope, fingerprint: self.deliver_codex(native, self.thread, envelope, fingerprint)
        self.assertFalse(await receive_one(self.client, self.ledger, self.message, adapter))
        self.message.ack_sync.assert_not_awaited()
        native.invoke.assert_called_once()

    def test_grouped_ci_reconciles_both_arrival_orders(self):
        native, packet = self.dual_transport()
        ci = json.loads(self.message.data)
        other = dict(ci, id=str(uuid.uuid4()), body='ordinary grouped body', kind='message', **{'from': 'bob'})
        digest = dict(ci, id=str(uuid.uuid4()), kind='digest', body='', items=[ci, other], **{'from': 'csl-control'})
        deliver_hub(native, packet)
        self.assertEqual(self.deliver_codex(native, self.thread, digest, 'digest-one'), self.turn)
        grouped_text = native.invoke.call_args.kwargs['native_text']
        self.assertNotIn(ci['body'], grouped_text)
        self.assertIn(other['body'], grouped_text)
        already_delivered_digest = dict(digest, id=str(uuid.uuid4()), items=[ci])
        self.assertEqual(self.deliver_codex(native, self.thread, already_delivered_digest, 'already'), self.turn)
        self.assertEqual(native.invoke.call_count, 2)

        second = dict(ci, id=str(uuid.uuid4()), body='second CI test')
        second_digest = dict(digest, id=str(uuid.uuid4()), items=[second])
        self.assertEqual(self.deliver_codex(native, self.thread, second_digest, 'digest-two'), self.turn)
        self.assertIn(second['body'], native.invoke.call_args.kwargs['native_text'])
        second_packet = dict(packet, id=second['id'], text=second['body'])
        receipt = deliver_hub(native, second_packet)
        self.assertEqual((receipt['request_id'], receipt['turn_id']), (second['id'], self.turn))
        self.assertEqual(self.deliver_codex(native, self.thread, second, 'standalone'), self.turn)
        with self.assertRaisesRegex(BridgeError, 'CI completion does not match'):
            deliver_hub(native, dict(second_packet, text='mismatch'))
        self.assertEqual(self.deliver_codex(native, self.thread, second_digest, 'digest-two'), self.turn)
        self.assertEqual(native.invoke.call_count, 3)

    def test_hub_waits_for_pending_digest_member(self):
        native, packet = self.dual_transport()
        ci = json.loads(self.message.data)
        digest = dict(ci, id=str(uuid.uuid4()), kind='digest', body='', items=[ci], **{'from': 'csl-control'})
        complete = native.invoke.side_effect
        native.invoke.side_effect = None
        native.invoke.return_value = {'state': 'pending'}
        self.assertIsNone(self.deliver_codex(native, self.thread, digest, 'digest'))
        self.assertEqual(deliver_hub(native, packet), {'state': 'queued'})
        native.invoke.assert_called_once()
        native.invoke.side_effect = complete
        self.assertEqual(self.deliver_codex(native, self.thread, digest, 'digest'), self.turn)
        self.assertEqual(deliver_hub(native, packet)['turn_id'], self.turn)
        self.assertEqual(native.invoke.call_count, 2)

    def test_replay_of_regrouped_members_is_deduped_by_both_native_paths(self):
        native, _ = self.dual_transport()
        first = dict(json.loads(self.message.data), kind='message', body='first member', **{'from': 'bob'})
        second = dict(first, id=str(uuid.uuid4()), body='second member')
        third = dict(first, id=str(uuid.uuid4()), body='third member')
        digest = dict(first, kind='digest', id=str(uuid.uuid4()), body='', items=[first, second],
                      **{'from': 'csl-control'})
        regrouped = dict(digest, id=str(uuid.uuid4()), items=[dict(second, session_id=str(uuid.uuid4())), third])

        def codex(envelope):
            return self.deliver_codex(native, self.thread, envelope, delivery_fingerprint(envelope))

        self.assertEqual(codex(first), self.turn)
        self.assertEqual(codex(digest), self.turn)
        self.assertNotIn(first['body'], native.invoke.call_args.kwargs['native_text'])
        self.assertEqual(codex(regrouped), self.turn)
        self.assertNotIn(second['body'], native.invoke.call_args.kwargs['native_text'])
        self.assertIn(third['body'], native.invoke.call_args.kwargs['native_text'])
        self.assertEqual(codex(second), self.turn)
        self.assertEqual(native.invoke.call_count, 3)
        with self.assertRaises(BridgeError):
            codex(dict(second, body='collision'))

        inbox = ClaudeInbox(self.store, 'vi', 'alice', self.thread)

        def claude(envelope):
            return inbox.stage(envelope, delivery_fingerprint(envelope), config_path=self.config_path)

        self.assertIsNone(claude(first))
        self.assertIsNone(claude(digest))
        self.assertIsNone(claude(regrouped))
        output = []
        inbox.surface(str, output.append, 10)
        self.assertEqual(len(output), 1)
        for item in (first, second, third):
            self.assertEqual(output[0].count(item['body']), 1)
            self.assertEqual(claude(item), self.thread)
        self.assertEqual(claude(regrouped), self.thread)
        with self.assertRaises(BridgeError):
            claude(dict(second, body='collision'))

    def test_extended_names_can_be_registered_and_legacy_rules_still_apply(self):
        longest = '2' + 'a' * 62
        for valid in ('01', longest):
            self.assertEqual(agent_name(valid, registration=True), valid)
        for invalid in ('a', longest + 'a', 'a.b', 'ci-notices'):
            with self.assertRaises(BridgeError):
                agent_name(invalid, registration=True)
        cli = Path(__file__).resolve().parents[1] / 'csl'
        command = [sys.executable, str(cli), 'bridge', '--home', str(self.home),
                   'agent', longest, '--thread', self.thread]
        self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
        subprocess.run([*command, '--nats'], check=True, capture_output=True)
        self.assertEqual(self.store.agents()[longest], self.thread)

    def test_unsure_send_keeps_creation_and_build_identity(self):
        env = {'id': self.id, 'from': 'alice', 'to': 'bob', 'client_version': 'before', 'created_at': 'before'}
        self.assertEqual(remember_send(self.store, 'vi', env), env)
        retry = {**env, 'created_at': 'after', 'client_version': 'after'}
        self.assertEqual(remember_send(self.store, 'vi', retry), env)
        with self.assertRaises(BridgeError):
            remember_send(self.store, 'vi', {**env, 'to': 'charlie'})

    async def test_outbox_replays_original_envelope_to_promoted_broker(self):
        env = json.loads(self.message.data) | {'from': 'alice', 'to': 'bob', 'created_at': 'original',
                                               'client_version': '0.5.0+original'}
        self.client.send = AsyncMock(return_value={'id': self.id, 'state': 'queued'})
        with patch('csl_nats.time.time', return_value=100) as clock:
            remember_send(self.store, 'vi', env, self.thread)
            await post_saved(self.client, self.store, self.ledger.key, self.thread, env)
            self.client.send.reset_mock()
            clock.return_value = 150
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.client.send.assert_not_awaited()
            self.client.broker = 'promoted'
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.client.send.assert_awaited_once_with(env, timeout=3)
            clock.return_value = 220
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.assertEqual(self.client.send.await_count, 1)
            clock.return_value = 1000
            self.client.broker = 'rebuilt'
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.assertEqual(self.client.send.await_count, 1)
            self.assertEqual(self.store.rows('SELECT id FROM nats_outbox'), [])

    async def test_outbox_skips_refusals_and_different_threads(self):
        env = json.loads(self.message.data) | {'from': 'alice', 'to': 'bob'}
        self.client.send = AsyncMock(side_effect=ControlRejected('forbidden', 'pair permission is required'))
        with patch('csl_nats.time.time', return_value=100) as clock:
            remember_send(self.store, 'vi', env, self.thread)
            remember_send(self.store, 'vi', dict(env, id=str(uuid.uuid4())), str(uuid.uuid4()))
            with self.assertRaises(ControlRejected):
                await post_saved(self.client, self.store, self.ledger.key, self.thread, env)
            self.client.send.reset_mock()
            self.client.broker = 'promoted'
            clock.return_value = 150
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.client.send.assert_not_awaited()

    async def test_promoted_broker_denials_do_not_starve_newer_messages(self):
        envelope = json.loads(self.message.data) | {'from': 'alice', 'to': 'bob'}
        denied = [dict(envelope, id=str(uuid.uuid4()), to='unavailable') for _ in range(16)]

        async def send(item, **_):
            if item['to'] == 'unavailable':
                raise ControlRejected('forbidden', 'pair permission is required')
            return {'id': item['id'], 'state': 'queued'}

        self.client.broker = 'promoted'
        self.client.send = AsyncMock(side_effect=send)
        with patch('csl_nats.time.time', return_value=100) as clock:
            for item in denied:
                remember_send(self.store, 'vi', item, self.thread)
            clock.return_value = 101
            remember_send(self.store, 'vi', envelope, self.thread)
            for now in range(150, 400, 60):
                clock.return_value = now
                await replay_outbox(self.client, self.ledger, (BridgeError,))
        self.assertEqual(self.client.send.await_count, 17)
        self.client.send.assert_awaited_with(envelope, timeout=3)
        self.assertEqual(self.store.rows('SELECT state,count(*) AS count FROM nats_outbox GROUP BY state'),
                         [{'state': 'queued', 'count': 1}, {'state': 'replay_refused', 'count': 16}])

    async def test_promoted_broker_retries_reply_after_parent_is_restored(self):
        reply = json.loads(self.message.data) | {'from': 'alice', 'to': 'bob', 'kind': 'reply',
                                                'reply_to': str(uuid.uuid4())}
        newer = dict(reply, id=str(uuid.uuid4()), kind='message', reply_to=None)
        self.connection.request.side_effect = [SimpleNamespace(data=encode(response).encode()) for response in (
            {'id': reply['id'], 'state': 'queued'},
            {'error': 'not_found', 'message': 'reply target does not belong to this pair'},
            {'id': newer['id'], 'state': 'queued'},
            {'id': reply['id'], 'state': 'queued'},
        )]
        with patch('csl_nats.time.time', return_value=100) as clock:
            remember_send(self.store, 'vi', reply, self.thread)
            await post_saved(self.client, self.store, self.ledger.key, self.thread, reply)
            clock.return_value = 101
            remember_send(self.store, 'vi', newer, self.thread)
            self.client.broker = 'promoted'
            clock.return_value = 150
            await replay_outbox(self.client, self.ledger, (BridgeError,))
            self.assertEqual(self.store.rows('SELECT broker,state FROM nats_outbox WHERE id=?', (reply['id'],)),
                             [{'broker': 'primary', 'state': 'queued'}])
            clock.return_value = 210
            await replay_outbox(self.client, self.ledger, (BridgeError,))
        self.assertEqual([json.loads(call.args[1]) for call in self.connection.request.await_args_list],
                         [reply, reply, newer, reply])
        self.assertEqual(self.store.rows('SELECT broker,state FROM nats_outbox WHERE id=?', (reply['id'],)),
                         [{'broker': 'promoted', 'state': 'queued'}])

    async def test_active_selection_requires_a_control_hello(self):
        try:
            from nats.errors import NoRespondersError
        except ImportError:
            self.skipTest('nats-py is not installed')
        inactive = SimpleNamespace(request=AsyncMock(side_effect=NoRespondersError),
                                   connection=SimpleNamespace(close=AsyncMock(side_effect=OSError('close failed'))))
        active = SimpleNamespace(request=AsyncMock(), connection=SimpleNamespace(close=AsyncMock()))
        settings = {'servers': ['inactive', 'active']}
        with patch.object(Client, 'connect', new=AsyncMock(side_effect=[inactive, active])) as connect:
            self.assertIs(await Client.connect_active(settings, 'alice'), active)
        self.assertEqual([entry.kwargs['server'] for entry in connect.await_args_list], settings['servers'])
        inactive.connection.close.assert_awaited_once()
        active.connection.close.assert_not_awaited()

    async def test_active_selection_accepts_a_slow_control_hello(self):
        try:
            from nats.errors import TimeoutError as NatsTimeout
        except ImportError:
            self.skipTest('nats-py is not installed')

        async def queued_hello(subject, data, *, headers, timeout):
            self.assertEqual(subject, 'csl.vi.ctl.hello.alice')
            self.assertIn('client_version', json.loads(data))
            if timeout < 7:
                raise NatsTimeout
            return SimpleNamespace(data=b'{}')

        self.connection.request = AsyncMock(side_effect=queued_hello)
        settings = {'servers': ['primary', 'standby']}
        with patch.object(Client, 'connect', new=AsyncMock(return_value=self.client)) as connect:
            self.assertIs(await Client.connect_active(settings, 'alice'), self.client)
        connect.assert_awaited_once_with(settings, 'alice', server='primary')
        self.connection.request.assert_awaited_once()

    async def test_sdk_tls_close_callback_suppresses_only_shutdown_noise(self):
        try:
            import nats
            from nats.aio.client import Client as SDKClient
        except ImportError:
            self.skipTest('nats-py is not installed')
        trailing_data = ssl.SSLError('trailing application data')
        trailing_data.reason = 'APPLICATION_DATA_AFTER_CLOSE_NOTIFY'
        settings = {'tenant': 'vi', 'servers': ['tls://primary'], 'cafile': '/unused',
                    'agents': {'alice': {'credentials': '/unused'}}}
        for error in (trailing_data, ssl.SSLError('other TLS failure')):
            with self.subTest(error=error):
                sdk = SDKClient()
                sdk._flush_pending = AsyncMock()
                sdk._transport = SimpleNamespace(close=Mock(), wait_closed=AsyncMock(side_effect=error))

                async def connect(**options):
                    sdk._error_cb = options['error_cb']
                    return sdk

                with (patch.object(nats, 'connect', side_effect=connect),
                      patch('csl_nats.ssl.create_default_context'),
                      patch('csl_nats_renewal.credential_callbacks', return_value=('fixture', Mock())),
                      patch('nats.aio.client._logger.error') as reported):
                    client = await Client.connect(settings, 'alice')
                    await close_best_effort(client.connection)
                    sdk._transport.wait_closed.assert_awaited_once()
                    if error is trailing_data:
                        reported.assert_not_called()
                        await sdk._error_cb(trailing_data)
                    reported.assert_called_once_with('nats: encountered error', exc_info=error)

    async def test_sdk_close_deadline_closes_transport_after_stalled_flush(self):
        try:
            from nats.aio.client import Client as SDKClient
        except ImportError:
            self.skipTest('nats-py is not installed')

        async def blocked():
            await asyncio.Future()

        sdk = SDKClient()
        sdk._status = SDKClient.CONNECTED
        sdk._flush_queue = asyncio.Queue()
        sdk._current_server = object()
        sdk._pending = [b'PING']
        sdk._pending_data_size = 4
        sdk._transport = SimpleNamespace(writelines=Mock(), drain=blocked, close=Mock())
        with patch('csl_nats.CONNECTION_CLOSE_TIMEOUT', .02, create=True):
            await asyncio.wait_for(close_best_effort(sdk), 1)
        self.assertTrue(sdk.is_closed)
        sdk._transport.close.assert_called_once_with()

    async def test_pull_restores_only_missing_durable_before_binding(self):
        try:
            from nats.errors import NoRespondersError
            from nats.js.errors import NotFoundError, ServiceUnavailableError
        except ImportError:
            self.skipTest('nats-py is not installed')
        js = SimpleNamespace(pull_subscribe_bind=AsyncMock())
        self.connection.jetstream = lambda: js
        self.client.consumer_incarnation = Client.consumer_incarnation.__get__(self.client)
        subject = '$JS.API.CONSUMER.INFO.CSL_MSG.agent-alice'
        created = '2026-11-29T17:00:00.123456789Z'

        def response(**fields):
            return SimpleNamespace(data=encode(fields).encode())

        good = response(stream_name='CSL_MSG', name='agent-alice', created=created)
        self.connection.request.return_value = good
        with patch.object(self.client, 'request', new=AsyncMock()) as request:
            await self.client.pull()
            self.assertEqual(self.client.consumer_created, created)
            self.connection.request.assert_awaited_once_with(subject, b'', timeout=5)
            request.assert_not_awaited()
            self.connection.request.side_effect = NoRespondersError
            with self.assertRaises(ServiceUnavailableError):
                await self.client.pull()
            self.connection.request.side_effect = None
            self.connection.request.return_value = response(
                error={'code': 404, 'err_code': 10059, 'description': 'stream not found'})
            with self.assertRaises(NotFoundError):
                await self.client.pull()
            request.assert_not_awaited()
            js.pull_subscribe_bind.assert_awaited_once()

            self.connection.request.side_effect = [
                response(error={'code': 404, 'err_code': 10014, 'description': 'consumer not found'}),
                good,
            ]

            async def bind(**kwargs):
                request.assert_awaited_once_with('ctl.ensure_consumer', {})
                self.assertEqual(kwargs, {'stream': 'CSL_MSG', 'consumer': 'agent-alice',
                                          'inbox_prefix': b'_INBOX.csl.vi.alice.'})
                return 'bound'

            js.pull_subscribe_bind.side_effect = bind
            self.assertEqual(await self.client.pull(), 'bound')
            self.assertEqual(self.client.consumer_created, created)
            self.connection.request.assert_awaited_with(subject, b'', timeout=5)

    async def test_raw_consumer_identity_rejects_missing_creation_and_wrong_durable(self):
        try:
            import nats.js.errors  # noqa: F401
        except ImportError:
            self.skipTest('nats-py is not installed')
        stale = {'stream_name': 'CSL_MSG', 'name': 'other',
                 'created': '2026-11-29T17:00:00.123456789Z'}
        missing = {'stream_name': 'CSL_MSG', 'name': 'agent-alice'}
        for fields in (stale, missing):
            self.connection.request.return_value = SimpleNamespace(data=encode(fields).encode())
            with self.assertRaisesRegex(BridgeError, 'incarnation could not be verified'):
                await Client.consumer_incarnation(self.client)

    async def test_legacy_datetime_ack_intent_requires_exact_redelivery(self):
        self.client.consumer_created = '2026-11-29T17:00:00.123456789Z'
        legacy = '2026-11-29 17:00:00.123456+00:00'
        fingerprint = delivery_fingerprint(json.loads(self.message.data))
        self.ledger.delivered(self.id, fingerprint, self.turn)
        self.ledger.mark(self.id, 'ack_intent', self.client.broker, self.message.reply, consumer=legacy)
        await recover_acks(self.client, self.ledger, (TimeoutError,))
        self.connection.request.assert_not_awaited()
        self.assertEqual(self.ledger.pending(self.client.broker, legacy)[0]['ack_state'], 'ack_intent')

        self.message.reply = '$JS.ACK.CSL_MSG.agent-alice.2.42.3.1235.0'
        self.assertTrue(await receive_one(self.client, self.ledger, self.message, self.deliver))
        self.message.ack_sync.assert_awaited_once()
        self.deliver.assert_not_called()
        self.assertEqual(self.rows()[0]['ack_state'], 'acked')

    def test_byte_limit(self):
        self.assertEqual(body_text('é' * 24576), 'é' * 24576)
        with self.assertRaises(BridgeError):
            body_text('é' * 24577)
