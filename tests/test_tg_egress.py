"""Synthetic Telegram and QQ inputs, a fake wall clock, and framed IPC peers."""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import struct
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import delivery_ipc
import egress_ops
import storage
from archive_reader import Archive
from bridge import Bridge, Config, Route, Telegram
from receive_health import ReceiveHealth
from storage import Storage
from test_bridge import qq_event

BOT = 100091
OTHER_BOT = 100092
CHAT = -100000000101
OTHER_CHAT = -100000000102
ROUTES = (Route(101, CHAT, "qq_to_tg", 7, 17), Route(102, CHAT, "qq_to_tg", 8),
          Route(103, OTHER_CHAT, "qq_to_tg", 9))


class TelegramStub:
    def __init__(self, *replies):
        self.replies = list(replies)
        self.calls = []

    @asynccontextmanager
    async def post(self, url, *, allow_redirects, **body):
        assert not allow_redirects
        self.calls.append((url.rsplit("/", 1)[1], body.get("json")))
        if self.replies:
            status, payload = self.replies.pop(0)
        else:
            status, payload = 200, {"ok": True, "result": {"message_id": len(self.calls)}}

        class Response:
            async def json(self, **kwargs):
                if isinstance(payload, Exception):
                    raise payload
                return payload

        response = Response()
        response.status = status
        yield response


class StreamWriterStub:
    def __init__(self, reader, uid=None):
        self.reader = reader
        self.uid = os.geteuid() if uid is None else uid

    def get_extra_info(self, name):
        assert name == "socket"
        return SimpleNamespace(getsockopt=lambda *_: struct.pack("iII", 1, self.uid, 1))

    def write(self, data):
        self.reader.feed_data(data)

    async def drain(self):
        pass

    def close(self):
        self.reader.feed_eof()

    async def wait_closed(self):
        pass


class EgressTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="eg-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "a"
        self.now = 1_800_000_000_000
        self.time = patch.object(storage, "now_ms", self.clock)
        self.time.start()
        self.addCleanup(self.time.stop)
        self.store = None
        self.addCleanup(self.close_store)

    def clock(self):
        return self.now

    def close_store(self):
        if self.store is not None:
            self.store.close()
            self.store = None

    def open_store(self, *, cfg=None, api=None):
        self.close_store()
        self.cfg = cfg or Config(routes=list(ROUTES), tg_token=f"{BOT}:synthetic", dry_run=False)
        self.store = Storage.open(self.root)
        self.bridge = Bridge(self.cfg, self.store, clock=self.clock)
        self.api = api or TelegramStub()
        self.bridge.tg = Telegram(self.cfg, self.api)
        return self.bridge

    async def ingest(self, ident, route=ROUTES[0], *, history=False):
        event = qq_event([{"type": "text", "data": {"text": f"fixture body {ident}"}}],
                         msg_id=ident, group=route.qq_group_id)
        if history:
            with self.store.transaction():
                self.assertTrue(self.bridge.archive_qq_message(event, route, mirror=True, history=True))
        else:
            self.assertTrue(await self.bridge.on_onebot_event(event))
        return self.store.db.execute("SELECT max(id) FROM outbox").fetchone()[0]

    def job(self, ident):
        return dict(self.store.db.execute("SELECT * FROM outbox WHERE id = ?", (ident,)).fetchone())

    def ops(self, **request):
        return egress_ops.Operations(self.bridge).request(request)

    @asynccontextmanager
    async def broker(self, runtime):
        async with asyncio.TaskGroup() as workers:
            self.server = delivery_ipc.DeliveryServer(runtime)
            self.workers = workers
            yield

    def streams(self):
        reader, receiver_reader = asyncio.StreamReader(), asyncio.StreamReader()
        writer = StreamWriterStub(receiver_reader)
        self.workers.create_task(self.server.handle(receiver_reader, StreamWriterStub(reader)))
        return reader, writer

    @asynccontextmanager
    async def peer(self, route, *, bot=BOT, **overrides):
        reader, writer = self.streams()
        try:
            hello = dict(op="hello", version=delivery_ipc.PROTOCOL_VERSION, group=route.qq_group_id,
                         route=list(route.live_target), history_route=list(route.history_target),
                         dry_run=False, api_base=self.cfg.tg_api_base, bot_id=bot) | overrides
            yield (reader, writer), await self.rpc((reader, writer), **hello)
        finally:
            await delivery_ipc._close(writer)
            await asyncio.wait_for(reader.read(), 2)

    @staticmethod
    async def rpc(peer, **request):
        reader, writer = peer
        await delivery_ipc._write(writer, request)
        response = await asyncio.wait_for(reader.readline(), 2)
        return json.loads(response) if response else None

    async def claim(self, peer):
        return (await self.rpc(peer, op="claim"))["job"]

    async def start(self, peer, job):
        return await self.rpc(peer, op="start", id=job["id"], lease=job["lease"])

    async def finish(self, peer, job, **result):
        return await self.rpc(peer, op="finish", id=job["id"], lease=job["lease"], result=result)

    async def test_single_receipt_must_match_the_frozen_destination(self):
        unthreaded = Route(104, CHAT, "qq_to_tg")
        threaded = ROUTES[0]
        cfg = Config(routes=[unthreaded, threaded], tg_token=f"{BOT}:synthetic", dry_run=False,
                     outbox={"max_retry": 0})
        cases = (
            (unthreaded, {"chat": {"id": CHAT}, "message_thread_id": 7}, False),
            (unthreaded, {"chat": {"id": OTHER_CHAT}}, False),
            (unthreaded, {"chat": {"id": CHAT}}, True),
            (unthreaded, {"message_thread_id": None}, True),
            (threaded, {"chat": {"id": CHAT}, "message_thread_id": 8}, False),
            (threaded, {"chat": {"id": CHAT}, "message_thread_id": None}, False),
            (threaded, {"chat": {"id": CHAT}, "message_thread_id": 7}, True),
            (threaded, {}, True),
        )
        api = TelegramStub(*[(200, {"ok": True, "result": {"message_id": i, **fields}})
                             for i, (_, fields, _) in enumerate(cases, 1)])
        self.open_store(cfg=cfg, api=api)
        for number, (route, _, confirmed) in enumerate(cases, 1):
            with self.subTest(number=number):
                job = await self.ingest(number, route)
                self.assertTrue(await self.bridge._send_next(route.qq_group_id))
                mapping = self.store.msg_map_by_tg(CHAT, number)
                if confirmed:
                    self.assertEqual(self.job(job)["state"], "done")
                    self.assertEqual(mapping["tg_topic_id"], route.tg_topic_live or None)
                else:
                    self.assertIsNone(mapping)
                    self.assertIsNone(self.store.msg_map_by_tg(OTHER_CHAT, number))
                    self.assertEqual(self.job(job)["last_error"], "invalid_tg_response")
                    event = self.store.db.execute("SELECT action FROM tg_egress_events WHERE outbox_id = ?",
                                                  (job,)).fetchone()
                    self.assertEqual(event[0], "unknown")

    async def test_429_deadline_survives_reopening_both_roles(self):
        for status, delay in ((429, 2.125), (200, 3.125)):
            with self.subTest(status=status):
                case = TelegramStub((status, {"ok": False, "error_code": 429,
                                               "parameters": {"retry_after": delay}}))
                runtime = self.open_store(api=case)
                ident = await self.ingest(status)
                other = await self.ingest(status + 1, ROUTES[2])
                self.assertTrue(await runtime._send_next(101))
                deadline = self.now + int(delay * 1000)
                self.assertEqual(self.job(ident)["next_attempt_at"], deadline)
                self.assertEqual(self.job(ident)["last_error"], "telegram_http_429")
                self.assertEqual(self.ops(op="status", chat=CHAT)["targets"][0]["cooldown_until"], deadline)

                runtime = self.open_store(cfg=self.cfg)
                self.now = deadline - 1
                for _ in range(4):
                    self.assertFalse(await runtime._send_next())
                self.assertEqual((self.job(ident)["attempts"], self.job(other)["attempts"]), (1, 0))
                self.assertEqual(self.api.calls, [])
                self.now = deadline
                self.api.replies.extend((200, {"ok": True, "result": {"message_id": n}})
                                        for n in (status, status + 1))
                self.assertTrue(await runtime._send_next())
                self.assertTrue(await runtime._send_next())
                self.assertFalse(await runtime._send_next())
                self.assertEqual((self.job(ident)["state"], self.job(other)["state"]), ("done", "done"))
                self.now += 60_000

    async def test_split_sender_uses_collector_deadline_after_each_role_reopens(self):
        runtime = self.open_store()
        ident = await self.ingest(1)
        finished, claimed = asyncio.Queue(), asyncio.Queue()

        @asynccontextmanager
        async def run_sender(collector, api):
            finish = collector._finish_tg_job
            claim = collector._claim_tg_job

            def record_finish(*args, **kwargs):
                confirmed = finish(*args, **kwargs)
                finished.put_nowait(confirmed)
                return confirmed

            def record_claim(*args, **kwargs):
                result = claim(*args, **kwargs)
                claimed.put_nowait(result is not None)
                return result

            async def connect(*args, **kwargs):
                return self.streams()

            async with self.broker(collector):
                with (patch.object(asyncio, "open_unix_connection", connect),
                      patch.object(delivery_ipc, "_check_socket", return_value=SimpleNamespace(st_mode=0o600)),
                      patch.object(delivery_ipc, "POLL_INTERVAL", 0.005),
                      patch.object(collector, "_finish_tg_job", record_finish),
                      patch.object(collector, "_claim_tg_job", record_claim)):
                    sender = Bridge(self.cfg)
                    sender.tg = Telegram(self.cfg, api)
                    delivery = asyncio.create_task(delivery_ipc.deliver_route(sender, self.root, 101))
                    try:
                        yield
                    finally:
                        delivery.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await delivery

        first = TelegramStub((429, {"ok": False, "parameters": {"retry_after": 4}}))
        async with run_sender(runtime, first):
            async with asyncio.timeout(2):
                self.assertTrue(await claimed.get())
                self.assertFalse(await finished.get())
        self.assertEqual(len(first.calls), 1)
        deadline = self.now + 4000
        self.assertEqual(self.job(ident)["next_attempt_at"], deadline)

        runtime = self.open_store(cfg=self.cfg)
        second = TelegramStub()
        async with run_sender(runtime, second):
            async with asyncio.timeout(2):
                self.assertFalse(await claimed.get())
                self.now = deadline - 1
                self.assertFalse(await claimed.get())
                self.assertEqual(second.calls, [])
                self.now += 1
                self.assertTrue(await finished.get())
        self.assertEqual(len(second.calls), 1)
        self.assertEqual(self.job(ident)["state"], "done")

    async def test_bad_retry_after_uses_bounded_durable_backoff(self):
        bad_delays = (True, 0, -1, float("nan"), float("inf"), "2", 10**40)
        responses = [(429, {"parameters": {"retry_after": value}}) for value in bad_delays]
        responses.append((429, ValueError("https://fixture.invalid/bot-secret")))
        runtime = self.open_store(api=TelegramStub(*responses))
        for ident in range(len(responses)):
            job = await self.ingest(ident + 1)
            self.assertTrue(await runtime._send_next())
            row = self.job(job)
            self.assertEqual(row["last_error"], "telegram_http_429")
            self.assertGreaterEqual(row["next_attempt_at"] - self.now, 1000)
            self.assertLessEqual(row["next_attempt_at"] - self.now, 1250)
            self.assertFalse(await runtime._send_next(103))
            # Clear the case without replaying it, as the next case needs a fresh retry count.
            self.now = row["next_attempt_at"]
            self.store.db.execute("UPDATE outbox SET state = 'dead' WHERE id = ?", (job,))

    async def test_reservations_share_chat_across_topics_and_survive_restart(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                     ratelimit={"tg_per_chat_per_min": 1, "tg_global_per_sec": 1})
        runtime = self.open_store(cfg=cfg)
        first = await self.ingest(1)
        same_chat = await self.ingest(2, ROUTES[1])
        another_chat = await self.ingest(3, ROUTES[2])
        async with self.broker(runtime):
            async with (self.peer(ROUTES[0]) as (a, hello_a), self.peer(ROUTES[1]) as (b, hello_b),
                        self.peer(ROUTES[2]) as (c, hello_c)):
                self.assertEqual((hello_a, hello_b, hello_c), ({"ok": True},) * 3)
                claim = await self.claim(a)
                self.assertEqual(claim["id"], first)
                self.assertIsNone(await self.claim(b))
                self.assertIsNone(await self.claim(c))
                self.assertEqual(self.job(same_chat)["attempts"], 0)
                self.assertEqual(self.job(another_chat)["next_attempt_at"], 0)
                self.assertEqual(await self.start(a, claim), {"ok": True})
                self.assertEqual(await self.finish(a, claim, message_id=1, topic=7), {"ok": True, "confirmed": True})

        runtime = self.open_store(cfg=cfg)
        async with self.broker(runtime):
            async with self.peer(ROUTES[2], bot=OTHER_BOT) as (_, hello):
                self.assertEqual(hello, {"error": "incompatible_sender"})
            async with self.peer(ROUTES[0], history_route=[CHAT, 99]) as (_, hello):
                self.assertEqual(hello, {"error": "incompatible_sender"})
            async with (self.peer(ROUTES[1]) as (b, _), self.peer(ROUTES[2]) as (c, _)):
                self.now += 999
                self.assertIsNone(await self.claim(c))
                self.now += 1
                claim = await self.claim(c)
                self.assertEqual(claim["id"], another_chat)
                self.assertEqual(await self.start(c, claim), {"ok": True})
                await self.finish(c, claim, message_id=1, topic=9)
                self.now += 58_999
                self.assertIsNone(await self.claim(b))
                self.now += 1
                claim = await self.claim(b)
                self.assertEqual(claim["id"], same_chat)
                self.assertEqual(claim["params"]["message_thread_id"], 8)
                await self.start(b, claim)
                await self.finish(b, claim, message_id=2, topic=8)

    async def test_explicit_bot_is_bound_before_any_sender_connects(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_bot_id=BOT)
        self.open_store(cfg=cfg)
        first = await self.ingest(1)
        self.assertEqual(self.ops(op="status")["bot_id"], BOT)

        cfg = Config(routes=list(ROUTES), dry_run=False, tg_bot_id=OTHER_BOT)
        runtime = self.open_store(cfg=cfg)
        second = await self.ingest(2)
        async with self.broker(runtime):
            async with self.peer(ROUTES[0], bot=OTHER_BOT) as (_, reply):
                self.assertEqual(reply, {"error": "incompatible_sender"})
        self.assertEqual((self.job(first)["state"], self.job(second)["state"]), ("pending", "pending"))
        self.assertEqual(self.ops(op="status")["bot_id"], BOT)

    async def test_live_wins_across_workers_and_history_has_own_budget(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                     ratelimit={"tg_global_per_sec": 3, "tg_history_per_sec": 1})
        runtime = self.open_store(cfg=cfg)
        first = await self.ingest(1, history=True)
        second = await self.ingest(2, history=True)
        await self.ingest(3, ROUTES[2])
        async with self.broker(runtime):
            async with self.peer(ROUTES[0]) as (a, _), self.peer(ROUTES[2]) as (c, _):
                self.assertIsNone(await self.claim(a))
                live = await self.claim(c)
                await self.start(c, live)
                await self.finish(c, live, message_id=1, topic=9)
                claim = await self.claim(a)
                self.assertEqual(claim["id"], first)
                await self.start(a, claim)
                await self.finish(a, claim, message_id=2, topic=17)
                self.assertIsNone(await self.claim(a))
                self.assertEqual(self.job(second)["attempts"], 0)
                live = await self.ingest(4, ROUTES[1])
                self.assertTrue(await runtime._send_next(102))
                self.assertEqual(self.job(live)["state"], "done")
                self.now += 1000
                self.assertEqual((await self.claim(a))["id"], second)

    async def test_cooldown_refunds_a_reserved_request_that_has_not_started(self):
        runtime = self.open_store()
        await self.ingest(1)
        waiting = await self.ingest(2, ROUTES[2])
        async with self.broker(runtime):
            async with self.peer(ROUTES[0]) as (a, _), self.peer(ROUTES[2]) as (c, _):
                rejected, reserved = await self.claim(a), await self.claim(c)
                await self.start(a, rejected)
                await self.finish(a, rejected, error="telegram_http_429", retry_after_ms=2000)
                self.assertEqual(await self.start(c, reserved), {"ok": False})
                self.assertIsNone(await self.claim(c))
                row = self.job(waiting)
                self.assertEqual((row["state"], row["attempts"], row["next_attempt_at"]), ("pending", 0, 0))
                self.now += 2000
                self.assertEqual((await self.claim(c))["id"], waiting)

    async def test_durable_bot_or_chat_pause_and_guarded_resume(self):
        cases = ((401, {}, 0), (403, {}, CHAT),
                 (400, {"parameters": {"migrate_to_chat_id": -987123}}, CHAT),
                 (400, {"description": "Bad Request: not enough rights to send text messages"}, CHAT))
        for index, (status, payload, scope) in enumerate(cases, 1):
            with self.subTest(status=status, payload=payload):
                runtime = self.open_store(api=TelegramStub((status, payload)))
                first = await self.ingest(index * 10)
                same_chat = await self.ingest(index * 10 + 1, ROUTES[1])
                other_chat = await self.ingest(index * 10 + 2, ROUTES[2])
                self.assertTrue(await runtime._send_next(101))
                self.assertEqual(self.job(first)["state"], "pending")
                gate = self.ops(op="status", chat=CHAT)["bot_gate" if scope == 0 else "targets"]
                event = (gate if scope == 0 else gate[0])["pause_event"]
                runtime = self.open_store(cfg=self.cfg)
                self.assertFalse(await runtime._send_next(102))
                self.assertEqual(self.job(same_chat)["attempts"], 0)
                self.api.replies.append((200, {"ok": True, "result": {"message_id": index * 10 + 2}}))
                self.assertEqual(await runtime._send_next(103), scope != 0)
                self.assertEqual(self.job(other_chat)["state"], "done" if scope else "pending")
                request = dict(op="resume", chat=scope, bot_id=BOT, event=event)
                with self.assertRaises(ValueError):
                    self.ops(**(request | {"event": event + 1}))
                with self.assertRaises(ValueError):
                    self.ops(**(request | {"bot_id": OTHER_BOT}))
                self.ops(**request)
                with self.assertRaises(ValueError):
                    self.ops(**request)
                runtime = self.open_store(cfg=self.cfg)
                self.api.replies.extend((200, {"ok": True, "result": {"message_id": index * 10 + n}})
                                        for n in range(3))
                while await runtime._send_next():
                    pass
                self.assertEqual(self.job(first)["state"], "done")
                self.assertEqual(self.job(same_chat)["state"], "done")
                self.assertTrue(all(body["chat_id"] in (CHAT, OTHER_CHAT) for _, body in self.api.calls))
                self.now += 60_000

    async def test_uncertain_retry_exhaustion_and_audited_specific_requeue(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic", outbox={"max_retry": 1})
        runtime = self.open_store(cfg=cfg, api=TelegramStub((200, TimeoutError()), (503, {})))
        ident = await self.ingest(1)
        self.assertTrue(await runtime._send_next())
        row = self.job(ident)
        self.assertEqual(row["last_error"], "TimeoutError")
        details = self.ops(op="status", job=ident)
        event = details["events"][0]["id"]
        self.assertEqual(details["events"][0]["action"], "unknown")
        with self.assertRaises(ValueError):
            self.ops(op="retry", job=ident, chat=OTHER_CHAT, event=event, bot_id=BOT)
        self.ops(op="retry", job=ident, chat=CHAT, event=event, bot_id=BOT)
        with self.assertRaises(ValueError):
            self.ops(op="retry", job=ident, chat=CHAT, event=event, bot_id=BOT)
        self.assertTrue(await runtime._send_next())
        self.assertEqual((self.job(ident)["state"], self.job(ident)["attempts"]), ("dead", 2))
        status = self.ops(op="status", chat=CHAT)
        self.assertEqual((status["targets"][0]["dead"], status["targets"][0]["unknown"]), (1, 2))
        event = self.ops(op="status", job=ident)["events"][0]["id"]
        self.ops(op="requeue", job=ident, chat=CHAT, event=event, bot_id=BOT)
        self.api.replies.append((200, TimeoutError()))
        self.assertTrue(await runtime._send_next())
        self.assertEqual((self.job(ident)["state"], self.job(ident)["attempts"]), ("dead", 3))
        event = self.ops(op="status", job=ident)["events"][0]["id"]
        with self.assertRaises(ValueError):
            self.ops(op="requeue", job=ident, chat=CHAT, event=event, bot_id=BOT)
        self.assertIsNone(self.store.get_msg_map(101, 1))
        self.assertGreater(row["next_attempt_at"], self.now)

    async def test_invalid_finish_and_lost_ack_keep_updates_fenced_and_atomic(self):
        runtime = self.open_store()
        sent = await self.ingest(1)
        invalid = await self.ingest(2)
        untouched = await self.ingest(3)
        original_write = delivery_ipc._write

        async def lose_ack(writer, frame):
            if frame == {"ok": True, "confirmed": True}:
                raise ConnectionResetError
            return await original_write(writer, frame)

        async with self.broker(runtime):
            async with self.peer(ROUTES[0]) as (holder, _):
                claim = await self.claim(holder)
                await self.start(holder, claim)
                with patch.object(delivery_ipc, "_write", lose_ack):
                    self.assertIsNone(await self.finish(holder, claim, message_id=90, topic=7))
                self.assertEqual(self.job(sent)["state"], "done")
            async with self.peer(ROUTES[0]) as (holder, _):
                claim = await self.claim(holder)
                self.assertEqual(claim["id"], invalid)
                await self.start(holder, claim)
                self.assertIsNone(await self.finish(holder, claim, message_id=91, topic=8))
                self.assertEqual(self.job(invalid)["last_error"], "delivery_unconfirmed")
            async with self.peer(ROUTES[0]) as (holder, _):
                claim = await self.claim(holder)
                self.assertEqual(claim["id"], untouched)
                self.assertIsNone(await self.finish(holder, claim, error="telegram_http_401"))
                self.assertEqual(self.job(untouched)["attempts"], 0)
        runtime = self.open_store(cfg=self.cfg)
        self.assertEqual(self.store.get_msg_map(101, 1)["tg_message_id"], 90)
        self.assertIsNone(self.store.get_msg_map(101, 2))
        self.assertIsNone(self.ops(op="status")["bot_gate"]["pause_event"])
        self.assertEqual(self.ops(op="status", job=invalid)["events"][0]["action"], "unknown")
        with self.assertRaises(ValueError):
            self.ops(op="requeue", job=sent, chat=CHAT, event=1, bot_id=BOT)

    async def test_collector_recovery_retains_uncertainty_and_old_lease_deadline(self):
        runtime = self.open_store()
        ident = await self.ingest(1)
        self.assertTrue(self.store.egress.bind(BOT, 0))
        claim, spec = runtime._claim_tg_job((101,), BOT, lease_ms=5000)
        self.assertIsNotNone(spec)
        self.assertTrue(runtime._start_tg_job(claim))
        # Closing the only writer without completing a held lease models a killed collector.
        runtime = self.open_store(cfg=self.cfg)
        row = self.job(ident)
        self.assertEqual((row["state"], row["attempts"], row["next_attempt_at"]), ("pending", 1, self.now + 5000))
        self.assertFalse(runtime._start_tg_job(claim))
        self.assertFalse(runtime._finish_tg_job(claim, spec, {"message_id": 70, "topic": 7}))
        self.assertFalse(await runtime._send_next())
        self.now += 5000
        self.assertTrue(await runtime._send_next())
        self.assertEqual(self.ops(op="status", job=ident)["events"][-1]["action"], "unknown")

    async def test_ack_and_mapping_ignored_sql_updates_are_rejected(self):
        runtime = self.open_store()
        for ident, sql in (
            (1, "BEFORE UPDATE OF state ON outbox WHEN new.state = 'done'"),
            (2, "BEFORE INSERT ON msg_map"),
        ):
            with self.subTest(sql=sql):
                job = await self.ingest(ident)
                self.store.db.execute(f"CREATE TEMP TRIGGER ignore_write {sql} BEGIN SELECT raise(IGNORE); END")
                self.assertTrue(await runtime._send_next())
                self.assertEqual(self.job(job)["state"], "pending")
                self.assertEqual(self.job(job)["last_error"], "tg_mapping_conflict")
                self.assertIsNone(self.store.get_msg_map(101, ident))
                self.assertEqual(self.ops(op="status", job=job)["events"][0]["action"], "unknown")
                self.store.db.execute("DROP TRIGGER ignore_write")
                self.now = self.job(job)["next_attempt_at"]
                self.assertTrue(await runtime._send_next())
                self.assertEqual(self.job(job)["state"], "done")

    async def test_start_requires_a_persisted_budget_spend(self):
        runtime = self.open_store()
        job = await self.ingest(1)
        self.store.db.execute("""
            CREATE TEMP TRIGGER ignore_spend BEFORE INSERT ON tg_egress_spend
            BEGIN SELECT raise(IGNORE); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            await runtime._send_next()
        self.assertEqual(self.api.calls, [])
        self.assertEqual((self.job(job)["state"], self.job(job)["attempts"]), ("pending", 0))

    async def test_ops_frames_require_same_uid_and_strict_scopes(self):
        runtime = self.open_store(api=TelegramStub((403, {})))
        await self.ingest(1)
        await runtime._send_next()
        ops = egress_ops.Operations(runtime)
        event = self.ops(op="status", chat=CHAT)["targets"][0]["pause_event"]
        encoded = json.dumps({"op": "resume", "chat": CHAT, "bot_id": BOT, "event": event}).encode()

        async def rpc(frame, uid):
            incoming, outgoing = asyncio.StreamReader(), asyncio.StreamReader()
            incoming.feed_data(frame + b"\n")
            incoming.feed_eof()
            await ops.handle(incoming, StreamWriterStub(outgoing, uid))
            return await outgoing.read()

        self.assertEqual(await rpc(encoded, os.geteuid() ^ 1), b"")
        for frame in (encoded[:-1] + b',"event":1}', encoded[:-1] + b',"sql":"UPDATE outbox"}',
                      b'{"op":"status","chat":true}', b'{"op":"claim"}'):
            self.assertIs(json.loads(await rpc(frame, os.geteuid()))["ok"], False)
        self.assertEqual(self.ops(op="status", chat=CHAT)["targets"][0]["pause_event"], event)
        self.assertIs(json.loads(await rpc(encoded, os.geteuid()))["ok"], True)
        self.assertIsNone(self.ops(op="status", chat=CHAT)["targets"][0]["pause_event"])
        self.assertEqual(self.store.db.execute("SELECT action FROM tg_egress_events ORDER BY id").fetchall()[-1][0],
                         "resume")

    async def test_status_warnings_are_durable_and_do_not_change_archive_query(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                     outbox={"max_backlog": 2, "late_after_seconds": 1})
        runtime = self.open_store(cfg=cfg)
        ReceiveHealth(self.store)
        await self.ingest(1)
        self.now += 2000
        await self.ingest(2, history=True)
        with self.assertLogs("tg_egress", "WARNING") as logs:
            runtime._check_egress_warnings()
        self.assertNotIn("fixture body", "".join(logs.output))
        status = self.ops(op="status")
        self.assertEqual(status["backlog"]["realtime"], {"count": 1, "oldest_age_ms": 2000})
        self.assertEqual(status["backlog"]["history"], {"count": 1, "oldest_age_ms": 0})
        self.assertEqual(status["qq"]["risk_windows"][0]["coverage"], "unverified")
        self.assertEqual({row["kind"] for row in status["warnings"] if row["active"]}, {"backlog", "late_realtime"})
        runtime = self.open_store(cfg=cfg)
        self.assertEqual(self.ops(op="status")["warnings"], status["warnings"])
        with self.assertNoLogs("tg_egress", "WARNING"):
            runtime._check_egress_warnings()
        self.assertTrue(await self.bridge.on_onebot_event(qq_event(
            [{"type": "text", "data": {"text": "fixture body 3"}}], msg_id=3, group=101)))
        self.assertEqual(self.ops(op="status")["backlog"]["realtime"]["count"], 2)
        with Archive(self.root) as reader:
            result, data = reader.submit({"version": 1, "op": "get", "qq_group_id": "101",
                                          "qq_message_id": "3"}, os.geteuid()).result(3)
        self.assertIsNone(data)
        self.assertEqual(result["message"]["body"], "fixture body 3")
        self.assertIsNone(result["message"]["telegram_anchor"])

    async def test_split_unstarted_album_on_send_anchor_strips_caption_and_chains_overflow(self):
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                     ratelimit={"tg_per_chat_per_min": 2, "tg_global_per_sec": 30})
        runtime = self.open_store(cfg=cfg)
        self.assertTrue(self.store.egress.bind(BOT, 0))
        msg_id, _ = self.store.insert_message(101, 501, body="[图片]" * 4, route_id=self.store.route_ids[101])
        mids = []
        for idx in range(4):
            mid = self.store.attach_media(
                msg_id, kind="image", ordinal=idx, state="stored",
                relative_path=f"media/sha256/00/{'0' * 64}", bytes=10, sha256="0" * 64, mime="image/png",
            )
            mids.append(mid)
        anchor_id = self.store.enqueue(
            "send_anchor",
            {"media_ids": mids, "caption": "抬头\n四图配文", "fallback_text": "抬头\n[图片]", "_text_projected": True},
            message_id=msg_id,
        )
        # 同时验证 defer_anchor 任务计入 MIRROR_WORK 积压统计
        self.store.enqueue("fetch_qq_image", {"media_id": mids[0], "defer_anchor": True}, message_id=msg_id)
        self.store.enqueue("expand_qq_forward", {"id": "tok", "defer_anchor": True}, message_id=msg_id)
        self.assertEqual(self.store.egress.backlog(self.now)["realtime"]["count"], 3)

        job, spec = runtime._claim_tg_job((101,), BOT)
        self.assertEqual(job["id"], anchor_id)
        self.assertEqual(self.store.egress.held(job)["units"], 2)
        self.assertEqual(spec["method"], "sendMediaGroup")
        self.assertEqual(len(spec["media"]), 2)
        self.assertEqual(spec["album_caption"], "抬头\n四图配文")

        overflow = self.store.db.execute(
            "SELECT * FROM outbox WHERE kind = 'send_media' AND message_id = ?", (msg_id,)
        ).fetchall()
        self.assertEqual(len(overflow), 1)
        overflow_payload = json.loads(overflow[0]["payload_json"])
        self.assertEqual(overflow[0]["depends_on"], anchor_id)
        self.assertEqual(overflow_payload["media_ids"], mids[2:])
        self.assertNotIn("caption", overflow_payload)
        self.assertNotIn("fallback_text", overflow_payload)
        self.assertNotIn("parse_mode", overflow_payload)
        self.assertTrue(runtime._start_tg_job(job))
        self.assertTrue(runtime._finish_tg_job(job, spec, {"message_ids": [701, 702], "topic": 7}))
        self.assertEqual(self.store.db.execute("SELECT sum(units) FROM tg_egress_spend").fetchone()[0], 2)

    async def test_stub_tg_supports_send_media_group_and_send_video(self):
        import stub_tg

        with patch.object(stub_tg, "SENT", []):
            media_json = json.dumps([
                {"type": "photo", "media": "attach://item0", "caption": "合集抬头"},
                {"type": "photo", "media": "attach://item1"},
            ])

            class FakePart:
                def __init__(self, name, value, filename=None):
                    self.name = name
                    self._value = value
                    self.filename = filename
                    self._read = False

                async def text(self):
                    return self._value

                async def read_chunk(self):
                    if self._read:
                        return b""
                    self._read = True
                    return self._value

            async def multipart_iter():
                for part in (
                    FakePart("chat_id", str(CHAT)),
                    FakePart("message_thread_id", "7"),
                    FakePart("media", media_json),
                    FakePart("item0", b"img0", filename="a.png"),
                    FakePart("item1", b"img1", filename="b.png"),
                ):
                    yield part

            async def get_multipart():
                return multipart_iter()

            req_album = SimpleNamespace(
                content_type="multipart/form-data",
                match_info={"method": "sendMediaGroup"},
                multipart=get_multipart,
            )
            resp_album = await stub_tg.record(req_album)
            album_body = json.loads(resp_album.text)
            self.assertTrue(album_body["ok"])
            self.assertEqual(len(album_body["result"]), 2)
            self.assertEqual([item["message_id"] for item in album_body["result"]], [1, 2])
            self.assertEqual(album_body["result"][0]["message_thread_id"], 7)

            async def video_json():
                return {"chat_id": CHAT}

            req_video = SimpleNamespace(
                content_type="application/json",
                match_info={"method": "sendVideo"},
                json=video_json,
            )
            resp_video = await stub_tg.record(req_video)
            self.assertEqual(json.loads(resp_video.text)["result"]["message_id"], 3)

    async def test_album_anchor_local_error_fallback_charges_one_unit_and_never_splits(self):
        # P1-1: 相册 send_anchor 在 start() 前因 LOCAL_ERRORS 进入 fallback 后，下次 claim 按 1 计费且不误拆相册
        cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                     ratelimit={"tg_per_chat_per_min": 4, "tg_global_per_sec": 4})
        runtime = self.open_store(cfg=cfg)
        self.assertTrue(self.store.egress.bind(BOT, 0))
        msg_id, _ = self.store.insert_message(101, 502, body="[图片]" * 4 + " 配文", route_id=self.store.route_ids[101])
        mids = []
        for idx in range(4):
            mid = self.store.attach_media(
                msg_id, kind="image", ordinal=idx, state="stored",
                relative_path=f"media/sha256/00/{idx:064x}", bytes=10, sha256=f"{idx:064x}", mime="image/png",
            )
            mids.append(mid)
        anchor_id = self.store.enqueue(
            "send_anchor",
            {"media_ids": mids, "caption": "抬头\n配文", "fallback_text": "抬头\n[图片][图片][图片][图片] 配文",
             "_text_projected": True},
            message_id=msg_id,
        )
        # 首次 claim 后模拟 open_original 在 start() 前报 original_missing（attempts 仍为 0）
        job1, spec1 = runtime._claim_tg_job((101,), BOT)
        self.assertEqual(job1["id"], anchor_id)
        self.assertEqual(spec1["method"], "sendMediaGroup")
        with self.assertLogs("bridge", "WARNING"):
            runtime._fail_tg_job(job1, "original_missing", method=spec1["method"])
        self.assertEqual(self.store.db.execute("SELECT attempts, state FROM outbox WHERE id=?", (anchor_id,)).fetchone()[:],
                         (0, "pending"))

        # 调紧限流上限至 2（小于原相册 4 张），并预扣 1 单位，仅剩 1 单位额度
        runtime.cfg = Config(routes=list(ROUTES), dry_run=False, tg_token=f"{BOT}:synthetic",
                             ratelimit={"tg_per_chat_per_min": 2, "tg_global_per_sec": 2})
        self.store.db.execute(
            "INSERT INTO tg_egress_spend(bot_id, chat_id, priority, units, started_at) VALUES (?, ?, 0, 1, ?)",
            (BOT, CHAT, self.now),
        )
        claimed = runtime._claim_tg_job((101,), BOT)
        self.assertIsNotNone(claimed)
        job2, spec2 = claimed
        self.assertEqual(job2["id"], anchor_id)
        self.assertEqual(spec2["method"], "sendMessage")
        self.assertEqual(self.store.egress.held(job2)["units"], 1)
        # 不得误调 _split_unstarted_album 拆出 send_media
        self.assertEqual(self.store.db.execute(
            "SELECT count(*) FROM outbox WHERE kind='send_media' AND message_id=?", (msg_id,)
        ).fetchone()[0], 0)
        self.assertTrue(runtime._start_tg_job(job2))
        self.assertTrue(runtime._finish_tg_job(job2, spec2, {"message_id": 755, "topic": 7}))
        # 预扣 1 + 本次文本锚 1 == 2（而非 1 + 4 = 5）
        self.assertEqual(self.store.db.execute("SELECT sum(units) FROM tg_egress_spend").fetchone()[0], 2)
