"""Offline coverage for multi-route configuration, collection, and delivery."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import bridge
import delivery_ipc
import split_bridge
from reverse import ReverseDelivery, ReverseError
from storage import Storage, _SCHEMA_V1
from test_bridge import qq_event
from test_reverse import BOT, MEMBER, NOW, sent, update


def qq_text(route, text="QQ 正文"):
    return qq_event([{"type": "text", "data": {"text": text}}], group=route.qq_group_id)


def tg_text(route, now, *, topic=None, message_id=9, user=MEMBER):
    thread = route.tg_topic_live if topic is None else topic
    return update(message_id, now, chat=route.tg_chat_id, topic=thread or None, text="TG 正文",
                  **{"from": {"id": user, "is_bot": False, "first_name": "测试用户"}})


class TestRouteConfig(unittest.TestCase):
    def load(self, source):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "routes.toml"
            path.write_text('tg_token = "test"\n' + source, encoding="utf-8")
            return bridge.Config.load(path)

    def test_duplicate_qq_group_rejected_even_if_disabled(self):
        with self.assertRaisesRegex(ValueError, "qq_group_id.*重复.*101"):
            self.load("""
[[routes]]
qq_group_id = 101
tg_chat_id = -201

[[routes]]
qq_group_id = 101
tg_chat_id = -202
enabled = false
""")

    def test_invalid_direction_reports_route_and_value(self):
        with self.assertRaisesRegex(ValueError, "第 1 条.*direction.*invalid"):
            self.load('[[routes]]\nqq_group_id = 101\ntg_chat_id = -201\ndirection = "invalid"\n')

    def test_reverse_target_collision_rejected_in_both_orders(self):
        for first, second in (("both", "qq_to_tg"), ("qq_to_tg", "tg_to_qq")):
            with self.subTest(first=first, second=second):
                with self.assertRaisesRegex(ValueError, r"回传目标 .*\(-201, 12\).*冲突"):
                    self.load(f"""
[[routes]]
qq_group_id = 101
tg_chat_id = -201
tg_topic_live = 12
direction = "{first}"

[[routes]]
qq_group_id = 102
tg_chat_id = -201
tg_topic_live = 12
direction = "{second}"
""")

    def test_forward_only_routes_may_share_a_target(self):
        first = bridge.Route(101, -201, "qq_to_tg")
        second = bridge.Route(102, -201, "qq_to_tg")
        disabled = bridge.Route(103, -201, enabled=False)
        config = bridge.Config(routes=[first, second, disabled])
        self.assertEqual(config.qq_routes, {101: first, 102: second})
        self.assertEqual(config.tg_routes, {})

    def test_legacy_top_level_keys_create_one_both_route(self):
        config = self.load('qq_group_id = 101\ntg_chat_id = -201\nshow_sender = false\n')
        self.assertEqual(config.routes, [bridge.Route(101, -201, show_sender=False)])
        self.assertTrue(config.routes[0].allows_qq_to_tg)
        self.assertTrue(config.routes[0].allows_tg_to_qq)
        self.assertEqual(config.validate(), [])

    def test_explicit_routes_win_over_legacy_keys(self):
        with self.assertLogs("bridge", level="INFO") as logs:
            config = self.load("""
qq_group_id = 101
tg_chat_id = -201
qq_to_tg = false
tg_to_qq = false
show_sender = false

[[routes]]
qq_group_id = 102
tg_chat_id = -202
direction = " TG_TO_QQ "
tg_topic_live = 12
tg_topic_history = 13
backfill = false
""")
        route, = config.routes
        self.assertEqual(route, bridge.Route(102, -202, "tg_to_qq", 12, 13, backfill=False))
        self.assertFalse(route.allows_qq_to_tg)
        self.assertTrue(route.allows_tg_to_qq)
        self.assertIn("采用 [[routes]]", logs.output[0])


class TestRouteDelivery(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.now = NOW

    def make_bridge(self, *routes):
        config = bridge.Config(routes=list(routes), tg_token=f"{BOT}:synthetic", dry_run=False, split_tg_to_qq=True)
        store = Storage.open(self.root)
        self.addCleanup(store.close)
        runtime = bridge.Bridge(config, store, clock=lambda: self.now)
        runtime.onebot = SimpleNamespace(send_available=True, call=AsyncMock(return_value=sent(90)))
        runtime.tg = bridge.Telegram(config, None)
        runtime.tg.call = AsyncMock(return_value={"message_id": 10})
        return runtime

    def start_reverse(self, runtime):
        delivery = ReverseDelivery(runtime, runtime.onebot)
        self.assertTrue(delivery.bind(BOT))
        cursor = delivery.cursor(BOT)
        self.now += 2000
        return delivery, cursor

    async def test_two_routes_send_to_their_own_chats(self):
        first = bridge.Route(101, -201, tg_allowed_user_ids=[MEMBER])
        second = bridge.Route(102, -202, "qq_to_tg", show_sender=False)
        runtime = self.make_bridge(first, second)
        await runtime.on_onebot_event(qq_text(first, "甲群正文"))
        await runtime.on_onebot_event(qq_text(second, "乙群正文"))
        jobs = runtime.storage.db.execute("SELECT route_id FROM outbox ORDER BY id").fetchall()
        self.assertEqual([job["route_id"] for job in jobs], [
            runtime.storage.route_ids[route.qq_group_id] for route in (first, second)
        ])
        self.assertTrue(await runtime._send_next())
        self.assertTrue(await runtime._send_next())
        self.assertFalse(await runtime._send_next())
        sent = [call.kwargs for call in runtime.tg.call.await_args_list]
        self.assertEqual([(item["chat_id"], item["text"].partition("\n")[2]) for item in sent],
                         [(first.tg_chat_id, "甲群正文"), (second.tg_chat_id, "乙群正文")])
        self.assertIn("测试用户", sent[0]["text"].partition("\n")[0])
        self.assertNotIn("测试用户", sent[1]["text"].partition("\n")[0])
        delivery, cursor = self.start_reverse(runtime)
        self.assertEqual(delivery.ingest(BOT, cursor, [tg_text(first, self.now)])["queued"], 1)
        self.assertTrue(await delivery.step(first.qq_group_id))
        runtime.onebot.call.assert_awaited_once_with("send_group_msg", {
            "group_id": first.qq_group_id,
            "message": [{"type": "text", "data": {"text": "测试用户: TG 正文"}}],
        })

    async def test_qq_to_tg_route_archives_and_rejects_reverse_updates(self):
        route = bridge.Route(101, -201, "qq_to_tg")
        runtime = self.make_bridge(route)
        delivery = ReverseDelivery(runtime, runtime.onebot)
        self.assertFalse(delivery.bind(BOT))
        with self.assertRaisesRegex(ReverseError, "inactive_policy"):
            delivery.cursor(BOT)
        runtime.onebot.call.assert_not_awaited()
        await runtime.on_onebot_event(qq_text(route))
        self.assertEqual(runtime.storage.message_by_qq(route.qq_group_id, 1)["body"], "QQ 正文")
        self.assertEqual(runtime.storage.backlog_count(), 1)

    async def test_tg_to_qq_route_still_collects_when_started_alone(self):
        route = bridge.Route(101, -201, "tg_to_qq", show_sender=False, tg_allowed_user_ids=[MEMBER])
        config = bridge.Config(routes=[route], dry_run=False, storage={"root": self.root}, split_tg_to_qq=True)
        captured = asyncio.get_running_loop().create_future()

        async def receive(_, on_event, *, on_disconnect):
            await on_event(qq_text(route))
            captured.set_result(on_event.args[0])
            await asyncio.Future()

        send = AsyncMock(return_value=sent(90))
        with (patch.object(bridge.OneBot, "run", new=receive),
              patch.object(bridge.OneBot, "call", new=send),
              patch.object(bridge.OneBot, "send_available", new=True),
              patch.object(bridge, "now_ms", side_effect=lambda: self.now),
              patch.object(delivery_ipc, "listen_private", side_effect=lambda *a, **kw: nullcontext()),
              patch.object(bridge.Telegram, "call", new=AsyncMock()) as tg_call):
            task = asyncio.create_task(split_bridge.receive(config))
            try:
                runtime = await asyncio.wait_for(captured, timeout=2)
                self.assertEqual(runtime.storage.message_by_qq(route.qq_group_id, 1)["body"], "QQ 正文")
                self.assertEqual(runtime.storage.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 0)
                tg_call.assert_not_awaited()
                delivery, cursor = self.start_reverse(runtime)
                self.assertEqual(delivery.ingest(BOT, cursor, [tg_text(route, self.now)])["queued"], 1)
                self.assertTrue(await delivery.step(route.qq_group_id))
                send.assert_awaited_once_with("send_group_msg", {
                    "group_id": route.qq_group_id,
                    "message": [{"type": "text", "data": {"text": "TG 正文"}}],
                })
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_unknown_and_disabled_groups_leave_no_rows(self):
        active = bridge.Route(101, -201, tg_allowed_user_ids=[MEMBER])
        disabled = bridge.Route(102, -202, enabled=False)
        unknown = bridge.Route(103, -203)
        runtime = self.make_bridge(active, disabled)
        delivery, cursor = self.start_reverse(runtime)
        with self.assertLogs("bridge", level="DEBUG") as logs:
            for route in (disabled, unknown):
                await runtime.on_onebot_event(qq_text(route))
                await runtime.on_onebot_event(qq_text(route))
        filtered = delivery.ingest(BOT, cursor, [tg_text(route, self.now, message_id=i)
                                                for i, route in enumerate((disabled, unknown), 9)])
        self.assertEqual(filtered["filtered"], {"other_target": 2})
        self.assertEqual([record.levelname for record in logs.records], ["DEBUG", "DEBUG"])
        runtime.onebot.call.assert_not_awaited()
        self.assertEqual(runtime.storage.db.execute("SELECT count(*) FROM messages").fetchone()[0], 0)
        self.assertEqual(runtime.storage.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 0)
        self.assertFalse(await runtime._send_next())

    async def test_topics_isolate_sends_and_reverse_updates_in_one_chat(self):
        general = bridge.Route(101, -201, tg_allowed_user_ids=[MEMBER])
        topic = bridge.Route(102, -201, tg_topic_live=12, tg_topic_history=13, tg_allowed_user_ids=[MEMBER])
        runtime = self.make_bridge(general, topic)
        runtime.tg.call.side_effect = [{"message_id": 10}, {"message_id": 11}]
        await runtime.on_onebot_event(qq_text(general))
        await runtime.on_onebot_event(qq_text(topic))
        self.assertTrue(await runtime._send_next())
        self.assertTrue(await runtime._send_next())
        general_send, topic_send = runtime.tg.call.await_args_list
        self.assertNotIn("message_thread_id", general_send.kwargs)
        self.assertEqual(topic_send.kwargs["message_thread_id"], 12)
        self.assertEqual(topic_send.kwargs["chat_id"], topic.tg_chat_id)
        self.assertEqual(runtime.storage.msg_map_by_tg(topic.tg_chat_id, 11)["tg_topic_id"], 12)
        delivery, cursor = self.start_reverse(runtime)
        receipt = delivery.ingest(BOT, cursor, [tg_text(general, self.now),
                                               tg_text(topic, self.now, message_id=12),
                                               tg_text(topic, self.now, message_id=13, topic=13)])
        self.assertEqual((receipt["queued"], receipt["filtered"]), (2, {"other_target": 1}))
        self.assertTrue(await delivery.step(general.qq_group_id))
        self.assertTrue(await delivery.step(topic.qq_group_id))
        self.assertEqual([call.args[1]["group_id"] for call in runtime.onebot.call.await_args_list],
                         [general.qq_group_id, topic.qq_group_id])

    async def test_bot_and_mapped_mirror_are_not_bridged_back(self):
        route = bridge.Route(101, -201, tg_allowed_user_ids=[MEMBER])
        runtime = self.make_bridge(route)
        await runtime.on_onebot_event(qq_text(route))
        self.assertTrue(await runtime._send_next())
        delivery, cursor = self.start_reverse(runtime)
        receipt = delivery.ingest(BOT, cursor, [tg_text(route, self.now, user=BOT, message_id=8),
                                               tg_text(route, self.now, message_id=10)])
        self.assertEqual(receipt["filtered"], {"mapped_source": 1, "unauthorized_sender": 1})
        self.assertFalse(await delivery.step(route.qq_group_id))
        runtime.onebot.call.assert_not_awaited()
        self.assertEqual(delivery.ingest(BOT, delivery.cursor(BOT),
                                        [tg_text(route, self.now, message_id=11)])["queued"], 1)
        self.assertTrue(await delivery.step(route.qq_group_id))
        runtime.onebot.call.assert_awaited_once()

    async def test_active_send_on_one_route_does_not_block_another(self):
        first = bridge.Route(101, -201, "qq_to_tg")
        second = bridge.Route(102, -202, "qq_to_tg")
        runtime = self.make_bridge(first, second)
        sending_first = asyncio.Event()
        release_first = asyncio.Event()
        first_failed = asyncio.Event()
        second_sent = asyncio.Event()

        async def receive(_, on_event):
            await on_event(qq_text(first))
            await sending_first.wait()
            await on_event(qq_text(second))
            await asyncio.Future()

        async def send(_, method, **params):
            self.assertEqual(method, "sendMessage")
            if params["chat_id"] == first.tg_chat_id:
                sending_first.set()
                await release_first.wait()
                first_failed.set()
                raise TimeoutError
            self.assertEqual(params["chat_id"], second.tg_chat_id)
            second_sent.set()
            return {"message_id": 12}

        with (patch.object(bridge.OneBot, "run", new=receive),
              patch.object(bridge.Telegram, "call", new=send)):
            task = asyncio.create_task(runtime.run())
            try:
                await asyncio.wait_for(second_sent.wait(), timeout=2)
                self.assertEqual(runtime.storage.backlog_count(group_id=first.qq_group_id), 1)
                self.assertEqual(runtime.storage.backlog_count(group_id=second.qq_group_id), 0)
                self.assertIsNotNone(runtime.storage.msg_map_by_tg(second.tg_chat_id, 12))
                with self.assertLogs("bridge", level="WARNING") as logs:
                    release_first.set()
                    await asyncio.wait_for(first_failed.wait(), timeout=2)
                self.assertIn("TimeoutError", logs.output[0])
                self.assertEqual(runtime.storage.backlog_count(group_id=first.qq_group_id), 1)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_v1_jobs_are_migrated_with_their_original_destination(self):
        state = self.root / "state"
        state.mkdir()
        with closing(sqlite3.connect(state / "archive.sqlite3")) as db:
            db.executescript(_SCHEMA_V1 + "PRAGMA user_version = 1;")
            db.row_factory = sqlite3.Row
            old = Storage(db, None)
            route_id = old.set_route(101, -201)
            first, _ = old.insert_message(101, 1, route_id=route_id)
            second, _ = old.insert_message(102, 1)
            db.executemany("""
                INSERT INTO outbox(kind, payload_json, message_id, created_at)
                VALUES ('send_anchor', ?, ?, 0)
            """, [(json.dumps({"chat_id": chat, "text": "旧标题\n旧正文"}), row_id)
                  for chat, row_id in ((-201, first), (-202, second))])
            db.commit()

        runtime = self.make_bridge(bridge.Route(101, -203, tg_topic_live=12), bridge.Route(102, -204))
        self.assertTrue(await runtime._send_next())
        self.assertTrue(await runtime._send_next())
        self.assertEqual([call.kwargs for call in runtime.tg.call.await_args_list],
                         [{"chat_id": chat, "text": "旧标题\n旧正文"} for chat in (-201, -202)])
        self.assertEqual(runtime.storage.db.execute("PRAGMA user_version").fetchone()[0], 3)
        self.assertEqual(runtime.storage.db.execute("SELECT route_id FROM outbox ORDER BY id").fetchone()[0], route_id)
