"""Synthetic Telegram intake and QQ delivery with a private SQLite archive."""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import struct
import tempfile
import unittest
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import WSMsgType

import egress_ops
import reverse
import reverse_ipc
import split_bridge
from bridge import Bridge, Config, OneBot, OneBotUnavailable, Route, Telegram, TelegramError
from storage import Storage
from test_bridge import qq_event

BOT = 100091
GROUP = 100000101
CHAT = -1000000000101
TOPIC = 7
MEMBER = 42
NOW = 1_800_000_000_250


def route(**changes):
    return Route(**({"qq_group_id": GROUP, "tg_chat_id": CHAT, "tg_topic_live": TOPIC,
                     "direction": "tg_to_qq", "show_sender": False,
                     "tg_allowed_user_ids": [MEMBER]} | changes))


def config(**changes):
    return Config(**({"routes": [route()], "dry_run": False, "split_tg_to_qq": True,
                      "tg_bot_id": BOT} | changes))


def update(number, when=NOW + 1000, *, chat=CHAT, chat_type="supergroup", topic=TOPIC,
           user=MEMBER, bot=False, **changes):
    message = {"date": when // 1000, "message_id": number,
               "chat": {"id": chat, "type": chat_type},
               "from": {"id": user, "is_bot": bot, "first_name": "Synthetic Member"},
               "text": "synthetic message"}
    if topic is not None:
        message["message_thread_id"] = topic
    return {"update_id": number, "message": message | changes}


def sent(message_id, **fields):
    return {"status": "ok", "retcode": 0, "data": {"message_id": message_id} | fields}


class MemoryWriter:
    def __init__(self, reader, *, uid=None, drop_commit=False):
        self.reader = reader
        self.uid = os.geteuid() if uid is None else uid
        self.drop_commit = drop_commit
        self.closed = False

    def get_extra_info(self, name):
        return self if name == "socket" else None

    def getsockopt(self, *_):
        return struct.pack("iII", 1, self.uid, 1)

    def write(self, frame):
        if self.closed or self.drop_commit and "pending_offset" in json.loads(frame).get("result", {}):
            self.close()
            raise ConnectionResetError
        self.reader.feed_data(frame)

    async def drain(self):
        pass

    def close(self):
        if not self.closed:
            self.closed = True
            self.reader.feed_eof()

    async def wait_closed(self):
        pass


@asynccontextmanager
async def peer(server, **writer_options):
    client, collector = (asyncio.StreamReader(limit=reverse_ipc.FRAME_LIMIT) for _ in range(2))
    writer = MemoryWriter(collector)
    worker = asyncio.create_task(server.handle(collector, MemoryWriter(client, **writer_options)))
    try:
        yield client, writer
    finally:
        writer.close()
        await asyncio.wait_for(worker, 1)


class QQResultTest(unittest.TestCase):
    """LLBot 群消息 id 实测会是负数，不能让这种回执被当成“不确定”。"""

    def test_negative_message_id_confirms_without_storing_it(self):
        reply = {"status": "ok", "retcode": 0, "data": {"message_id": -911480163}, "message": "", "echo": "p"}
        self.assertEqual(reverse._qq_result(reply, GROUP), ("confirmed", None, None))

    def test_positive_message_id_is_kept(self):
        reply = {"status": "ok", "retcode": 0, "data": {"message_id": 252357961}}
        self.assertEqual(reverse._qq_result(reply, GROUP), ("confirmed", None, 252357961))

    def test_zero_missing_or_foreign_group_stays_uncertain(self):
        for reply in ({"status": "ok", "retcode": 0, "data": {"message_id": 0}},
                      {"status": "ok", "retcode": 0, "data": {}},
                      {"status": "ok", "retcode": 0, "data": {"message_id": True}},
                      {"status": "ok", "retcode": 0, "data": {"message_id": 17, "group_id": GROUP + 1}},
                      {"status": "ok", "retcode": 0, "data": {"message_id": 17, "message_type": "private"}},
                      {"status": "failed", "retcode": 500, "data": None}):
            self.assertEqual(reverse._qq_result(reply, GROUP), ("uncertain", "qq_unverified_response", None))

    def test_throttle_and_rejection_codes_are_classified(self):
        self.assertEqual(reverse._qq_result({"status": "failed", "retcode": 429, "data": None}, GROUP),
                         ("pending", "qq_throttled", None))
        self.assertEqual(reverse._qq_result({"status": "failed", "retcode": 1404, "data": None}, GROUP),
                         ("rejected", "qq_rejected", None))


class ReverseConfigTest(unittest.TestCase):
    def test_split_reverse_needs_explicit_switch_route_and_member_ids(self):
        accepted = config()
        self.assertIsNone(split_bridge.config_problem(accepted, is_sender=False))
        for cfg in (config(split_tg_to_qq=False), config(split_tg_to_qq=1),
                    config(routes=[route(tg_allowed_user_ids=[])]),
                    config(routes=[route(tg_chat_id=15)]),
                    config(tg_poll_timeout=True),
                    config(ratelimit={"qq_per_group_per_min": 0})):
            self.assertIsNotNone(split_bridge.config_problem(cfg, is_sender=False))
        for members in ([True], [0], [MEMBER, MEMBER], "42"):
            with self.assertRaises(ValueError):
                route(tg_allowed_user_ids=members)

    def test_wildcard_allow_list_accepts_every_human_sender(self):
        wildcard = route(tg_allowed_user_ids=["*"])
        self.assertTrue(wildcard.tg_allow_all_users)
        self.assertEqual(wildcard.tg_allowed_user_ids, ())
        self.assertTrue(wildcard.has_tg_senders)
        self.assertTrue(wildcard.allows_tg_user(MEMBER))
        self.assertTrue(wildcard.allows_tg_user(MEMBER + 10_000))
        self.assertIsNone(split_bridge.config_problem(config(routes=[wildcard]), is_sender=False))
        explicit = route(tg_allowed_user_ids=[MEMBER], tg_allow_all_users=True)
        self.assertTrue(explicit.allows_tg_user(MEMBER + 10_000))
        self.assertIsNone(split_bridge.config_problem(config(routes=[explicit]), is_sender=False))
        mixed = route(tg_allowed_user_ids=[MEMBER, "*"])
        self.assertEqual(mixed.tg_allowed_user_ids, (MEMBER,))
        self.assertTrue(mixed.tg_allow_all_users)
        narrow = route(tg_allowed_user_ids=[MEMBER])
        self.assertFalse(narrow.allows_tg_user(MEMBER + 1))
        for broken in (["**"], [MEMBER, "*", MEMBER], [{"id": MEMBER}]):
            with self.assertRaises(ValueError):
                route(tg_allowed_user_ids=broken)
        with self.assertRaises(ValueError):
            route(tg_allow_all_users="yes")
        self.assertNotEqual(reverse.policy_id(config(routes=[wildcard])),
                            reverse.policy_id(config(routes=[narrow])))

    def test_disabled_drafts_and_forward_only_do_not_activate_polling(self):
        cfg = config(routes=[route(direction="qq_to_tg"),
                             route(qq_group_id=GROUP + 1, enabled=False, tg_allowed_user_ids=[])])
        self.assertIsNone(split_bridge.config_problem(cfg, is_sender=False))
        self.assertEqual(reverse.enabled_routes(cfg), {})
        self.assertEqual(reverse.enabled_routes(config(dry_run=True)), {})

    def test_split_file_requires_explicit_direction(self):
        with tempfile.TemporaryDirectory(prefix="td-") as tmp:
            path = Path(tmp) / "synthetic.toml"
            path.write_text(f"split_tg_to_qq = true\n[[routes]]\nqq_group_id = {GROUP}\n"
                            f"tg_chat_id = {CHAT}\ntg_allowed_user_ids = [{MEMBER}]\n"
                            "[storage]\nroot = 'archive'\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "direction"):
                Config.load(path, load_tg_token=False, split_mode=True)

    def test_reverse_target_collisions_and_strict_unthreaded_target(self):
        with self.assertRaisesRegex(ValueError, "冲突"):
            config(routes=[route(), route(qq_group_id=GROUP + 1, direction="qq_to_tg")])
        other = route(qq_group_id=GROUP + 1, direction="qq_to_tg", tg_topic_live=12, tg_topic_history=TOPIC)
        self.assertIsNotNone(split_bridge.config_problem(config(routes=[route(), other]), is_sender=False))
        self.assertEqual(reverse._target(update(1, topic=None)["message"]), (CHAT, 0))
        self.assertIsNone(reverse._target(update(1, topic=0)["message"]))
        self.assertIsNone(reverse._target(update(1, topic=None, is_topic_message=True)["message"]))


class ReverseTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="td-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = NOW
        self.onebot = SimpleNamespace(send_available=True, call=AsyncMock(return_value=sent(91)))
        self.store = None
        self.addCleanup(self.close)
        self.open()

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None

    def open(self, cfg=None):
        self.close()
        self.cfg = cfg or config()
        self.store = Storage.open(self.root)
        self.bridge = Bridge(self.cfg, self.store, clock=lambda: self.now)
        self.reverse = reverse.ReverseDelivery(self.bridge, self.onebot)

    def start(self):
        self.assertTrue(self.reverse.bind(BOT))
        return self.reverse.cursor(BOT)

    def queue(self, *numbers):
        cursor = self.start()
        self.now += 1000
        return self.reverse.ingest(BOT, cursor, [update(number, self.now) for number in numbers])

    def jobs(self):
        return self.store.db.execute("SELECT * FROM qq_reverse_jobs ORDER BY id").fetchall()

    def test_batch_filters_exact_target_authorization_and_activation(self):
        cursor = self.start()
        self.now += 2000
        self.store.set_msg_map(GROUP + 1, 91, CHAT, 20, TOPIC)
        result = self.reverse.ingest(BOT, cursor, [
            update(25), update(14, chat=CHAT + 1), update(25), update(13, topic=TOPIC + 1),
            update(12, user=MEMBER + 1), update(11, chat_type="private", topic=None),
            update(10, NOW), update(20), update(15, forward_origin={"type": "user"}),
            update(16, user=BOT), update(17, sender_chat={"id": CHAT}),
            update(18, text="/synthetic"), update(19, text=None, photo=[{"file_id": "synthetic"}]),
            update(21, bot=True), {"update_id": 22, "channel_post": update(22)["message"]},
            {"update_id": 28, "edited_message": update(28)["message"]},
        ])
        self.assertEqual((result["queued"], result["duplicates"], result["pending_offset"]), (1, 1, 29))
        self.assertEqual(sum(result["filtered"].values()), 14)
        self.assertEqual([job["tg_message_id"] for job in self.jobs()], [25])
        self.assertEqual(self.reverse.cursor(BOT)["offset"], 29)
        cursor = self.reverse.cursor(BOT)
        proxies = [{"via_bot": {"id": BOT}}, {"sender_business_bot": {"id": BOT}},
                   {"business_connection_id": "synthetic"}, {"is_from_offline": True},
                   {"author_signature": "synthetic"}]
        result = self.reverse.ingest(BOT, cursor, [update(i, self.now, **flags) for i, flags in enumerate(proxies, 29)])
        self.assertEqual((result["queued"], result["filtered"]), (0, {"forward_or_proxy": len(proxies)}))

    def test_wildcard_route_accepts_strangers_but_still_rejects_bots(self):
        self.open(config(routes=[route(tg_allowed_user_ids=["*"])]))
        cursor = self.start()
        self.now += 1000
        result = self.reverse.ingest(BOT, cursor, [
            update(30, self.now, user=MEMBER + 500),
            update(31, self.now, user=MEMBER + 501),
            update(32, self.now, user=BOT),
            update(33, self.now, user=MEMBER + 502, bot=True),
        ])
        self.assertEqual(result["queued"], 2)
        self.assertEqual(result["filtered"], {"unauthorized_sender": 2})
        self.assertEqual([job["tg_sender_id"] for job in self.jobs()],
                         [MEMBER + 500, MEMBER + 501])
        self.assertTrue(all(job["tg_sender_id"] not in (BOT, MEMBER + 502) for job in self.jobs()))

    async def test_poller_uses_server_retry_minimum_without_network(self):
        telegram = SimpleNamespace(cfg=config(tg_token=f"{BOT}:synthetic"))
        for retry_after, delay in ((360, 360), (8.25, 8.25), (1, 3), (None, 3),
                                   (float("inf"), 3), (float("nan"), 3), (True, 3), ("360", 3), (-1, 3)):
            with self.subTest(retry_after=retry_after):
                error = TelegramError(429, {"parameters": {"retry_after": retry_after}})
                with (patch.object(reverse_ipc, "poll_owner", return_value=nullcontext()),
                      patch.object(reverse_ipc, "_poll_session", new=AsyncMock(side_effect=error)),
                      patch.object(reverse_ipc.asyncio, "sleep",
                                   new=AsyncMock(side_effect=asyncio.CancelledError)) as sleep):
                    with self.assertRaises(asyncio.CancelledError):
                        await reverse_ipc.run(telegram, self.root)
                    sleep.assert_awaited_once_with(delay)

    def test_invalid_or_full_batch_does_not_advance_offset(self):
        cursor = self.start()
        self.now += 1000
        for batch in ([update(1)] * (reverse.BATCH_LIMIT + 1), [update(1), {"update_id": True}],
                      [update(1), {"update_id": 2**63 - 1}]):
            with self.assertRaises(reverse.ReverseError):
                self.reverse.ingest(BOT, cursor, batch)
            self.assertEqual(self.reverse.cursor(BOT), cursor)
        with patch.object(reverse, "QUEUE_LIMIT", 1):
            with self.assertRaisesRegex(reverse.ReverseError, "queue_full"):
                self.reverse.ingest(BOT, cursor, [update(1), update(2)])
            self.assertEqual(self.jobs(), [])
            self.assertEqual(self.reverse.cursor(BOT), cursor)
            self.assertEqual(self.reverse.ingest(BOT, cursor, [update(1)])["pending_offset"], 2)
            self.assertEqual(self.reverse.ingest(BOT, self.reverse.cursor(BOT), [update(3, user=999)])
                             ["pending_offset"], 4)

    def test_metadata_is_bounded_and_only_text_is_saved(self):
        self.open(config(max_text=200, routes=[route(show_sender=True)]))
        cursor = self.start()
        self.now += 1000
        source = "a" * 400 + "private remainder"
        updates = [update(31, text=source, photo=[{"file_id": "unused blob"}],
                          caption="unused caption", reply_to_message=update(5)["message"],
                          quote={"text": "x" * 2000 + "discard tail"},
                          entities=[{"type": "text_link", "offset": i, "length": 1,
                                     "url": f"https://example.invalid/{i}"} for i in range(9)]
                          + [{"type": "text_link", "offset": 0, "length": 1,
                              "url": "https://user@example.invalid/hidden"}])]
        self.reverse.ingest(BOT, cursor, updates)
        job = self.jobs()[0]
        self.assertEqual(len(job["body"]), 200)
        self.assertNotIn("private remainder", job["body"])
        meta = json.loads(job["metadata_json"])
        self.assertEqual((len(meta["links"]), len(meta["reply"]["quote"])), (8, 1024))
        self.assertNotIn("unused", job["metadata_json"])

    def test_reclaimed_route_rechecks_saved_scene_and_sender(self):
        self.queue(31)
        self.store.db.execute("""
            CREATE TRIGGER miss_revocation BEFORE UPDATE OF state ON qq_reverse_jobs
            WHEN NEW.state = 'cancelled' BEGIN SELECT RAISE(IGNORE); END
        """)
        self.now += 1000
        self.open(config(routes=[route(tg_topic_live=TOPIC + 1)]))
        self.store.db.execute("DROP TRIGGER miss_revocation")
        self.start()
        self.assertIsNone(self.reverse._start(GROUP))
        self.assertEqual(self.jobs()[0]["state"], "cancelled")

    def test_cursor_requires_a_committed_activation_for_each_route(self):
        self.assertTrue(self.reverse.bind(BOT))
        self.store.db.execute("""
            CREATE TRIGGER miss_cutoff BEFORE UPDATE ON tg_reverse_routes BEGIN SELECT RAISE(IGNORE); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.reverse.cursor(BOT)
        self.assertEqual(self.store.db.execute("SELECT pending_offset FROM tg_reverse_poll").fetchone()[0], 0)

    def test_rollback_and_restart_keep_offset_and_dedup_in_lockstep(self):
        cursor = self.start()
        self.now += 1000
        self.store.db.execute("""
            CREATE TRIGGER fail_second BEFORE INSERT ON qq_reverse_jobs
            WHEN NEW.tg_message_id = 51 BEGIN SELECT RAISE(ABORT, 'synthetic'); END
        """)
        batch = [update(51, self.now), update(50, self.now)]
        with self.assertRaises(sqlite3.IntegrityError):
            self.reverse.ingest(BOT, cursor, batch)
        self.assertEqual(self.jobs(), [])
        self.assertEqual(self.reverse.cursor(BOT), cursor)
        self.store.db.execute("DROP TRIGGER fail_second")
        self.reverse.ingest(BOT, cursor, batch)
        self.open()
        cursor = self.start()
        self.assertEqual(cursor["offset"], 52)
        accepted = self.reverse.ingest(BOT, cursor, batch + [update(59, self.now, user=999)])
        self.assertEqual((accepted["duplicates"], accepted["acknowledged_offset"], accepted["pending_offset"]),
                         (2, 52, 60))
        self.assertEqual(len(self.jobs()), 2)

    def test_expired_offset_allows_lower_id_but_not_old_or_committed_messages(self):
        self.queue(1200)
        self.now += reverse.OFFSET_TTL_MS
        self.open()
        cursor = self.start()
        self.assertEqual(cursor, {"epoch": 2, "offset": 0})
        fresh = update(4, self.now - 1000)
        replay = update(6, self.now - 1000, message_id=1200)
        result = self.reverse.ingest(BOT, cursor, [update(3), replay, fresh])
        self.assertEqual((result["queued"], result["duplicates"], result["pending_offset"]), (1, 1, 7))
        self.assertEqual([job["tg_message_id"] for job in self.jobs()], [1200, 4])

    def test_changed_policy_retires_pending_and_requires_a_new_cutoff(self):
        self.queue(31)
        self.now += 1000
        self.open(config(routes=[route(tg_allowed_user_ids=[MEMBER, MEMBER + 1])]))
        self.assertEqual(self.jobs()[0]["state"], "cancelled")
        cursor = self.start()
        result = self.reverse.ingest(BOT, cursor, [update(32, self.now, user=MEMBER + 1)])
        self.assertEqual(result["queued"], 0)
        self.now += 1000
        result = self.reverse.ingest(BOT, self.reverse.cursor(BOT), [update(33, self.now, user=MEMBER + 1)])
        self.assertEqual(result["queued"], 1)

    async def test_reverse_only_still_archives_qq_and_dry_run_keeps_pending(self):
        self.queue(31)
        await self.bridge.on_onebot_event(qq_event([{"type": "text", "data": {"text": "qq archive"}}],
                                                   group=GROUP))
        self.assertIsNotNone(self.store.message_by_qq(GROUP, 1))
        self.assertEqual(self.store.backlog_count(), 0)
        self.open(config(dry_run=True))
        self.assertFalse(await self.reverse.step(GROUP))
        self.assertFalse(self.reverse.bind(BOT))
        self.onebot.call.assert_not_awaited()
        self.assertEqual(self.jobs()[0]["state"], "pending")

    async def test_wrong_configured_bot_leaves_existing_pending_intact(self):
        self.queue(31)
        self.open(config(tg_bot_id=BOT + 1))
        self.assertFalse(self.reverse.bind(BOT + 1))
        self.assertFalse(await self.reverse.step(GROUP))
        self.onebot.call.assert_not_awaited()
        self.open()
        self.assertTrue(await self.reverse.step(GROUP))

    async def test_both_route_ignores_onebot_self_messages_and_scene_mappings(self):
        self.open(config(routes=[route(direction="both")]))
        self.store.set_msg_map(GROUP, 2, CHAT, 99, TOPIC, relation="reverse")
        message = [{"type": "text", "data": {"text": "synthetic QQ"}}]
        own = qq_event(message, group=GROUP)
        self.assertFalse(await self.bridge.on_onebot_event(own | {"self_id": own["user_id"]}))
        self.assertFalse(await self.bridge.on_onebot_event(qq_event(message, group=GROUP, msg_id=2)))
        self.assertTrue(await self.bridge.on_onebot_event(qq_event(message, group=GROUP, msg_id=3)))
        self.assertEqual(self.store.backlog_count(), 1)

    async def test_reply_metadata_and_confirmed_mapping_are_scoped_to_the_group(self):
        self.open(config(routes=[route(direction="both")], tg_token=f"{BOT}:synthetic"))
        self.store.set_msg_map(GROUP + 1, 91, CHAT, 16, TOPIC)
        self.bridge.tg = SimpleNamespace(call=AsyncMock(return_value={
            "message_id": 17, "chat": {"id": CHAT}, "message_thread_id": TOPIC,
        }))
        await self.bridge.on_onebot_event(qq_event([{"type": "text", "data": {"text": "confirmed"}}],
                                                   group=GROUP, msg_id=97))
        self.assertTrue(await self.bridge._send_next(GROUP))
        cursor = self.start()
        self.now += 1000
        batch = [update(number, self.now, reply_to_message=update(parent, user=BOT, bot=True)["message"],
                        quote={"text": "synthetic quote", "untrusted": "discard"},
                        text="example", entities=[{"type": "text_link", "offset": 0, "length": 7,
                                                  "url": "https://example.invalid/link"}])
                 for number, parent in ((31, 15), (32, 16), (33, 17))]
        self.reverse.ingest(BOT, cursor, batch)
        meta = [json.loads(job["metadata_json"]) for job in self.jobs()]
        self.assertEqual([item["reply"].get("qq_message_id") for item in meta], [None, None, 97])
        self.assertEqual(meta[0], {"links": ["https://example.invalid/link"],
                                  "reply": {"message_id": 15, "quote": "synthetic quote", "sender_id": BOT,
                                            "is_bot": True}})
        self.assertFalse(await self.reverse.step(GROUP))
        self.now += 3_000
        self.assertTrue(await self.reverse.step(GROUP))
        self.onebot.call.assert_awaited_once()
        self.assertEqual(self.onebot.call.await_args.args, ("send_group_msg", {
            "group_id": GROUP, "message": [{"type": "text", "data": {"text": "[引用] synthetic quote\nexample"}}],
        }))
        mapping = self.store.msg_map_by_tg(CHAT, 31)
        self.assertEqual((mapping["group_id"], mapping["qq_message_id"], mapping["tg_topic_id"],
                          mapping["relation"]), (GROUP, 91, TOPIC, "reverse"))
        self.open()
        self.assertFalse(await self.reverse.step(GROUP))
        self.assertEqual(self.jobs()[0]["state"], "confirmed")
        self.onebot.call.assert_awaited_once()

    async def test_offline_known_transient_and_timeout_use_different_states(self):
        self.queue(31, 32)
        self.onebot.send_available = False
        self.assertFalse(await self.reverse.step(GROUP))
        self.onebot.call.assert_not_awaited()
        self.onebot.send_available = True
        self.onebot.call.side_effect = [{"status": "failed", "retcode": 429}, TimeoutError(), sent(92)]
        self.assertTrue(await self.reverse.step(GROUP))
        self.assertEqual((self.jobs()[0]["state"], self.jobs()[0]["reason"]), ("pending", "qq_throttled"))
        self.open()
        self.assertFalse(await self.reverse.step(GROUP))
        self.now += 6000
        self.assertTrue(await self.reverse.step(GROUP))
        first = self.jobs()[0]
        self.assertEqual((first["state"], first["reason"], first["attempts"]), ("uncertain", "qq_timeout", 2))
        self.assertIsNone(self.store.msg_map_by_tg(CHAT, 31))
        self.open()
        self.now += 60_000
        self.assertFalse(await self.reverse.step(GROUP))
        status = self.reverse.request({"op": "reverse-status", "group": GROUP})
        guard = {"op": "reverse-resume", "group": GROUP, "bot_id": BOT, "revision": status["gate"]["revision"]}
        with self.assertRaises(ValueError):
            self.reverse.request(guard | {"bot_id": BOT + 1})
        self.reverse.request(guard)
        with self.assertRaises(ValueError):
            self.reverse.request(guard)
        self.assertTrue(await self.reverse.step(GROUP))
        self.assertEqual([job["state"] for job in self.jobs()], ["uncertain", "confirmed"])

    async def test_uncommitted_confirmation_becomes_uncertain_at_startup(self):
        self.queue(31)
        with patch.object(self.reverse, "_finish", side_effect=sqlite3.OperationalError):
            with self.assertRaises(sqlite3.OperationalError):
                await self.reverse.step(GROUP)
        self.assertEqual(self.jobs()[0]["state"], "sending")
        self.open()
        self.assertEqual((self.jobs()[0]["state"], self.jobs()[0]["reason"]), ("uncertain", "collector_restart"))
        self.assertFalse(await self.reverse.step(GROUP))
        self.assertIsNone(self.store.msg_map_by_tg(CHAT, 31))
        self.onebot.call.assert_awaited_once()

    async def test_transport_failure_and_strict_confirmation(self):
        for invalid in (sent(0), sent(True), sent("91"), sent(91, group_id=GROUP + 1),
                        sent(91) | {"status": "failed"}, sent(91) | {"retcode": False},
                        {"status": "failed", "retcode": 1200}, {"status": "async", "retcode": 1}):
            self.assertEqual(reverse._qq_result(invalid, GROUP)[0], "uncertain")
        self.assertEqual(reverse._qq_result({"status": "failed", "retcode": 103}, GROUP)[0], "rejected")
        self.queue(31)
        self.onebot.call.side_effect = [OneBotUnavailable(), ConnectionResetError()]
        self.assertTrue(await self.reverse.step(GROUP))
        self.assertEqual((self.jobs()[0]["state"], self.jobs()[0]["attempts"]), ("pending", 0))
        self.now += 6000
        self.assertTrue(await self.reverse.step(GROUP))
        job = self.jobs()[0]
        self.assertEqual((job["state"], job["reason"], job["attempts"]), ("uncertain", "qq_transport", 1))
        close = {"op": "reverse-close", "job": job["id"], "group": GROUP, "bot_id": BOT, "revision": job["revision"]}
        with self.assertRaises(ValueError):
            self.reverse.request(close | {"op": "reverse-retry"})
        self.assertEqual(self.reverse.request(close)["job"]["state"], "closed")
        self.assertIsNone(self.store.msg_map_by_tg(CHAT, 31))

    async def test_duplicate_message_id_confirms_without_pausing_the_group(self):
        # LLBot 连续发送时偶尔把上一条的 message_id 再回一次；此时消息本身已发出，
        # 不能因为 id 撞车把整个群的反向闸门暂停，也不能改掉既有 scene。
        self.store.set_msg_map(GROUP, 252357961, CHAT, 20, None, relation="anchor")
        self.queue(31)
        self.onebot.call.return_value = sent(252357961)
        self.assertTrue(await self.reverse.step(GROUP))
        job = self.jobs()[0]
        self.assertEqual((job["state"], job["reason"], job["qq_message_id"]),
                         ("confirmed", "mapping_conflict", None))
        gate = self.store.db.execute(
            "SELECT paused_reason FROM qq_reverse_groups WHERE group_id = ?", (GROUP,)).fetchone()
        self.assertIsNone(gate["paused_reason"])
        self.assertIsNone(self.store.msg_map_by_tg(CHAT, 31))
        kept = self.store.msg_map_by_tg(CHAT, 20)
        self.assertEqual((kept["qq_message_id"], kept["relation"]), (252357961, "anchor"))

    async def test_negative_message_id_confirms_without_pausing_the_group(self):
        # LLBot 对群消息常返回负 id（QQ 内部 int64），旧表约束让这种发送只能落成 uncertain。
        self.queue(31, 32)
        self.onebot.call.return_value = sent(-1257325342)
        self.assertTrue(await self.reverse.step(GROUP))
        job = self.jobs()[0]
        self.assertEqual((job["state"], job["reason"], job["qq_message_id"]), ("confirmed", None, None))
        self.assertIsNone(self.store.db.execute(
            "SELECT paused_reason FROM qq_reverse_groups WHERE group_id = ?", (GROUP,)).fetchone()["paused_reason"])
        self.assertIsNone(self.store.msg_map_by_tg(CHAT, 31))
        self.now += 6000
        self.onebot.call.return_value = sent(414141)
        self.assertTrue(await self.reverse.step(GROUP))
        self.assertEqual([j["state"] for j in self.jobs()], ["confirmed", "confirmed"])

    async def test_oversized_message_id_is_unverified_instead_of_overflowing(self):
        # 超过 int64 的 id 绑参会抛 OverflowError，绕过所有 sqlite 异常处理把整组投递打死。
        self.queue(31)
        self.onebot.call.return_value = sent(2 ** 63)
        self.assertTrue(await self.reverse.step(GROUP))
        job = self.jobs()[0]
        self.assertEqual((job["state"], job["reason"]), ("uncertain", "qq_unverified_response"))

    async def test_legacy_jobs_check_is_rebuilt_and_rows_survive(self):
        self.queue(31, 32)
        self.onebot.call.return_value = sent(414141)
        await self.reverse.step(GROUP)
        legacy = next(statement for statement in reverse._SCHEMA.split(";")
                      if "CREATE TABLE IF NOT EXISTS qq_reverse_jobs" in statement)
        legacy = legacy.replace("CHECK (state = 'confirmed' OR qq_message_id IS NULL),",
                                "CHECK ((state = 'confirmed') = (qq_message_id IS NOT NULL)),")
        legacy = legacy.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE")
        with self.store.transaction():
            rows = [dict(row) for row in self.store.db.execute("SELECT * FROM qq_reverse_jobs")]
            self.store.db.execute("DROP TABLE qq_reverse_jobs")
            self.store.db.execute(legacy)
            for row in rows:
                self.store.db.execute(
                    f"INSERT INTO qq_reverse_jobs ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})",
                    tuple(row.values()))
        self.assertIn("(state = 'confirmed') = ",
                      self.store.db.execute(
                          "SELECT sql FROM sqlite_master WHERE name = 'qq_reverse_jobs'").fetchone()[0])
        self.open()
        rebuilt = self.store.db.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'qq_reverse_jobs'").fetchone()[0]
        self.assertNotIn("(state = 'confirmed') = ", rebuilt)
        self.assertEqual([j["id"] for j in self.jobs()], [1, 2])
        self.assertEqual((self.jobs()[0]["state"], self.jobs()[0]["qq_message_id"]), ("confirmed", 414141))
        self.assertEqual(self.store.db.execute(
            "SELECT count(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'qq_reverse_jobs'"
        ).fetchone()[0], 5)
        # 第二次启动不得再重建
        self.open()
        self.assertNotIn("qq_reverse_jobs_rebuilt",
                         [row[0] for row in self.store.db.execute(
                             "SELECT name FROM sqlite_master WHERE type = 'table'")])

    def test_legacy_rebuild_on_empty_table(self):
        legacy = next(statement for statement in reverse._SCHEMA.split(";")
                      if "CREATE TABLE IF NOT EXISTS qq_reverse_jobs" in statement)
        legacy = legacy.replace("CHECK (state = 'confirmed' OR qq_message_id IS NULL),",
                                "CHECK ((state = 'confirmed') = (qq_message_id IS NOT NULL)),")
        legacy = legacy.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE")
        with self.store.transaction():
            self.store.db.execute("DROP TABLE qq_reverse_jobs")
            self.store.db.execute(legacy)
        self.open()
        self.assertEqual(self.jobs(), [])
        self.assertNotIn("(state = 'confirmed') = ", self.store.db.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'qq_reverse_jobs'").fetchone()[0])

    async def test_one_operator_retry_for_known_throttle_exhaustion(self):
        self.open(config(outbox={"max_retry": 0}))
        self.queue(31)
        self.onebot.call.return_value = {"status": "failed", "retcode": 429}
        await self.reverse.step(GROUP)
        job = self.jobs()[0]
        self.assertEqual((job["state"], job["reason"]), ("rejected", "qq_retry_exhausted"))
        recovery = {"op": "reverse-retry", "group": GROUP, "bot_id": BOT, "job": job["id"], "revision": job["revision"]}
        with self.assertRaises(ValueError):
            self.reverse.request(recovery | {"group": GROUP + 1})
        self.reverse.request(recovery)
        self.assertFalse(await self.reverse.step(GROUP))
        self.now += 6000
        await self.reverse.step(GROUP)
        with self.assertRaises(ValueError):
            self.reverse.request(recovery | {"revision": self.jobs()[0]["revision"]})
        self.assertEqual(self.onebot.call.await_count, 2)

    def hello(self):
        return {"op": "hello", "version": reverse_ipc.VERSION, "bot_id": BOT,
                "policy": reverse.policy_id(self.cfg)}

    async def response(self, connection, request):
        reader, writer = connection
        writer.write((json.dumps(request) + "\n").encode())
        return await asyncio.wait_for(reader.readline(), 1)

    async def test_private_protocol_rejects_concurrency_mismatch_and_generic_actions(self):
        server = reverse_ipc.PollServer(self.reverse)
        async with peer(server, uid=os.geteuid() + 1) as denied:
            self.assertEqual(await self.response(denied, self.hello()), b"")
        async with peer(server) as mismatch:
            response = await self.response(mismatch, self.hello() | {"policy": "other"})
            self.assertEqual(json.loads(response), {"ok": False, "error": "incompatible_poller"})
        async with peer(server) as first:
            self.assertEqual(await reverse_ipc._rpc(*first, **self.hello()), {})
            async with peer(server) as second:
                self.assertEqual(json.loads(await self.response(second, self.hello()))["error"], "poller_in_use")
            self.assertEqual(json.loads(await self.response(first, {"op": "send_group_msg", "group": GROUP}))
                             ["error"], "invalid_poll_request")
        ops = egress_ops.Operations(self.bridge, self.onebot, qq_delivery=self.reverse)
        async with peer(ops) as connection:
            reply = json.loads(await self.response(connection, {"op": "send_group_msg", "group": GROUP}))
            self.assertEqual(reply, {"ok": False, "error": "invalid_request"})
        self.onebot.call.assert_not_awaited()
        self.assertEqual(self.jobs(), [])

    async def test_poll_session_expiry_rolls_back_late_batch(self):
        server = reverse_ipc.PollServer(self.reverse)
        async with peer(server) as connection:
            await reverse_ipc._rpc(*connection, **self.hello())
            cursor = await reverse_ipc._rpc(*connection, op="cursor")
            self.now += (reverse_ipc.POLL_IDLE + 1) * 1000
            reply = json.loads(await self.response(connection, {"op": "batch", "epoch": cursor["epoch"],
                                                               "offset": cursor["offset"], "updates": [update(31)]}))
            self.assertEqual(reply, {"ok": False, "error": "stale_cursor"})
        self.assertEqual(self.jobs(), [])
        self.assertEqual(self.reverse.cursor(BOT)["offset"], 0)

    async def test_split_dry_poll_is_inactive_without_bot_calls(self):
        with (patch.object(Telegram, "call", new_callable=AsyncMock) as call,
              patch.object(reverse_ipc, "poll_owner") as owner):
            await split_bridge.send(config(dry_run=True, storage={"root": self.root}))
            await reverse_ipc.run(Telegram(config(dry_run=True), None), self.root)
        call.assert_not_awaited()
        owner.assert_not_called()

    async def test_fake_poll_rollbacks_lost_reply_restart_and_qq_echo(self):
        self.start()
        self.now += 1000
        updates = [update(30, NOW), update(31, self.now), update(32, self.now, bot=True)]
        offsets = []

        async def telegram(method, *, offset, **params):
            self.assertEqual(method, "getUpdates")
            self.assertEqual(params["allowed_updates"], ["message"])
            self.assertEqual(params["limit"], reverse.BATCH_LIMIT)
            self.assertEqual(params["result_limit"], reverse_ipc.RESULT_LIMIT)
            offsets.append(offset)
            updates[:] = [item for item in updates if item["update_id"] >= offset]
            return updates[:]

        tg = SimpleNamespace(cfg=self.cfg, call=telegram)
        server = reverse_ipc.PollServer(self.reverse)
        self.store.db.execute("""
            CREATE TRIGGER fail_offset BEFORE UPDATE OF pending_offset ON tg_reverse_poll
            BEGIN SELECT RAISE(ABORT, 'synthetic'); END
        """)
        with patch.object(reverse_ipc, "now_ms", lambda: self.now):
            async with peer(server) as connection:
                await reverse_ipc._rpc(*connection, **self.hello())
                with self.assertRaisesRegex(reverse.ReverseError, "collector_rejected"):
                    await reverse_ipc.poll_once(tg, *connection)
            self.assertEqual(self.jobs(), [])
            self.assertEqual(self.reverse.cursor(BOT)["offset"], 0)
            self.store.db.execute("DROP TRIGGER fail_offset")
            async with peer(server, drop_commit=True) as connection:
                await reverse_ipc._rpc(*connection, **self.hello())
                with self.assertRaises(EOFError):
                    await reverse_ipc.poll_once(tg, *connection)
            self.assertEqual([job["tg_message_id"] for job in self.jobs()], [31])
            self.assertEqual(offsets, [0, 0])
            self.open()
            async with peer(reverse_ipc.PollServer(self.reverse)) as connection:
                await reverse_ipc._rpc(*connection, **self.hello())
                result = await reverse_ipc.poll_once(tg, *connection)
            self.assertEqual((result["queued"], result["acknowledged_offset"], offsets), (0, 33, [0, 0, 33]))
            self.assertEqual(updates, [])

        incoming, requests = asyncio.Queue(), asyncio.Queue()
        connected, archived = asyncio.Event(), asyncio.Event()
        heartbeat = asyncio.Event()

        class FakeWS:
            closed = False

            async def send_json(self, data):
                requests.put_nowait(data)

            async def __aiter__(self):
                while True:
                    data = await incoming.get()
                    yield SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(data))

        @asynccontextmanager
        async def connect(*_, **__):
            connected.set()
            yield FakeWS()

        async def live(event):
            if event["post_type"] == "meta_event":
                heartbeat.set()
            elif await self.bridge.on_onebot_event(event):
                archived.set()

        client = OneBot(self.cfg, SimpleNamespace(ws_connect=connect))
        self.reverse.onebot = client
        self.addAsyncCleanup(self.stop_task, asyncio.create_task(client.run(live)))
        await asyncio.wait_for(connected.wait(), 1)
        health = {"post_type": "meta_event", "meta_event_type": "heartbeat"}
        incoming.put_nowait(health | {"status": {"online": False, "good": True}})
        await asyncio.wait_for(heartbeat.wait(), 1)
        self.assertFalse(await self.reverse.step(GROUP))
        self.assertTrue(requests.empty())
        heartbeat.clear()
        incoming.put_nowait(health | {"status": {"online": True, "good": True}})
        await asyncio.wait_for(heartbeat.wait(), 1)
        delivering = asyncio.create_task(self.reverse.step(GROUP))
        self.addAsyncCleanup(self.stop_task, delivering)
        request = await asyncio.wait_for(requests.get(), 1)
        self.assertEqual(request["action"], "send_group_msg")
        self.assertEqual(request["params"]["group_id"], GROUP)
        incoming.put_nowait(qq_event([{"type": "text", "data": {"text": "archived during send"}}], group=GROUP))
        await asyncio.wait_for(archived.wait(), 1)
        self.assertFalse(delivering.done())
        incoming.put_nowait(sent(99, group_id=GROUP) | {"echo": request["echo"]})
        self.assertTrue(await asyncio.wait_for(delivering, 1))
        self.assertEqual(self.jobs()[0]["state"], "confirmed")
        self.open()
        self.now += 60_000
        self.reverse.onebot = client
        self.assertFalse(await self.reverse.step(GROUP))
        self.assertTrue(requests.empty())

    @staticmethod
    async def stop_task(task):
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


class ReverseResponseTest(unittest.IsolatedAsyncioTestCase):
    async def test_bounded_http_stream_stops_before_reading_whole_response(self):
        consumed = []

        class Response:
            status = 200
            content_length = None

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                pass

            async def iter_chunked(self, _):
                for count in range(3):
                    consumed.append(count)
                    yield b" " * 8

        response = Response()
        response.content = response
        telegram = Telegram(config(), SimpleNamespace(post=lambda *_, **__: response))
        with self.assertRaises(TelegramError):
            await telegram.call("getUpdates", result_limit=10)
        self.assertEqual(consumed, [0, 1])
