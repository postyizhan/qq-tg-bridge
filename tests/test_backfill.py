"""Synthetic LLBot pages, a real SQLite archive, and private history control."""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import struct
import tempfile
import unittest
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import WSMsgType

import backfill
import split_bridge
from bridge import Bridge, Config, OneBot, Route
from receive_health import ReceiveHealth
from storage import Storage

GROUP = 601
OTHER = 602
CHAT = -701
BASE = 1735689600


def row(seq, second=None, *, group=GROUP, message_id=None, body="synthetic history"):
    return dict(group_id=group, message_type="group", message_seq=seq,
                message_id=seq if message_id is None else message_id, user_id=801,
                time=BASE + (seq if second is None else second),
                sender={"nickname": "fixture"},
                message=[{"type": "text", "data": {"text": body}}])


def response(*rows):
    return {"retcode": 0, "data": {"messages": list(rows)}}


def command(op, group=GROUP, **fields):
    return {"version": 1, "op": op, "group": group, **fields}


class BackfillTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="qb-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "archive"
        self.tick = 0
        self.wall = BASE * 1000 + 100_000
        for attr, fn in (("monotonic", lambda: self.tick), ("now_ms", lambda: self.wall)):
            mocking = patch.object(backfill, attr, side_effect=fn)
            mocking.start()
            self.addCleanup(mocking.stop)
        self.settings = {"backfill_page_size": 3}
        self.routes = [Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7, tg_topic_history=17)]
        self.dry_run = False
        self.api = SimpleNamespace(call=AsyncMock())
        self.store = None
        self.addCleanup(self.close)
        self.reopen()

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None

    def reopen(self):
        self.close()
        self.store = Storage.open(self.root)
        self.bridge = Bridge(Config(routes=self.routes, dry_run=self.dry_run, max_text=200,
                                    archive=self.settings), self.store)
        self.history = backfill.Backfill(self.bridge, self.api)

    def query(self, sql):
        return [tuple(r) for r in self.store.db.execute(sql)]

    def start(self, **fields):
        return self.history.request(command("start", **fields))

    def status(self, group=GROUP, **fields):
        return self.history.request(command("status", group, **fields))

    async def step(self):
        self.tick += 100
        return await self.history.step()

    async def live(self, seq, **kwargs):
        return await self.bridge.on_onebot_event(row(seq, **kwargs) | {"post_type": "message"})

    async def test_manual_pages_overlap_live_and_use_exact_llbot_parameters(self):
        self.assertTrue(await self.live(9))
        before = self.query("SELECT * FROM outbox")
        self.start(limit=4, max_pages=5)
        # A page can repeat the anchor or another already traversed row.
        self.api.call.side_effect = [response(row(8), row(10), row(9)),
                                     response(row(8), row(7), row(6))]
        await self.step()
        self.assertEqual(self.status()["archived_count"], 2)
        self.assertEqual(self.status()["oldest_seq"], 8)
        await self.step()
        self.assertEqual(self.status()["reason"], "limit")
        self.assertEqual(self.status()["archived_count"], 4)
        self.assertEqual([(args[0], args[1]) for args, _ in self.api.call.call_args_list],
                         [("get_group_msg_history", {"group_id": GROUP, "count": 3}),
                          ("get_group_msg_history", {"group_id": GROUP, "count": 3, "message_seq": 8})])
        self.assertEqual(self.query("SELECT qq_message_id, source_at, time_origin, is_backfill "
                                    "FROM messages ORDER BY qq_message_id"),
                         [(n, (BASE + n) * 1000, "qq", int(n != 9)) for n in (6, 7, 8, 9, 10)])
        self.assertEqual(len(self.store.search("synthetic history")), 5)
        self.assertEqual(self.query("SELECT * FROM outbox"), before)
        key = self.store.search(group_id=GROUP)[0]["archive_key"]
        self.assertFalse(await self.live(10))
        self.assertEqual(self.store.search(group_id=GROUP)[0]["archive_key"], key)

    async def test_both_limits_and_unsorted_page_filter(self):
        self.start(since="2025-01-01T08:00:08+08:00", limit=10, max_pages=5)
        self.api.call.side_effect = [response(row(7), row(9), row(8)), response()]
        await self.step()
        self.assertEqual(self.status()["state"], "pending")
        await self.step()
        self.assertEqual(self.status()["reason"], "empty_page")
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(8,), (9,)])

    async def test_since_limit_scans_past_older_page_using_anchor(self):
        self.start(since="2025-01-01T00:00:05+00:00", limit=3, max_pages=5)
        self.api.call.side_effect = [
            response(row(12, 10), row(11, 7), row(10, 4)),
            response(row(10, 4), row(9, 6), row(8, 3)),
        ]
        await self.step()
        self.assertEqual((self.status()["state"], self.status()["oldest_seq"]), ("pending", 10))
        self.reopen()
        await self.step()
        self.assertEqual((self.status()["reason"], self.status()["pages"]), ("limit", 2))
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(9,), (11,), (12,)])
        self.assertEqual(self.api.call.call_args.args,
                         ("get_group_msg_history", {"group_id": GROUP, "count": 3, "message_seq": 10}))
        self.assertFalse(await self.step())

    async def test_single_row_config_and_conflicting_echoed_anchor(self):
        self.settings["backfill_page_size"] = 1
        self.reopen()
        self.start(limit=2)
        self.api.call.return_value = response(row(7))
        await self.step()
        self.assertEqual(self.api.call.call_args.args[1], {"group_id": GROUP, "count": 1})
        self.api.call.return_value = response(row(7, message_id=70), row(6))
        await self.step()
        self.assertEqual(self.status()["reason"], "invalid_echoed_anchor")
        self.assertEqual(self.status()["pages"], 1)
        self.wall += 1000
        self.api.call.return_value = response(row(7), row(6))
        await self.step()
        self.assertEqual(self.api.call.call_args.args[1], {"group_id": GROUP, "count": 2, "message_seq": 7})
        self.assertEqual(self.status()["reason"], "limit")

    async def test_short_empty_and_repeated_full_pages_stop(self):
        for pages, reason, count in (
            ([response(row(12), row(11))], "short_page", 1),
            ([response()], "empty_page", 1),
            ([response(row(12), row(11), row(10)), response(row(11), row(10), row(12))],
             "anchor_stalled", 2),
        ):
            with self.subTest(reason=reason):
                self.api.call.reset_mock()
                self.api.call.side_effect = pages
                self.start(limit=50, max_pages=5)
                for _ in pages:
                    await self.step()
                self.assertEqual((self.status()["state"], self.status()["reason"]), ("done", reason))
                self.assertFalse(await self.step())
                self.assertEqual(self.api.call.await_count, count)

    async def test_self_sent_history_row_is_accepted_and_skipped(self):
        # LLBot 历史会带回机器人自己发的消息（post_type=message_sent）：不能让它把整页判死，
        # 也不能自己入档；锚点仍需按页推进。
        self.bridge = Bridge(Config(routes=self.routes, dry_run=self.dry_run, max_text=200,
                                    archive=self.settings, bot_uin=990005), self.store)
        self.history = backfill.Backfill(self.bridge, self.api)
        mine = row(11, body="bot own") | {"post_type": "message_sent",
                                          "self_id": 990005, "user_id": 990005}
        self.api.call.side_effect = [response(row(12), mine, row(10)), response(row(9))]
        self.start(limit=10, max_pages=5)
        await self.step()
        self.assertEqual(self.status()["reason"], None)
        self.assertEqual(self.status()["archived_count"], 2)
        await self.step()
        self.assertEqual((self.status()["state"], self.status()["reason"]), ("done", "short_page"))
        self.assertEqual(self.status()["archived_count"], 3)
        self.assertEqual(self.status()["oldest_seq"], 9)
        self.assertEqual([r[0] for r in self.query(
            "SELECT qq_message_id FROM messages ORDER BY qq_message_id")], [9, 10, 12])

    async def test_invalid_page_is_atomic_and_retry_exhaustion_survives_restart(self):
        self.start(limit=8)
        invalid = response(row(10), row(9, group=OTHER), row(8))
        self.api.call.return_value = invalid
        await self.step()
        self.assertEqual(self.query("SELECT id FROM messages"), [])
        self.assertEqual(self.status()["pages"], 0)
        self.assertEqual(self.status()["reason"], "invalid_history_row")
        self.reopen()
        self.assertFalse(await self.step())
        for _ in range(12):
            self.wall += 600_000
            await self.step()
        self.assertEqual(self.status()["state"], "blocked")
        self.assertEqual(self.status()["reason"], "invalid_history_row")
        calls = self.api.call.await_count
        self.reopen()
        self.wall += 600_000
        self.assertFalse(await self.step())
        self.assertEqual(self.api.call.await_count, calls)

    async def test_bad_history_types_and_reversed_anchor(self):
        self.start(limit=20)
        bad_rows = [
            row(1) | {"time": True}, row(1) | {"message_seq": "1"},
            row(1) | {"message_type": "private"}, row(1) | {"message": "invalid"},
            row(1, body="bad \ud800"), row(1) | {"user_id": 2**80},
        ]
        for invalid in ({"retcode": False, "data": {"messages": []}},
                        {"retcode": 0, "data": {"messages": {}}},
                        *(response(r) for r in bad_rows)):
            with self.subTest(reply=repr(invalid)):
                self.api.call.return_value = invalid
                self.wall += 600_000
                await self.step()
                self.assertEqual(self.status()["pages"], 0)
                if self.status()["state"] == "blocked":
                    self.start(limit=20)
        self.wall += 600_000
        self.api.call.return_value = response(row(9), row(8), row(7))
        await self.step()
        self.api.call.return_value = response(row(13), row(12), row(11))
        await self.step()
        self.assertEqual(self.status()["reason"], "reversed_anchor")
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(7,), (8,), (9,)])

    async def test_page_transaction_rolls_back_then_resumes_after_commit(self):
        image = {"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture"}}
        with_image = row(10)
        with_image["message"].append(image)
        self.start(limit=4, max_pages=2, mirror=True)
        self.api.call.return_value = response(row(8), with_image, row(9))
        original = self.store.enqueue
        def interrupt(kind, *args, **kwargs):
            if kind == "fetch_qq_image":
                raise RuntimeError("interrupted")
            return original(kind, *args, **kwargs)

        with patch.object(self.store, "enqueue", side_effect=interrupt):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                await self.step()
        self.assertEqual(self.query("SELECT id FROM messages"), [])
        self.assertEqual(self.query("SELECT id FROM media"), [])
        self.assertEqual(self.query("SELECT kind FROM outbox"), [])
        self.assertEqual(self.store.search("synthetic history"), [])
        self.assertEqual(self.status()["pages"], 0)
        self.reopen()
        self.assertEqual(self.status()["archived_count"], 0)
        await self.step()
        self.assertEqual(self.status()["oldest_seq"], 8)
        self.reopen()
        self.api.call.return_value = response(row(8), row(7), row(6))
        await self.step()
        self.assertEqual(self.status()["archived_count"], 4)
        self.assertEqual(self.status()["pages"], 2)
        self.assertEqual(self.status()["reason"], "limit")
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(7,), (8,), (9,), (10,)])
        self.assertEqual(self.query("SELECT count(*) FROM media"), [(1,)])
        self.assertEqual(self.api.call.call_args.args[1]["message_seq"], 8)

    async def test_pause_resume_inflight_and_live_intake(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def held(*args):
            entered.set()
            await release.wait()
            return response(row(9), row(8), row(7))

        self.api.call.side_effect = held
        self.start(limit=3)
        pending = asyncio.create_task(self.step())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            self.assertTrue(await self.live(10))
            self.history.request(command("pause"))
            self.assertEqual(self.status()["state"], "paused")
            self.history.request(command("resume"))
            release.set()
            await pending
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        self.assertEqual(self.status()["pages"], 0)
        self.history.request(command("pause"))
        self.reopen()
        self.assertFalse(await self.step())
        self.assertEqual(self.status()["state"], "paused")
        self.history.request(command("resume"))
        await self.step()
        self.assertEqual(self.status()["archived_count"], 3)
        self.assertNotIn("message_seq", self.api.call.call_args.args[1])

    async def test_history_mirror_priority_marker_topics_and_dry_run(self):
        self.dry_run = True
        self.reopen()
        self.start(limit=1, mirror=True)
        self.dry_run = False
        self.reopen()
        event = row(9, body="x" * 600)
        event["message"].append({"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture"}})
        self.api.call.return_value = response(event)
        await self.step()
        self.assertTrue(await self.live(10))
        self.assertGreater(len(self.query("SELECT id FROM outbox WHERE kind = 'send_part'")), 1)
        saw_media = False
        tg_kinds = ("send_anchor", "send_part", "send_media")
        job, = self.store.claim(self.wall, 1, kinds=tg_kinds)
        self.assertEqual(job["priority"], 0)
        self.store.ack(job["id"], owner=job["owner"])
        await self.store_image_for_test()
        while jobs := self.store.claim(self.wall, 1, kinds=tg_kinds):
            job, = jobs
            spec = self.bridge._prepare_tg_job(job)
            self.assertEqual(job["priority"], 1)
            self.assertTrue(spec["simulated"])
            self.assertEqual(spec["params"]["message_thread_id"], 17)
            if job["kind"] != "send_media":
                self.assertTrue(spec["params"]["text"].startswith("[历史] "))
            else:
                saw_media = True
            self.store.ack(job["id"], owner=job["owner"], simulated=True)
        self.assertTrue(saw_media)

    async def store_image_for_test(self):
        async def stage(_session, url, _root, _limit, register):
            self.assertEqual(url.host, "multimedia.nt.qq.com.cn")
            item = {"metadata": {"relative_path": "sha256/fixture", "bytes": 3,
                                 "sha256": "0" * 64, "mime": "image/png"}}
            register(item)
            return item

        async def publish(_root, stage, **_):
            return stage["metadata"]

        with (patch("qq_media.stage_image", side_effect=stage),
              patch("qq_media.publish_image", side_effect=publish)):
            self.assertTrue(await self.bridge._fetch_next())

    async def test_mirror_requires_fresh_approval_after_chat_or_topic_change(self):
        original = self.routes[0]
        root = self.root
        for field, value in (("tg_chat_id", -702), ("tg_topic_history", 18)):
            with self.subTest(field=field):
                self.root = root.with_name(field)
                self.routes = [original]
                self.dry_run = True
                self.reopen()
                started = self.start(limit=4, max_pages=2, mirror=True)
                self.assertEqual((started["mirror_chat_id"], started["mirror_topic_id"]), (CHAT, 17))
                first_page = response(row(9), row(8), row(7))
                second_page = response(row(7), row(6), row(5))
                self.api.call.reset_mock()
                self.api.call.side_effect = [first_page, second_page]
                await self.step()
                queued = self.query("SELECT * FROM outbox ORDER BY id")
                self.assertEqual(len(queued), 3)

                self.routes = [replace(original, **{field: value})]
                self.dry_run = False
                self.reopen()
                await self.step()
                status = self.status()
                self.assertEqual((status["id"], status["state"], status["reason"], status["pages"]),
                                 (started["id"], "blocked", "mirror_destination_changed", 1))
                self.assertEqual(self.api.call.await_count, 1)
                self.assertEqual(self.query("SELECT * FROM outbox ORDER BY id"), queued)
                job, = self.store.claim(self.wall, 1)
                spec = self.bridge._prepare_tg_job(job)
                self.assertEqual((spec["params"]["chat_id"], spec["params"]["message_thread_id"],
                                  spec["simulated"]), (CHAT, 17, True))
                self.store.ack(job["id"], owner=job["owner"], simulated=True)

                self.api.call.side_effect = None
                self.start(limit=1, max_pages=1)
                self.api.call.return_value = response(row(6))
                await self.step()
                self.assertEqual(self.query("SELECT count(*) FROM outbox"), [(3,)])
                self.start(limit=1, max_pages=1, mirror=True)
                self.api.call.return_value = response(row(6), row(5))
                await self.step()
                jobs = self.store.claim(self.wall, 20)
                job, = [job for job in jobs if not json.loads(job["payload_json"]).get("simulation_only")]
                spec = self.bridge._prepare_tg_job(job)
                self.assertEqual((spec["params"]["chat_id"], spec["params"]["message_thread_id"]),
                                 (self.routes[0].tg_chat_id, self.routes[0].tg_topic_history))
                self.assertEqual(self.query("SELECT count(*) FROM outbox"), [(4,)])

    async def test_legacy_mirror_job_without_saved_destination_is_blocked(self):
        self.start(limit=2, mirror=True)
        self.history.request(command("pause"))
        self.api.call.return_value = response(row(9))
        columns = {column["name"] for column in self.store.db.execute("PRAGMA table_info(qq_history_jobs)")}
        for column in ("mirror_chat_id", "mirror_topic_id"):
            if column in columns:
                self.store.db.execute(f"ALTER TABLE qq_history_jobs DROP COLUMN {column}")
        self.reopen()
        await self.step()
        self.assertEqual((self.status()["state"], self.status()["reason"]),
                         ("blocked", "mirror_destination_unknown"))
        self.api.call.assert_not_awaited()
        self.assertEqual(self.query("SELECT id FROM outbox"), [])

    async def test_abandon_inflight_job_does_not_commit_late_page(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def held(*_):
            entered.set()
            await release.wait()
            return response(row(9))

        started = self.start(limit=1, max_pages=1, mirror=True)
        self.api.call.side_effect = held
        pending = asyncio.create_task(self.step())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            abandoned = self.history.request(command("abandon"))
            self.assertEqual((abandoned["id"], abandoned["state"], abandoned["reason"]),
                             (started["id"], "blocked", "operator_abandoned"))
            fresh = self.start(limit=1, max_pages=1)
            release.set()
            await pending
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        self.assertEqual(self.query("SELECT id FROM messages"), [])
        self.assertEqual(self.query("SELECT id FROM outbox"), [])
        self.assertEqual((self.status()["id"], self.status()["pages"]), (fresh["id"], 0))
        self.api.call.side_effect = None
        self.api.call.return_value = response(row(9))
        await self.step()
        self.assertEqual(self.query("SELECT qq_message_id FROM messages"), [(9,)])
        self.assertEqual(self.query("SELECT id FROM outbox"), [])

    async def test_live_topic_fallback_and_media_reply_to_history_anchor(self):
        self.routes = [Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)]
        self.reopen()
        self.start(limit=2, mirror=True)
        # 1) 短文单图历史消息：合并为带 [历史] caption 的 sendPhoto 锚（回落 live 话题 7）
        short_event = row(9)
        short_event["message"].append({"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture"}})
        # 2) 长文带图历史消息（超 max_text=200）：不合并，独立 send_media 必须回复历史文本锚且仍在话题 7
        long_event = row(8, body="长历史正文" * 60)
        long_event["message"].append({"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture?n=2"}})
        self.api.call.return_value = response(short_event, long_event)
        await self.step()
        await self.store_image_for_test()
        await self.store_image_for_test()
        self.assertTrue(self.store.egress.bind(100091, 0))
        # 长文消息在 archive_qq_message 时已先入队 send_anchor + send_part，短图在 fetch 完成后入队 sendPhoto 锚
        sent_by_method: dict[str, tuple[dict, int]] = {}
        next_tg_id = 900
        while True:
            claimed = self.bridge._claim_tg_job((GROUP,), 100091)
            if claimed is None:
                break
            job, spec = claimed
            self.assertEqual(spec["params"]["message_thread_id"], 7)
            if job["kind"] == "send_anchor" and spec["method"] == "sendPhoto":
                self.assertTrue(spec["params"]["caption"].startswith("[历史] "))
                self.assertIn("synthetic history", spec["params"]["caption"])
                self.assertNotIn("[图片]", spec["params"]["caption"])
            if job["kind"] == "send_media":
                long_anchor_id = sent_by_method["long_anchor"][1]
                self.assertEqual(spec["params"]["reply_parameters"], {"message_id": long_anchor_id})
                sent_by_method["send_media"] = (spec, 0)
            next_tg_id += 1
            if job["kind"] == "send_anchor" and spec["method"] == "sendMessage":
                sent_by_method["long_anchor"] = (spec, next_tg_id)
            elif job["kind"] == "send_anchor" and spec["method"] == "sendPhoto":
                sent_by_method["short_photo_anchor"] = (spec, next_tg_id)
            self.assertTrue(self.bridge._start_tg_job(job))
            self.assertTrue(self.bridge._finish_tg_job(job, spec, {"message_id": next_tg_id, "topic": 7}))
        self.assertIn("short_photo_anchor", sent_by_method)
        self.assertIn("long_anchor", sent_by_method)
        self.assertIn("send_media", sent_by_method)
        # 短文单图消息（qq_message_id=9）不应产生独立 send_media
        short_msg_id = self.store.message_by_qq(GROUP, 9)["id"]
        self.assertEqual(self.store.db.execute(
            "SELECT count(*) FROM outbox WHERE message_id = ? AND kind = 'send_media'", (short_msg_id,)
        ).fetchone()[0], 0)

    def gap(self, *, lower=5, upper=10, reason="onebot_disconnect"):
        return self.store.db.execute("INSERT INTO qq_receive_gaps(started_at,resumed_at,reason) VALUES (?,?,?)",
                                     ((BASE + lower) * 1000,
                                      (BASE + upper) * 1000 if upper is not None else None, reason)).lastrowid

    async def test_gap_is_opt_in_bounded_per_group_and_keeps_global_unverified(self):
        self.routes.append(Route(OTHER, -702, "qq_to_tg"))
        self.reopen()
        health = ReceiveHealth(self.store)
        health.confirm()
        gap = self.gap()
        self.assertFalse(await self.step())
        self.api.call.assert_not_awaited()
        self.settings["auto_gap_repair"] = True
        self.reopen()

        async def pages(action, params, **_):
            self.assertEqual(action, "get_group_msg_history")
            group = params["group_id"]
            seqs = {None: (10, 9, 8), 8: (8, 7, 6), 6: (6, 5, 4), 4: ()}
            return response(*(row(n, group=group) for n in seqs[params.get("message_seq")]))

        self.api.call.side_effect = pages
        for _ in range(8):
            await self.step()
        self.assertEqual(self.query("SELECT group_id, qq_message_id FROM messages ORDER BY group_id, qq_message_id"),
                         [(group, n) for group in (GROUP, OTHER) for n in (5, 6, 7, 8, 9)])
        for group in (GROUP, OTHER):
            result = self.status(group, gap=gap)
            self.assertEqual((result["coverage"], result["observed"], result["state"]),
                             ("history_observed", True, "done"))
        self.assertEqual(self.query("SELECT DISTINCT coverage FROM qq_receive_gaps"), [("unverified",)])
        self.assertEqual(self.query("SELECT id FROM outbox"), [])
        self.reopen()
        self.assertFalse(await self.step())
        self.assertEqual(self.api.call.await_count, 8)

    async def test_gap_scans_past_older_page_within_hard_budget(self):
        self.settings.update(auto_gap_repair=True, gap_repair_max_pages=2)
        self.reopen()
        ReceiveHealth(self.store)
        gap = self.gap()
        self.api.call.side_effect = [
            response(row(12, 10), row(11, 7), row(10, 4)),
            response(row(10, 4), row(9, 6), row(8, 3)),
        ]
        await self.step()
        self.assertEqual(self.status(gap=gap)["state"], "pending")
        self.reopen()
        await self.step()
        result = self.status(gap=gap)
        self.assertEqual((result["state"], result["reason"], result["coverage"], result["observed"], result["pages"]),
                         ("exhausted", "page_budget", "inconclusive", True, 2))
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(9,), (11,)])
        self.assertEqual(self.api.call.call_args.args,
                         ("get_group_msg_history", {"group_id": GROUP, "count": 3, "message_seq": 10}))
        self.assertFalse(await self.step())
        self.assertEqual(self.query("SELECT DISTINCT coverage FROM qq_receive_gaps"), [("unverified",)])

    async def test_holey_bracketed_gap_remains_inconclusive_at_end(self):
        self.settings["auto_gap_repair"] = True
        self.reopen()
        ReceiveHealth(self.store)
        gap = self.gap()
        self.api.call.side_effect = [response(row(10), row(7), row(5)), response(row(5), row(4), row(3)), response()]
        await self.step()
        self.reopen()
        await self.step()
        await self.step()
        self.assertFalse(await self.step())
        result = self.status(gap=gap)
        self.assertEqual((result["reason"], result["coverage"], result["observed"]),
                         ("empty_page", "inconclusive", True))
        self.assertEqual(self.query("SELECT qq_message_id FROM messages ORDER BY qq_message_id"), [(5,), (7,)])

    async def test_gap_requires_resume_and_short_page_is_inconclusive(self):
        self.settings["auto_gap_repair"] = True
        self.reopen()
        online = {"post_type": "meta_event", "meta_event_type": "heartbeat", "status": {"online": True, "good": True}}
        with patch("receive_health.now_ms", side_effect=lambda: self.wall):
            self.wall = (BASE + 5) * 1000
            health = ReceiveHealth(self.store)
            await health.on_event(self.bridge, online)
            await health.on_event(self.bridge, online | {"status": {"online": False}})
            self.assertFalse(await self.step())
            gap, = self.query("SELECT id FROM qq_receive_gaps WHERE reason = 'onebot_offline'")[0]
            self.assertIsNone(self.status(gap=gap))
            self.wall = (BASE + 10) * 1000
            await health.on_event(self.bridge, online)
        self.api.call.return_value = response(row(10), row(7))
        await self.step()
        result = self.status(gap=gap)
        self.assertEqual((result["reason"], result["coverage"], result["observed"]),
                         ("short_page", "inconclusive", True))
        self.assertEqual(self.query("SELECT qq_message_id FROM messages"), [(7,)])
        self.assertFalse(await self.step())

    async def test_gap_budget_exhaustion_and_block_are_durable(self):
        self.settings.update(auto_gap_repair=True, gap_repair_max_pages=1)
        self.reopen()
        health = ReceiveHealth(self.store)
        health.confirm()
        exhausted = self.gap()
        blocked = self.gap(lower=20, upper=25)
        self.api.call.return_value = response(row(10), row(9), row(8))
        await self.step()
        self.api.call.return_value = {"retcode": 128}
        for _ in range(8):
            self.wall += 600_000
            await self.step()
        self.reopen()
        self.assertEqual(self.status(gap=exhausted)["state"], "exhausted")
        self.assertEqual(self.status(gap=blocked)["state"], "blocked")
        for gap in (exhausted, blocked):
            self.assertEqual(self.status(gap=gap)["coverage"], "inconclusive")
        self.assertFalse(await self.step())

    async def test_history_backlog_and_rate_do_not_block_live(self):
        self.settings["backfill_max_backlog"] = 1
        self.reopen()
        self.start(limit=10, mirror=True)
        self.api.call.side_effect = [response(row(9), row(8), row(7)),
                                     response(row(7), row(6), row(5))]
        await self.step()
        self.assertFalse(await self.step())
        self.assertTrue(await self.live(10))
        for job in self.store.claim(self.wall, 20):
            self.store.ack(job["id"], owner=job["owner"])
        await self.step()
        self.assertFalse(await self.history.step())
        self.assertTrue(await self.live(11))
        self.assertEqual(self.api.call.await_count, 2)

    async def test_egress_watermark_holds_only_optional_mirror_work(self):
        other = Route(OTHER, -702, "qq_to_tg")
        self.routes.append(other)
        self.reopen()
        self.bridge.cfg.outbox["max_backlog"] = 1
        self.start(limit=8, mirror=True)
        self.history.request(command("start", OTHER, limit=1))
        self.assertTrue(await self.live(12))
        self.api.call.return_value = response(row(10, group=OTHER))
        self.assertTrue(await self.step())
        self.assertEqual(self.status()["reason"], "egress_backlog")
        self.assertEqual(self.status(OTHER)["archived_count"], 1)
        self.assertFalse(await self.step())
        self.api.call.assert_awaited_once()

        self.store.db.execute("UPDATE outbox SET state='done' WHERE state='pending'")
        self.api.call.return_value = response(row(9), row(8), row(7))
        self.assertTrue(await self.step())
        self.assertEqual(self.status()["reason"], "egress_backlog")
        self.assertEqual(self.status()["pages"], 1)
        self.assertEqual(self.status()["oldest_seq"], 9)
        self.assertIsNone(self.store.message_by_qq(GROUP, row(8)["message_id"]))
        self.assertTrue(await self.live(13))

        self.store.db.execute("UPDATE outbox SET state='done' WHERE state='pending'")
        self.api.call.return_value = response(row(9), row(8))
        self.assertTrue(await self.step())
        self.assertEqual(self.api.call.call_args.args[1]["message_seq"], 9)
        self.assertEqual(self.status()["archived_count"], 2)

    async def test_inactive_route_media_does_not_block_another_groups_gap(self):
        original = self.routes[0]
        other = Route(OTHER, -702, "qq_to_tg")
        root = self.root
        for remaining in ([replace(original, enabled=False), other], [other]):
            with self.subTest(disabled=len(remaining) == 2):
                self.root = root.with_name(f"backlog-{len(remaining)}")
                self.routes = [original, other]
                self.settings.update(auto_gap_repair=True, backfill_max_backlog=1)
                self.reopen()
                ReceiveHealth(self.store)
                self.start(limit=10)
                image = {"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture"}}
                event = row(90)
                event["message"].append(image)
                self.api.call.reset_mock()
                self.api.call.return_value = response(event, row(89), row(88))
                await self.step()
                self.history.request(command("pause"))
                queued = self.query("SELECT * FROM outbox")
                self.assertEqual(len(queued), 1)
                self.assertEqual(self.query("SELECT kind, priority, state FROM outbox"), [("fetch_qq_image", 1, "pending")])
                gap = self.gap()
                self.assertFalse(await self.step())
                self.assertEqual(self.status(OTHER, gap=gap)["reason"], "history_backlog")
                self.assertTrue(await self.live(91, group=OTHER))

                self.routes = remaining
                self.reopen()
                event = row(9, group=OTHER)
                event["message"].append(image)
                self.api.call.return_value = response(row(10, group=OTHER), event, row(8, group=OTHER))
                self.assertTrue(await self.step())
                self.assertEqual(self.status(OTHER, gap=gap)["pages"], 1)
                self.assertEqual(self.api.call.call_args.args,
                                 ("get_group_msg_history", {"group_id": OTHER, "count": 3}))
                self.assertFalse(await self.step())
                self.assertEqual(self.status(OTHER, gap=gap)["reason"], "history_backlog")
                self.assertTrue(await self.live(92, group=OTHER))
                self.assertEqual(self.query("SELECT * FROM outbox ORDER BY id LIMIT 1"), queued)
                self.assertEqual(self.query(f"SELECT qq_message_id, is_backfill FROM messages WHERE group_id = {OTHER} "
                                            "ORDER BY qq_message_id"), [(8, 1), (9, 1), (91, 0), (92, 0)])

    async def test_invalid_requests_and_route_permissions_before_writes(self):
        self.routes.extend((Route(OTHER, -702, backfill=False), Route(603, -703, enabled=False),
                            Route(604, -704, "tg_to_qq")))
        self.reopen()
        for request in (
            command("start", limit=0), command("start", limit=True), command("start", limit=1, max_pages=0),
            command("start", since="2025-01-01"), command("start", since="2025-01-01T00:00:00"),
            command("start", limit=1, mirror=1), command("start", limit=1, url="file:///invalid"),
            command("start", OTHER, limit=1), command("start", 603, limit=1), command("start", 999, limit=1),
            command("start", 604, limit=1, mirror=True), command("send_group_msg"),
            command("start", limit=1) | {"version": True},
        ):
            with self.subTest(request=request), self.assertRaises(backfill.RequestError):
                self.history.request(request)
        self.settings["allow_backfill"] = False
        self.reopen()
        with self.assertRaises(backfill.RequestError):
            self.start(limit=1)
        self.assertIsNone(self.status())
        self.assertFalse(await self.step())
        self.api.call.assert_not_awaited()

    async def test_archive_only_images_use_the_existing_locator_policy(self):
        self.start(limit=1)
        event = row(9)
        event["message"].extend([
            {"type": "image", "data": {"url": "http://untrusted.invalid/synthetic"}},
            {"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/fixture"}},
        ])
        self.api.call.return_value = response(event)
        await self.step()
        self.assertEqual(self.query("SELECT count(*) FROM media"), [(2,)])
        rows = self.query("SELECT kind, priority, payload_json FROM outbox ORDER BY id")
        self.assertEqual([(kind, priority) for kind, priority, _ in rows], [("fetch_qq_image", 1)] * 2)
        blocked, allowed = (json.loads(payload) for _, _, payload in rows)
        self.assertEqual(blocked["reason"], "blocked_locator")
        self.assertNotIn("locator", blocked)
        self.assertIsNone(allowed["send_after"])
        self.assertNotIn("untrusted.invalid", self.query("SELECT raw_json FROM messages")[0][0])

    async def test_new_schema_initialization_rolls_back_without_changing_version(self):
        with closing(Storage.open(self.root.with_name("fresh"))) as store:
            bridge = Bridge(self.bridge.cfg, store)

            def authorize(action, name, *_):
                if action == sqlite3.SQLITE_CREATE_INDEX and name == "qq_history_ready":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            store.db.set_authorizer(authorize)
            with self.assertRaises(sqlite3.DatabaseError):
                backfill.Backfill(bridge, self.api)
            store.db.set_authorizer(None)
            self.assertIsNone(store.db.execute("SELECT 1 FROM sqlite_master WHERE name = 'qq_history_jobs'").fetchone())
            backfill.Backfill(bridge, self.api)
            self.assertEqual(store.db.execute("PRAGMA user_version").fetchone()[0], 3)

    async def test_split_collector_supervises_history_with_the_live_feed(self):
        cfg = Config(routes=self.routes, archive=self.settings, storage={"root": self.root}, dry_run=False)
        self.close()
        connected, requesting, release, committed = (asyncio.Event() for _ in range(4))
        handlers = {}

        class Feed:
            ws = None

            def __init__(self, _cfg, _session):
                pass

            async def run(self, on_event, **_):
                self.ws = SimpleNamespace(closed=False)
                handlers["live"] = on_event
                connected.set()
                await asyncio.Future()

            async def call(feed, action, params):
                self.assertEqual(action, "get_group_msg_history")
                self.assertEqual(params, {"group_id": GROUP, "count": 3})
                requesting.set()
                await release.wait()
                return response(row(9))

        @asynccontextmanager
        async def listen(path, handle, *_args, **_kwargs):
            handlers[path.name] = handle
            yield

        archive = Bridge.wake_archive_workers

        def wake(bridge, group):
            archive(bridge, group)
            if len(bridge.storage.search("synthetic history", limit=2)) == 2:
                committed.set()

        with (patch("split_bridge.OneBot", Feed), patch("delivery_ipc.listen_private", listen),
              patch.object(Bridge, "wake_archive_workers", wake)):
            collector = asyncio.create_task(split_bridge.receive(cfg))
            try:
                async with asyncio.timeout(4):
                    await connected.wait()
                    history = handlers["history.sock"].__self__
                    history.request(command("start", limit=1))
                    await requesting.wait()
                    await handlers["live"](row(10) | {"post_type": "message"})
                    self.assertEqual(history.request(command("status"))["pages"], 0)
                    release.set()
                    await committed.wait()
                    self.assertEqual(history.request(command("status"))["archived_count"], 1)
                    messages = history.store.search("synthetic history", limit=2)
                    self.assertEqual([(m["qq_message_id"], m["is_backfill"]) for m in messages], [(10, 0), (9, 1)])
            finally:
                collector.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await collector

    async def test_history_enqueue_failure_rolls_back_and_keeps_onebot_running(self):
        cfg = Config(routes=self.routes, archive=self.settings, storage={"root": self.root}, dry_run=False)
        self.close()
        frames, requests = asyncio.Queue(), asyncio.Queue()
        listening = asyncio.Event()
        enqueue_failed, live_committed, retry_committed = (asyncio.Event() for _ in range(3))
        handlers = {}
        connections = []

        class Socket:
            closed = False

            async def send_json(self, request):
                requests.put_nowait(request)

            async def __aiter__(self):
                while True:
                    yield SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(await frames.get()))

        @asynccontextmanager
        async def connect(*_args, **_kwargs):
            socket = Socket()
            connections.append(socket)
            yield socket

        @asynccontextmanager
        async def listen(path, handle, *_args, **_kwargs):
            handlers[path.name] = handle
            listening.set()
            yield

        enqueue = Storage.enqueue
        wake = Bridge.wake_archive_workers

        def fail_once(store, kind, payload, priority=0, **kwargs):
            msg = store.get_message(kwargs["message_id"])
            if priority == 1 and msg["qq_message_id"] == 8 and not enqueue_failed.is_set():
                enqueue_failed.set()
                raise sqlite3.IntegrityError("synthetic history enqueue constraint")
            return enqueue(store, kind, payload, priority, **kwargs)

        def committed(bridge, group):
            wake(bridge, group)
            if bridge.storage.message_by_qq(group, 10):
                live_committed.set()
            if bridge.storage.message_by_qq(group, 8):
                retry_committed.set()

        with (patch("split_bridge.OneBot", side_effect=lambda cfg, _: OneBot(cfg, SimpleNamespace(ws_connect=connect))),
              patch("delivery_ipc.listen_private", listen), patch.object(Storage, "enqueue", fail_once),
              patch.object(Bridge, "wake_archive_workers", committed)):
            collector = asyncio.create_task(split_bridge.receive(cfg))
            try:
                async with asyncio.timeout(5):
                    await listening.wait()
                    history = handlers["history.sock"].__self__
                    history.request(command("start", limit=2, mirror=True, max_pages=1))
                    request = await requests.get()
                    self.assertFalse(history.db.in_transaction)
                    reply = response(row(9), row(8))
                    frames.put_nowait(reply | {"echo": request["echo"]})
                    await enqueue_failed.wait()
                    path = self.root / "state" / "archive.sqlite3"
                    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as reader:
                        status = reader.execute("SELECT state, reason, failures, next_attempt_at, pages, "
                                                "archived_count, oldest_seq FROM qq_history_jobs").fetchone()
                        self.assertEqual(reader.execute("SELECT id FROM messages").fetchall(), [])
                        self.assertEqual(reader.execute("SELECT id FROM outbox").fetchall(), [])
                    self.assertEqual(status, ("pending", "history_page_write_failed", 1, self.wall + 1000, 0, 0, None))
                    frames.put_nowait(row(10) | {"post_type": "message"})
                    await live_committed.wait()
                    self.assertEqual(history.store.search("synthetic history")[0]["is_backfill"], 0)
                    self.assertFalse(collector.done())
                    self.assertTrue(requests.empty())

                    self.wall += 1000
                    self.tick += 1
                    retry = await requests.get()
                    self.assertEqual((retry["action"], retry["params"]),
                                     ("get_group_msg_history", {"group_id": GROUP, "count": 3}))
                    self.assertNotEqual(retry["echo"], request["echo"])
                    frames.put_nowait(reply | {"echo": retry["echo"]})
                    await retry_committed.wait()
                    status = history.request(command("status"))
                    self.assertEqual((status["reason"], status["pages"], status["archived_count"], status["failures"]),
                                     ("limit", 1, 2, 0))
                    self.assertEqual(len(connections), 1)
            finally:
                collector.cancel()
                result, = await asyncio.gather(collector, return_exceptions=True)
                self.assertIsInstance(result, asyncio.CancelledError)

    async def test_ipc_rejects_foreign_peer_and_malformed_frames(self):
        writer = AsyncMock()
        writer.get_extra_info = lambda _: SimpleNamespace(
            getsockopt=lambda *_: struct.pack("iII", 1, os.geteuid() ^ 1, 1))
        writer.close = lambda: None
        writer.write = lambda _: self.fail("Foreign peer received an acknowledgement")
        reader = AsyncMock()
        await self.history.handle(reader, writer)
        reader.readline.assert_not_awaited()
        self.assertIsNone(self.status())
        writer.get_extra_info = lambda _: SimpleNamespace(
            getsockopt=lambda *_: struct.pack("iII", 1, os.geteuid(), 1))
        for frame in (b"{\n", b"[]\n", b" " * 16384 + b"\n",
                      b'{"op":"get_group_msg_history"}\n',
                      b'{"version":1,"op":"start","group":601,"limit":1,"limit":2}\n'):
            with self.subTest(frame=frame[:64]):
                reader.readline.return_value = frame
                written = []
                writer.write = written.append
                await self.history.handle(reader, writer)
                self.assertIs(json.loads(written[0])["ok"], False)
                self.assertIsNone(self.status())
        reader.readline.return_value = json.dumps(command("start", limit=2)).encode() + b"\n"
        await self.history.handle(reader, writer)
        self.assertEqual(json.loads(written[-1])["job"]["new_limit"], 2)
        self.api.call.assert_not_awaited()


class OneBotEchoTest(unittest.IsolatedAsyncioTestCase):
    async def test_unmatched_echo_cannot_be_routed_as_a_live_event(self):
        ready = asyncio.Event()
        frames = asyncio.Queue()
        sent = asyncio.Queue()

        class FakeSocket:
            closed = False

            async def send_json(self, data):
                sent.put_nowait(data)

            async def __aiter__(self):
                while True:
                    yield SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(await frames.get()))

        @asynccontextmanager
        async def connect(*_, **__):
            ready.set()
            yield FakeSocket()

        client = OneBot(Config(), SimpleNamespace(ws_connect=connect))
        on_event = AsyncMock()
        run = asyncio.create_task(client.run(on_event))
        try:
            await asyncio.wait_for(ready.wait(), 1)
            call = asyncio.create_task(client.call("get_group_msg_history", {"group_id": GROUP, "count": 3}))
            request = await asyncio.wait_for(sent.get(), 1)
            live = row(11) | {"post_type": "message"}
            await frames.put(live | {"echo": "unrelated"})
            await frames.put(live)
            await frames.put(response(row(10)) | {"echo": request["echo"]})
            self.assertEqual((await asyncio.wait_for(call, 1))["data"], {"messages": [row(10)]})
            on_event.assert_awaited_once_with(live)
        finally:
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
