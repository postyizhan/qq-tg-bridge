"""Offline tests for the archive, outbox, and bridge delivery."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import bridge
import stub_tg
from storage import Storage, now_ms, should_store
from test_bridge import cfg, qq_event


class TestStorage(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.store = Storage.open(self.root, cfg())
        self.addCleanup(self.store.close)

    def _job(self, outbox_id):
        return self.store.db.execute("SELECT * FROM outbox WHERE id = ?", (outbox_id,)).fetchone()

    def test_create_wal_and_insert_idempotently(self):
        db = self.store.db
        self.assertTrue((self.root / "state" / "archive.sqlite3").is_file())
        self.assertTrue((self.root / "media").is_dir())
        self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 2)
        self.assertEqual(db.execute("PRAGMA foreign_keys").fetchone()[0], 1)
        original = {"message": "测试消息"}
        key, is_new = self.store.insert_message(
            1, 10, body="测试消息", raw_json=original, sender_id=75, sender_label="小林",
            source_at=1234, received_at=5678, is_backfill=True,
        )
        self.assertTrue(is_new)
        self.assertEqual(self.store.insert_message(1, 10, body="覆盖"), (key, False))
        self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone()[0], 1)
        row = self.store.get_message(key)
        self.assertEqual(row, self.store.message_by_qq(1, 10))
        self.assertEqual(json.loads(row["raw_json"]), original)
        self.assertEqual((row["body"], row["sender_id"], row["sender_label"]), ("测试消息", 75, "小林"))
        self.assertEqual((row["source_at"], row["received_at"], row["is_backfill"]), (1234, 5678, 1))

        self.assertTrue(self.store.insert_message(2, 10, body="测试消息")[1])
        self.assertTrue(self.store.insert_message(1, 11, body="测试消息")[1])
        self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone()[0], 3)

    def test_claim_and_ack(self):
        task_id = self.store.enqueue("send_anchor", {"text": "hello"})
        self.assertEqual(self.store.backlog_count(), 1)
        job, = self.store.claim(0, 1)
        self.assertEqual(job["id"], task_id)
        self.assertEqual(json.loads(job["payload_json"]), {"text": "hello"})
        self.assertEqual(job["state"], "inflight")
        self.assertTrue(job["owner"])
        self.assertEqual(self.store.claim(0, 1), [])
        self.assertEqual(self.store.backlog_count(0), 1)
        self.assertTrue(self.store.ack(task_id))
        self.assertEqual(self._job(task_id)["state"], "done")
        self.assertIsNone(self._job(task_id)["owner"])
        self.assertEqual(self.store.backlog_count(), 0)

    def test_retry_then_dead_and_stale_owner(self):
        task_id = self.store.enqueue("send_anchor", {})
        first, = self.store.claim(100, 1)
        self.assertEqual(first["attempts"], 1)
        self.assertTrue(self.store.retry(task_id, "first failure", 100, max_retry=1, owner=first["owner"]))
        pending = self._job(task_id)
        self.assertEqual(pending["state"], "pending")
        self.assertEqual(pending["last_error"], "first failure")
        due = pending["next_attempt_at"]
        self.assertGreater(due, 100)
        self.assertEqual(self.store.claim(due - 1, 1), [])
        second, = self.store.claim(due, 1)
        self.assertEqual(second["attempts"], 2)
        self.assertNotEqual(first["owner"], second["owner"])
        self.assertFalse(self.store.ack(task_id, owner=first["owner"]))
        self.assertTrue(self.store.retry(task_id, "second failure", due, max_retry=1, owner=second["owner"]))
        self.assertEqual(self._job(task_id)["state"], "dead")
        self.assertEqual(self._job(task_id)["last_error"], "second failure")
        self.assertEqual(self.store.backlog_count(), 0)
        self.assertEqual(self.store.claim(due * 2, 1), [])

    def test_priority_and_dependencies(self):
        backfill = self.store.enqueue("backfill_fetch", {}, priority=1)
        realtime = self.store.enqueue("send_anchor", {})
        followup = self.store.enqueue("send_media", {}, depends_on=realtime)
        self.assertEqual(self.store.backlog_count(1), 1)
        self.assertEqual([row["id"] for row in self.store.claim(0, 10)], [realtime, backfill])
        self.assertTrue(self.store.ack(realtime))
        self.assertEqual([row["id"] for row in self.store.claim(0, 10)], [followup])

    def test_chinese_search_snippets_and_filters(self):
        key, _ = self.store.insert_message(1, 10, body="这是一条测试消息。", sender_id=2, source_at=100)
        self.store.insert_message(1, 11, body="这是一条测试消息。", sender_id=3, source_at=200)
        self.store.attach_media(key, kind="image")
        self.store.attach_media(key, kind="image")
        for term in ("测试", "测试消息"):
            rows = self.store.search(term, since=100, until=200, group_id=1, sender_id=2, kind="image")
            self.assertEqual([row["id"] for row in rows], [key])
            self.assertIn(term, rows[0]["snippet"])
        self.assertEqual(self.store.search("不存在"), [])
        literal, _ = self.store.insert_message(1, 12, body='ＡＢＣ "字面"')
        self.assertEqual([row["id"] for row in self.store.search('abc "字面"')], [literal])

    def test_like_fallback_and_index_rebuild(self):
        with tempfile.TemporaryDirectory() as root:
            with patch("storage._has_trigram", return_value=False), self.assertLogs("storage") as logs:
                with closing(Storage.open(root)) as fallback:
                    key, _ = fallback.insert_message(1, 1, body="验证中文 %_ 搜索")
                    self.assertEqual(fallback.search_mode, "like")
                    self.assertEqual([row["id"] for row in fallback.search("中文")], [key])
                    self.assertEqual([row["id"] for row in fallback.search("%_")], [key])
                    self.assertEqual(fallback.search("_缺席"), [])
                self.assertIn("LIKE", " ".join(logs.output))

            # Build the index, then simulate a deployment without the tokenizer.
            with closing(Storage.open(root)) as indexed:
                initial_mode = indexed.search_mode
                self.assertEqual(len(indexed.search("中文")), 1)
            with patch("storage._has_trigram", return_value=False), closing(Storage.open(root)) as fallback:
                key, _ = fallback.insert_message(1, 2, body="降级期间写入")
                self.assertEqual(fallback.search("降级期间")[0]["id"], key)
            with closing(Storage.open(root)) as restored:
                self.assertEqual(restored.search_mode, initial_mode)
                self.assertEqual(restored.search("降级期间")[0]["id"], key)

    def test_should_store_boundaries(self):
        config = cfg()
        image_limit = 20 * 1024**2
        video_limit = 50 * 1024**2
        self.assertEqual(should_store(image_limit, "image/png", config)[0], "store")
        decision, reason = should_store(image_limit + 1, "image/png", config)
        self.assertEqual(decision, "skip_too_large")
        self.assertIn("max_store_bytes", reason)
        self.assertEqual(should_store(video_limit, "video/mp4", config)[0], "store")
        self.assertEqual(should_store(video_limit + 1, "video", config)[0], "skip_too_large")
        self.assertEqual(should_store(11, None, {"media": {"max_store_bytes": 10}})[0], "skip_too_large")

    def test_msg_map_round_trip_and_constraints(self):
        self.store.set_msg_map(1, 20, -1001, 30, 4)
        row = self.store.get_msg_map(1, 20)
        self.assertEqual((row["tg_chat_id"], row["tg_message_id"], row["tg_topic_id"]), (-1001, 30, 4))
        self.assertEqual(self.store.msg_map_by_tg(-1001, 30), row)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.set_msg_map(1, 20, -1001, 31)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.set_msg_map(2, 20, -1001, 30, 5)
        self.store.set_msg_map(1, 20, -1001, 31, relation="part")
        self.assertEqual(self.store.msg_map_by_tg(-1001, 31)["qq_message_id"], 20)
        self.assertEqual(self.store.get_msg_map(1, 20), row)

    def test_restart_releases_unconfirmed_claim_only(self):
        with tempfile.TemporaryDirectory() as root:
            with closing(Storage.open(root)) as first:
                done = first.enqueue("send_anchor", {})
                inflight = first.enqueue("send_anchor", {})
                jobs = first.claim(0, 2)
                first.ack(done, owner=jobs[0]["owner"])
                with self.assertRaisesRegex(RuntimeError, "已有写入进程"):
                    Storage.open(root)
            with closing(Storage.open(root)) as restarted:
                job, = restarted.claim(0, 2)
                self.assertEqual((job["id"], job["attempts"]), (inflight, 2))
                self.assertNotEqual(job["owner"], jobs[1]["owner"])

    def test_backfill_checkpoint_and_route_versions(self):
        self.assertIsNone(self.store.get_backfill_state(1))
        self.store.set_backfill_state(1, 10, 100, 1, updated_at=200)
        self.store.set_backfill_state(1, 9, 90, 2, paused=True, updated_at=300)
        self.assertEqual(tuple(self.store.get_backfill_state(1)), (1, 9, 90, 2, 1, 300))
        first = self.store.set_route(1, -1001, "supergroup", {"text": 10})
        self.assertEqual(self.store.set_route(1, -1001, "supergroup", {"text": 10}), first)
        self.assertNotEqual(self.store.set_route(1, -1002, "channel"), first)

    def test_config_tables_merge_with_plan_defaults(self):
        config_file = self.root / "bridge.toml"
        config_file.write_text(
            'tg_token = "fake"\n[media]\nmax_store_bytes = 7\n'
            '[storage]\nroot = "/tmp/custom"\n[outbox]\nmax_retry = 2\n'
            '[ratelimit]\ntg_global_per_sec = 15\n[archive]\ntarget_kind = "channel"\n',
            encoding="utf-8",
        )
        config = bridge.Config.load(config_file)
        self.assertEqual(config.media, {
            "max_store_bytes": 7, "max_store_video_bytes": 52428800, "keep_originals": True,
            "trusted_origins": (), "resolve_file_ids": False, "export_root": "", "download_timeout_seconds": 30,
        })
        self.assertEqual(config.storage, {
            "root": "/tmp/custom", "soft_limit_gb": 20, "hard_limit_gb": 40, "retention_days": 0,
        })
        self.assertEqual(config.outbox, {"max_backlog": 5000, "max_retry": 2, "late_after_seconds": 300})
        self.assertEqual(config.ratelimit, {
            "tg_per_chat_per_min": 20, "tg_global_per_sec": 15, "tg_history_per_sec": 5, "qq_per_group_per_min": 10,
        })
        self.assertEqual(config.archive, {"target_kind": "channel", "allow_backfill": True, "backfill_page_size": 50})


class TestArchiveDelivery(unittest.TestCase):
    def test_enqueue_failure_rolls_back_message_and_index(self):
        async def exercise(store):
            b = bridge.Bridge(config, store)
            event = qq_event([{"type": "text", "data": {"text": "事务回滚测试"}}])
            with patch.object(store, "enqueue", side_effect=sqlite3.OperationalError("write failed")):
                with self.assertRaises(sqlite3.OperationalError):
                    await b.on_onebot_event(event)
            self.assertIsNone(store.message_by_qq(config.qq_group_id, 1))
            self.assertEqual(store.search("事务回滚"), [])
            self.assertEqual(store.backlog_count(), 0)

        config = cfg()
        with tempfile.TemporaryDirectory() as root, closing(Storage.open(root, config)) as store:
            asyncio.run(exercise(store))

    def test_restart_sends_fragments_to_tg_stub_and_persists_mappings(self):
        config = cfg(dry_run=False, max_text=4096)
        moved = cfg(dry_run=False, max_text=4096, tg_chat_id=-1002)
        body = "  " + "😊中文\n" * 1300 + "尾  "
        message = qq_event([{"type": "text", "data": {"text": body}}], card="😊" * 100)
        message["time"] = 1_700_000_000

        async def call(_, method, **params):
            request = SimpleNamespace(match_info={"method": method}, json=AsyncMock(return_value=params))
            response = await stub_tg.record(request)
            return json.loads(response.text)["result"]

        async def ingest(store):
            b = bridge.Bridge(config, store)
            await b.on_onebot_event(message)
            self.assertEqual(store.message_by_qq(config.qq_group_id, 1)["body"], body)
            self.assertGreater(store.backlog_count(), 1)
            self.assertEqual(len(store.claim(now_ms(), 1)), 1)
            self.assertEqual(stub_tg.SENT, [])

        async def deliver(store):
            restarted = bridge.Bridge(moved, store)
            restarted.tg = bridge.Telegram(moved, None)
            while await restarted._send_next():
                pass
            self.assertEqual(store.backlog_count(), 0)
            row = store.get_msg_map(config.qq_group_id, 1)
            self.assertEqual(row["tg_message_id"], 1)
            self.assertEqual(store.msg_map_by_tg(config.tg_chat_id, 2)["relation"], "part")
            await restarted.on_onebot_event(message)
            self.assertFalse(await restarted._send_next())

        with tempfile.TemporaryDirectory() as root, patch.object(stub_tg, "SENT", []):
            with closing(Storage.open(root, config)) as store:
                asyncio.run(ingest(store))
            # Existing jobs retain the TG chat captured at ingest time.
            with closing(Storage.open(root, moved)) as store:
                with patch.object(bridge.Telegram, "call", new=call):
                    asyncio.run(deliver(store))
            self.assertTrue(all(item["params"]["chat_id"] == config.tg_chat_id for item in stub_tg.SENT))
            texts = [item["params"]["text"] for item in stub_tg.SENT]
            self.assertGreater(len(texts), 1)
            self.assertTrue(all(len(text.encode("utf-16-le")) // 2 <= 4096 for text in texts))
            # 表头带短归档编号（前缀是可选符号，默认全角井号，避免被当话题标签）
            self.assertTrue(all(config.id_prefix in text.partition("\n")[0] for text in texts))
            self.assertEqual("".join(text.partition("\n")[2] for text in texts), body)

    def test_collection_continues_while_sender_waits_then_retries(self):
        config = cfg(dry_run=False, tg_to_qq=False)
        messages = [
            qq_event([{"type": "text", "data": {"text": content}}], msg_id=index)
            for index, content in enumerate(("发送受阻", "采集继续"), 1)
        ]

        async def exercise(store):
            sending = asyncio.Event()
            captured = asyncio.Event()
            delivered = asyncio.Event()
            release_send = asyncio.Event()

            async def receive(_, on_event):
                await on_event(messages[0])
                await sending.wait()
                await on_event(messages[1])
                captured.set()
                await asyncio.Future()

            async def call(_, method, **params):
                self.assertEqual(method, "sendMessage")
                if "发送受阻" in params["text"]:
                    sending.set()
                    await release_send.wait()
                    raise TimeoutError
                delivered.set()
                return {"message_id": 2}

            b = bridge.Bridge(config, store)
            with patch.object(bridge.OneBot, "run", new=receive), patch.object(bridge.Telegram, "call", new=call):
                task = asyncio.create_task(b.run())
                try:
                    await asyncio.wait_for(captured.wait(), timeout=2)
                    self.assertEqual(len(store.search("采集继续")), 1)
                    self.assertEqual(store.backlog_count(), 2)
                    self.assertFalse(delivered.is_set())
                    release_send.set()
                    await asyncio.wait_for(delivered.wait(), timeout=2)
                    self.assertEqual(store.get_msg_map(config.qq_group_id, 2)["tg_message_id"], 2)
                    self.assertEqual(store.backlog_count(), 1)
                    self.assertIsNone(store.get_msg_map(config.qq_group_id, 1))
                finally:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task

        with tempfile.TemporaryDirectory() as root, closing(Storage.open(root, config)) as store:
            asyncio.run(exercise(store))

    def test_dry_run_marks_done_without_calling_telegram(self):
        config = cfg()

        async def exercise(store):
            b = bridge.Bridge(config, store)
            b.tg = SimpleNamespace(call=AsyncMock())
            await b.on_onebot_event(qq_event([{"type": "text", "data": {"text": "只写日志"}}]))
            self.assertTrue(await b._send_next())
            b.tg.call.assert_not_awaited()
            self.assertEqual(b.send_log, [("tg", "只写日志")])
            self.assertEqual(store.backlog_count(), 0)
            self.assertEqual(store.db.execute("SELECT state FROM outbox").fetchone()[0], "done")
            self.assertIsNone(store.get_msg_map(config.qq_group_id, 1))

        with tempfile.TemporaryDirectory() as root, closing(Storage.open(root, config)) as store:
            asyncio.run(exercise(store))
