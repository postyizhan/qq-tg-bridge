"""Synthetic OneBot media contracts and Telegram album responses."""

import asyncio
import errno
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import asynccontextmanager, closing
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiohttp

import bridge
import qq_media
from archive_reader import Archive, QueryError
from test_bridge import qq_event
from test_qq_media import LOCATOR, PNG, QQStub, Response, TelegramStub, multipart_fields

ORIGIN = "https://files.example.invalid"
BODY = b"\x00\xffbinary\noriginal"
MP4 = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 30


def segment(kind, name, **source):
    return {"type": kind, "data": {"name": name, **source}}


class AlbumResponse(Response):
    def __init__(self, result):
        super().__init__(json.dumps({"ok": True, "result": result}).encode())


class AlbumTelegram(TelegramStub):
    malformed = False
    collide = False

    @asynccontextmanager
    async def post(self, url, **kwargs):
        if not url.endswith("/sendMediaGroup"):
            async with super().post(url, **kwargs) as response:
                yield response
            return
        fields = await multipart_fields(kwargs["data"])
        self.calls.append(("sendMediaGroup", fields))
        items = json.loads(fields["media"])
        result = [
            {"message_id": 100 * len(self.calls) + i, "chat": {"id": int(fields["chat_id"])},
             "message_thread_id": int(fields["message_thread_id"])}
            for i in range(len(items))
        ]
        if self.collide:
            result[-1]["message_id"] = 90
        yield AlbumResponse(result[:-1] if self.malformed else result)


class TestQQOriginals(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def runtime(self, store, responses=(), *, media=None, tg=None, routes=None, **settings):
        cfg = bridge.Config(routes=routes or [bridge.Route(101, -201, "qq_to_tg", tg_topic_live=12,
                                                           tg_topic_history=29)],
                            tg_token="100091:synthetic", dry_run=False,
                            media={"trusted_origins": [ORIGIN], **(media or {})}, **settings)
        runtime = bridge.Bridge(cfg, store)
        runtime.media_session = QQStub(*responses)
        runtime.tg = bridge.Telegram(cfg, tg or AlbumTelegram())
        return runtime

    async def fetch(self, runtime):
        while await runtime._fetch_next():
            pass

    async def send(self, runtime):
        while await runtime._send_next():
            pass

    async def test_named_attachments_and_video_use_independent_limits_and_exact_bytes(self):
        first, second, video = (ORIGIN + suffix for suffix in ("/a?sig=fixture", "/b?sig=other", "/v"))
        event = qq_event([
            segment("file", "first.bin", url=first, file_size=str(len(BODY)), mime="application/x-fixture"),
            segment("attachment", "second.bin", url=second),
            segment("video", "fixture.mp4", url=video),
            {"type": "text", "data": {"text": "caption " + first}},
        ], group=101)
        event["raw_message"] = f"[CQ:file,url={first}] [CQ:video,url={video}]"
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY), Response(BODY), Response(MP4)],
                                   media={"max_store_bytes": len(BODY), "max_store_video_bytes": len(MP4)})
            await runtime.on_onebot_event(event)
            saved = store.message_by_qq(101, event["message_id"])
            self.assertNotIn("sig=", saved["raw_json"] + saved["body"])
            await self.fetch(runtime)
            rows = store.db.execute("SELECT * FROM media ORDER BY ordinal").fetchall()
            self.assertEqual([(r["kind"], r["original_name"], r["state"]) for r in rows],
                             [("file", "first.bin", "stored"), ("attachment", "second.bin", "stored"),
                              ("video", "fixture.mp4", "stored")])
            self.assertEqual(store.original_bytes(), len(BODY) + len(MP4))
            self.assertEqual((self.root / rows[0]["relative_path"]).read_bytes(), BODY)
            reader = Archive(self.root)
            result, data = reader._run({"version": 1, "op": "file", "archive_id": saved["archive_key"],
                                        "media_id": str(rows[0]["id"]), "fetch": True}, os.geteuid())
            self.assertEqual(result["declared_bytes"], len(BODY))
            self.assertEqual(result["declared_mime"], "application/x-fixture")
            self.assertEqual(result["source_kind"], "file")
            self.assertEqual(result["mime"], "application/octet-stream")
            with closing(data):
                self.assertEqual(data.read(), BODY)
            await runtime.on_onebot_event(qq_event([], group=101, msg_id=2))
            other = store.message_by_qq(101, 2)
            with self.assertRaisesRegex(QueryError, "not_found"):
                reader._run({"version": 1, "op": "file", "archive_id": other["archive_key"],
                             "media_id": str(rows[0]["id"]), "fetch": True}, os.geteuid())
            with reader._connect(float("inf")) as db, self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                db.execute("UPDATE media SET original_name = 'changed'")
            await self.send(runtime)
            self.assertEqual([method for method, _ in runtime.tg.session.calls],
                             ["sendMediaGroup", "sendVideo", "sendMessage"])
            first_items = json.loads(runtime.tg.session.calls[0][1]["media"])
            self.assertIn("caption [媒体]", first_items[0]["caption"])
            self.assertNotIn("caption", first_items[1])
            self.assertEqual(json.loads(runtime.tg.session.calls[1][1]["data"]["reply_parameters"]),
                             {"message_id": 100})

    async def test_album_bounds_budget_and_anchor_in_frozen_history_topic(self):
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY)] * 11, ratelimit={"tg_history_per_sec": 10})
            event = qq_event([segment("file", f"{i}.bin", url=ORIGIN + f"/{i}") for i in range(11)], group=101)
            with store.transaction():
                runtime.archive_qq_message(event, runtime.cfg.qq_routes[101], mirror=True, history=True)
            await self.fetch(runtime)
            self.assertTrue(await runtime._send_next())
            self.assertEqual([method for method, _ in runtime.tg.session.calls], ["sendMediaGroup"])
            _, fields = runtime.tg.session.calls[-1]
            media = json.loads(fields["media"])
            self.assertEqual(len(media), 10)
            self.assertTrue(media[0]["caption"].startswith("[历史] "))
            self.assertTrue(all("caption" not in item for item in media[1:]))
            self.assertEqual(fields["message_thread_id"], b"29")
            self.assertNotIn("reply_parameters", fields)
            self.assertEqual([fields[item["media"].removeprefix("attach://")] for item in media], [BODY] * 10)
            runtime.clock = lambda: bridge.now_ms() + 1001
            await self.send(runtime)
            self.assertEqual(runtime.tg.session.calls[-1][0], "sendDocument")
            self.assertEqual(json.loads(runtime.tg.session.calls[-1][1]["data"]["reply_parameters"]),
                             {"message_id": 100})
            self.assertEqual(store.db.execute("SELECT sum(units) FROM tg_egress_spend").fetchone()[0], 11)
            self.assertEqual(store.db.execute("SELECT count(*) FROM msg_map WHERE relation='anchor'").fetchone()[0], 1)
            self.assertEqual(store.db.execute("SELECT count(*) FROM msg_map WHERE relation='media'").fetchone()[0], 10)

    async def test_uncertain_album_preserves_originals_and_records_no_partial_mapping(self):
        tg = AlbumTelegram()
        tg.malformed = True
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY)] * 2, tg=tg, outbox={"max_retry": 0})
            await runtime.on_onebot_event(qq_event(
                [segment("file", f"{i}.bin", url=ORIGIN + f"/{i}") for i in range(2)], group=101))
            await self.fetch(runtime)
            await self.send(runtime)
            self.assertEqual(store.db.execute("SELECT count(*) FROM media WHERE state='stored'").fetchone()[0], 2)
            self.assertEqual(store.db.execute("SELECT count(*) FROM msg_map").fetchone()[0], 0)
            self.assertEqual(store.db.execute("SELECT action, reason FROM tg_egress_events").fetchone()[:],
                             ("unknown", "invalid_tg_response"))

    async def test_album_mapping_conflict_rolls_back_every_result(self):
        tg = AlbumTelegram()
        tg.collide = True
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY)] * 2, tg=tg, outbox={"max_retry": 0})
            store.set_msg_map(101, 55, -201, 90)
            await runtime.on_onebot_event(qq_event(
                [segment("file", f"{i}.bin", url=ORIGIN + f"/{i}") for i in range(2)], group=101))
            await self.fetch(runtime)
            await self.send(runtime)
            self.assertIsNone(store.msg_map_by_tg(-201, 100))
            self.assertEqual(store.msg_map_by_tg(-201, 90)["qq_message_id"], 55)
            self.assertEqual(store.db.execute("SELECT action, reason FROM tg_egress_events").fetchone()[:],
                             ("unknown", "tg_mapping_conflict"))

    async def test_album_reservations_share_chat_budget_across_topics(self):
        routes = [bridge.Route(group, -201, "qq_to_tg", tg_topic_live=topic)
                  for group, topic in ((101, 12), (102, 18))]
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY)] * 4, routes=routes,
                                   ratelimit={"tg_per_chat_per_min": 3})
            now = bridge.now_ms()
            runtime.clock = lambda: now
            for group in (101, 102):
                await runtime.on_onebot_event(qq_event(
                    [segment("file", f"{i}.bin", url=ORIGIN + f"/{i}") for i in range(2)], group=group))
            await self.fetch(runtime)
            bot_id = 100091
            self.assertTrue(store.egress.bind(bot_id, 0))
            job, spec = runtime._claim_tg_job((101,), bot_id)
            self.assertEqual(store.egress.held(job)["units"], 2)
            self.assertIsNone(runtime._claim_tg_job((102,), bot_id))

            async def start():
                return runtime._start_tg_job(job)

            result = await runtime._attempt_tg_job(spec, self.root, start)
            self.assertTrue(runtime._finish_tg_job(job, spec, result))
            self.assertIsNone(runtime._claim_tg_job((102,), bot_id))
            now += 60_001
            await self.send(runtime)
            fields = runtime.tg.session.calls[-1][1]
            self.assertEqual(fields["message_thread_id"], b"18")
            self.assertNotIn("reply_parameters", fields)
            self.assertIn("caption", json.loads(fields["media"])[0])

    async def test_event_paths_are_blocked_and_helper_paths_are_pinned_to_export_root(self):
        export = self.root / "export"
        export.mkdir(mode=0o700)
        name = export / "ok.bin"
        name.write_bytes(BODY)
        link = export / "link"
        link.symlink_to(name)
        outside = self.root / "outside.bin"
        outside.write_bytes(BODY)
        hardlink = export / "hard"
        os.link(outside, hardlink)
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, media={"resolve_file_ids": True, "export_root": str(export)})
            runtime.onebot = AsyncMock()
            runtime.onebot.call.side_effect = [
                {"status": "ok", "retcode": 0, "data": {"file": str(path)}}
                for path in (name, link, export / ".." / export.name / name.name, hardlink, outside)
            ]
            event = qq_event([
                segment("file", "event.bin", file=str(name)),
                segment("file", "resolved.bin", file_id="fixture-ok"),
                segment("file", "symlink.bin", file_id="fixture-symlink"),
                segment("file", "traversal.bin", file_id="fixture-traversal"),
                segment("file", "hardlink.bin", file_id="fixture-hardlink"),
                segment("file", "outside.bin", file_id="fixture-outside"),
            ], group=101)
            event["raw_message"] = f"[CQ:file,file={name}]"
            await runtime.on_onebot_event(event)
            await self.fetch(runtime)
            self.assertEqual(runtime.onebot.call.await_count, 5)
            self.assertEqual(runtime.media_session.calls, [])
            rows = store.db.execute("SELECT * FROM media ORDER BY ordinal").fetchall()
            self.assertEqual([r["reason"] for r in rows],
                             ["blocked_locator", None] + ["blocked_export_path"] * 4)
            self.assertEqual((self.root / rows[1]["relative_path"]).read_bytes(), BODY)
            self.assertNotIn(str(name), store.message_by_qq(101, event["message_id"])["raw_json"])
        with self.assertRaisesRegex(qq_media.MediaError, "source_changed"):
            with qq_media._open_export(str(export), str(name)) as (file, size):
                self.assertEqual(file.read(), BODY)
                name.replace(export / "older.bin")
                name.write_bytes(b"x" * size)

    async def test_cq_only_locator_copies_are_removed_without_source_resolution(self):
        locator = "https://[::1]/fixture?signature=secret&expires=42"
        event = qq_event("ordinary text " + locator, group=101)
        event["raw_message"] = f"[CQ:attachment,url={locator.replace('&', '&amp;')}]"
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            await runtime.on_onebot_event(event)
            message = store.message_by_qq(101, 1)
            self.assertEqual(message["body"], "ordinary text [媒体]")
            self.assertNotIn("signature", message["raw_json"])
            self.assertFalse(await runtime._fetch_next())

    async def test_locator_aliases_are_never_display_names(self):
        alias = "synthetic-file-id.bin"
        event = qq_event([
            segment("file", alias, file_name=alias, filename=alias, file=alias, file_id=alias),
            segment("file", "meeting notes.txt", file_id="synthetic-reference"),
            {"type": "file", "data": {"file": "ambiguous-handle.bin"}},
        ], group=101)
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            self.assertTrue(await runtime.on_onebot_event(event))
            await self.fetch(runtime)
            await self.send(runtime)
            saved = store.message_by_qq(101, 1)
            files = store.db.execute("SELECT id, original_name, state FROM media ORDER BY id").fetchall()
            self.assertEqual([row["original_name"] for row in files], [None, "meeting notes.txt", None])
            self.assertEqual([row["state"] for row in files], ["failed", "failed", "failed"])
            selector = {"version": 1, "archive_id": saved["archive_key"]}
            reader = Archive(self.root)
            detail, _ = reader._run(selector | {"op": "get"}, os.geteuid())
            for row in files:
                result, _ = reader._run(selector | {"op": "file", "media_id": str(row["id"])}, os.geteuid())
                self.assertEqual(result["original_name"], row["original_name"])
            summary = runtime.tg.session.calls[-1][1]["json"]["text"]
            for visible in (saved["body"], saved["raw_json"], saved["search_text"], str(detail), summary):
                self.assertNotIn(alias, visible)
                self.assertNotIn("ambiguous-handle.bin", visible)
                self.assertIn("meeting notes.txt", visible)

    async def test_unverifiable_existing_name_is_hidden_from_query_and_saved_summary(self):
        alias = "old-synthetic-reference.bin"
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            group = 101
            route_id = store.route_ids[group]
            msg, _ = store.insert_message(
                group, 20, route_id=route_id, body=f"caption [file {alias}]",
                raw_json={"message": [segment("file", alias)]},
            )
            media = store.attach_media(msg, kind="file", original_name=alias, state="failed",
                                       reason="unsupported_source", source_kind="file")
            anchor = store.enqueue("send_anchor", {"text": f"caption [file {alias}]"}, message_id=msg)
            store.enqueue("send_part", {"text": alias[:10], "media_summary": True},
                          message_id=msg, depends_on=anchor)
            await self.send(runtime)
            self.assertEqual(len(runtime.tg.session.calls), 2)
            self.assertNotIn(alias[:10], str(runtime.tg.session.calls))
            store.db.execute("ALTER TABLE media DROP COLUMN name_checked")
            reader = Archive(self.root)
            selector = {"version": 1, "archive_id": store.get_message(msg)["archive_key"]}
            detail, _ = reader._run(selector | {"op": "get"}, os.geteuid())
            saved, _ = reader._run(selector | {"op": "file", "media_id": str(media)}, os.geteuid())
            search, _ = reader._run({"version": 1, "op": "search", "query": "caption"}, os.geteuid())
            self.assertEqual(len(search["results"]), 1)
            self.assertIsNone(saved["original_name"])
            self.assertIsNone(detail["message"]["media"][0]["original_name"])
            self.assertNotIn(alias, str((detail, search, runtime.tg.session.calls)))
            self.assertEqual(store.get_media(media, msg)["original_name"], alias)
            hidden, _ = reader._run({"version": 1, "op": "search", "query": alias}, os.geteuid())
            self.assertEqual(hidden["results"], [])

    async def test_file_and_video_status_summary_replies_after_text_retry_on_saved_route(self):
        event = qq_event([
            {"type": "text", "data": {"text": "fixture anchor text"}},
            segment("file", "expired.bin", url=ORIGIN + "/expired"),
            segment("video", "exceeds-video.mp4", url=ORIGIN + "/oversize"),
            segment("file", "archive-only.bin", url=ORIGIN + "/saved"),
            segment("file", "no-source.bin"),
        ], group=101)
        tg = AlbumTelegram()
        tg.statuses["sendMessage"] = [503, 200]
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(status=410), Response(MP4), Response(BODY)], tg=tg,
                                   media={"max_store_bytes": 100, "max_store_video_bytes": len(MP4) - 1})
            await runtime.on_onebot_event(event)
            self.assertIn("fixture anchor text", store.message_by_qq(101, 1)["body"])
            with patch.object(bridge, "TG_DOCUMENT_MAX", len(BODY) - 1):
                await self.fetch(runtime)
            self.assertTrue(await runtime._send_next())
            self.assertEqual(len(tg.calls), 1)
            for phrase in ("expired.bin原件未保存 source_unavailable", "exceeds-video.mp4原件未保存 oversize",
                           "archive-only.bin原件已保存", "TG archive-only.bin未发送 tg_payload_limit",
                           "no-source.bin原件未保存 missing_locator"):
                self.assertEqual(len(store.search(phrase)), 1)
            retry_at = store.db.execute("SELECT next_attempt_at FROM outbox WHERE kind = 'send_anchor'").fetchone()[0]
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, tg=tg, routes=[bridge.Route(101, -999, "qq_to_tg", tg_topic_live=88)])
            runtime.clock = lambda: retry_at
            await self.send(runtime)
            self.assertEqual([method for method, _ in tg.calls], ["sendMessage"] * 3)
            summary = tg.calls[-1][1]["json"]
            self.assertEqual((summary["chat_id"], summary["message_thread_id"]), (-201, 12))
            self.assertEqual(summary["reply_parameters"], {"message_id": 2})
            self.assertEqual(summary["text"].count("archive-only.bin"), 1)
            self.assertIn("附件过大，仅本地存档", summary["text"])
            self.assertIn("附件未存档", summary["text"])
            for internal_code in ("source_unavailable", "oversize", "tg_payload_limit", "missing_locator"):
                self.assertNotIn(internal_code, summary["text"])
            saved = store.db.execute("SELECT * FROM media WHERE original_name='archive-only.bin'").fetchone()
            self.assertEqual((saved["state"], saved["mirror_reason"]), ("stored", "tg_payload_limit"))
            self.assertEqual((self.root / saved["relative_path"]).read_bytes(), BODY)

    async def test_general_sources_reject_redirect_and_private_dns_and_keep_image_allowlist(self):
        event = qq_event([
            segment("file", "redirect.bin", url=ORIGIN + "/redirect"),
            segment("file", "private.bin", url="https://127.0.0.1/object"),
            segment("image", None, url=ORIGIN + "/not-qq-image"),
            segment("record", None, file="opaque-fixture"),
            segment("sticker", "fixture.webp", url=ORIGIN + "/sticker"),
        ], group=101)
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(status=302, headers={"Location": "https://127.0.0.1/"}),
                                           Response(BODY)])
            await runtime.on_onebot_event(event)
            await self.fetch(runtime)
            self.assertEqual(runtime.media_session.calls, [(ORIGIN + "/redirect", {"allow_redirects": False}),
                                                           (ORIGIN + "/sticker", {"allow_redirects": False})])
            self.assertEqual([tuple(row) for row in store.db.execute("SELECT kind, reason FROM media ORDER BY ordinal")],
                             [("file", "redirect_blocked"), ("file", "blocked_locator"),
                              ("image", "blocked_locator"), ("voice", "unsupported_source"), ("sticker", None)])
        with patch.object(aiohttp.ThreadedResolver, "resolve", new_callable=AsyncMock) as resolver:
            resolver.return_value = [{"host": "8.8.8.8"}, {"host": "::ffff:127.0.0.1"}]
            checker = qq_media.QQImageResolver(qq_media.trusted_hosts([ORIGIN]))
            with self.assertRaisesRegex(qq_media.MediaError, "blocked_address"):
                await checker.resolve("files.example.invalid", 443)
            await checker.close()

    async def test_restart_after_publication_deduplicates_and_keeps_orphan_for_quarantine(self):
        originals = [segment("file", f"{i}.bin", url=ORIGIN + f"/{i}") for i in range(3)]
        storage = {"hard_limit_gb": len(BODY) / 1024**3}
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY)], storage=storage)
            await runtime.on_onebot_event(qq_event(originals, group=101))
            with patch.object(store, "update_media", side_effect=RuntimeError("synthetic interruption")):
                with self.assertRaisesRegex(RuntimeError, "synthetic interruption"):
                    await runtime._fetch_next()
            published, = (self.root / "media" / "sha256").glob("*/*")
            before = published.stat()
            stale = self.root / "incoming" / "qq-image-stale.part"
            stale.write_bytes(b"partial")
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY), Response(BODY + b"x")], storage=storage)
            await self.fetch(runtime)
            states = store.db.execute("SELECT state, reason FROM media ORDER BY ordinal").fetchall()
            self.assertEqual([tuple(row) for row in states], [("stored", None), ("stored", None), ("failed", "disk_limit")])
            self.assertEqual([source for source, _ in runtime.media_session.calls], [ORIGIN + "/1", ORIGIN + "/2"])
            self.assertEqual(store.original_bytes(), len(BODY))
            self.assertEqual(published.stat().st_ino, before.st_ino)
            self.assertEqual(list(stale.parent.iterdir()), [stale])

    async def test_timeout_and_disk_errors_release_temporary_files(self):
        chunk_written = asyncio.Event()

        class Stalled(Response):
            async def iter_chunked(self, size):
                yield BODY
                chunk_written.set()
                await asyncio.Future()

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Stalled(), Response(BODY)], media={"download_timeout_seconds": 1},
                                   outbox={"max_retry": 0})
            for i in range(2):
                await runtime.on_onebot_event(qq_event(
                    [segment("file", f"{i}.bin", url=ORIGIN + f"/{i}")], group=101, msg_id=i + 1))
            self.assertTrue(await runtime._fetch_next())
            self.assertTrue(chunk_written.is_set())
            with patch.object(qq_media.os, "fsync", side_effect=OSError(errno.ENOSPC, "synthetic full disk")):
                self.assertTrue(await runtime._fetch_next())
            self.assertEqual(list((self.root / "incoming").iterdir()), [])
            self.assertEqual([row[0] for row in store.db.execute("SELECT reason FROM media ORDER BY ordinal, id")],
                             ["source_transport_error", "disk_limit"])

    async def test_error_codes_hidden_from_tg_but_retained_in_search_and_query(self):
        event = qq_event([
            {"type": "text", "data": {"text": "含多种附件"}},
            segment("file", "unsupported.pdf", file_id="ref-1"),
            segment("file", "blocked.zip", url="https://127.0.0.1/bad"),
            segment("file", "big.bin", url=ORIGIN + "/big"),
            segment("image", None, url=LOCATOR),
        ], group=101, msg_id=88)
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, [Response(BODY), Response(PNG)],
                                   media={"max_store_bytes": max(len(BODY), len(PNG))})
            with patch.object(bridge, "TG_DOCUMENT_MAX", len(BODY) - 1):
                await runtime.on_onebot_event(event)
                await self.fetch(runtime)
            await self.send(runtime)
            # 1 张有效图片 + 失败附件提示合并为单条 sendPhoto caption，无内部错误码
            self.assertEqual([m for m, _ in runtime.tg.session.calls], ["sendPhoto"])
            caption = runtime.tg.session.calls[0][1]["data"]["caption"].decode("utf-8")
            self.assertIn("unsupported.pdf · 附件未存档", caption)
            self.assertIn("blocked.zip · 附件未存档", caption)
            self.assertIn("big.bin · 附件过大，仅本地存档", caption)
            for code in ("unsupported_source", "blocked_locator", "tg_payload_limit", "original_missing"):
                self.assertNotIn(code, caption)
            # 本地检索与只读查询仍完整保留内部码
            for code in ("unsupported_source", "blocked_locator", "tg_payload_limit"):
                self.assertEqual(len(store.search(code)), 1)
            reader = Archive(self.root)
            detail, _ = reader._run({"version": 1, "op": "get", "qq_group_id": "101", "qq_message_id": "88"},
                                    os.geteuid())
            reasons = {item["original_name"]: (item["reason"], item["mirror_reason"]) for item in detail["message"]["media"]}
            self.assertEqual(reasons["unsupported.pdf"], ("unsupported_source", None))
            self.assertEqual(reasons["blocked.zip"], ("blocked_locator", None))
            self.assertEqual(reasons["big.bin"], (None, "tg_payload_limit"))
