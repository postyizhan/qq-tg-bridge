"""Synthetic QQ image ingestion and Telegram delivery tests."""

import base64
import asyncio
import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import asynccontextmanager, closing
from email import policy
from email.parser import BytesParser
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiohttp

import bridge
import egress_ops
import qq_media
from test_bridge import qq_event


PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/lr8AAAAASUVORK5CYII="
)
LOCATOR = "https://multimedia.nt.qq.com.cn/image?signature=synthetic"


class Response:
    def __init__(self, body=b"", *, status=200, message_id=1, headers=None):
        self.body = body
        self.status = status
        self.headers = headers or {}
        self.content_length = None
        self.content = self
        self.message_id = message_id

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    async def iter_chunked(self, size):
        for start in range(0, len(self.body), min(size, 7)):
            yield self.body[start:start + min(size, 7)]

    async def json(self, **kwargs):
        return {"ok": True, "result": {"message_id": self.message_id}}


class TelegramStub:
    def __init__(self):
        self.calls = []
        self.statuses = {}

    @asynccontextmanager
    async def post(self, url, **kwargs):
        if "data" in kwargs:
            kwargs["data"] = await multipart_fields(kwargs["data"])
        method = url.rsplit("/", 1)[-1]
        self.calls.append((method, kwargs))
        statuses = self.statuses.get(method)
        if method == "sendMediaGroup" and not statuses:
            fields = kwargs["data"]
            messages = [{"message_id": 100 * len(self.calls) + index,
                         "chat": {"id": int(fields["chat_id"])},
                         **({"message_thread_id": int(fields["message_thread_id"])}
                            if "message_thread_id" in fields else {})}
                        for index, _ in enumerate(json.loads(fields["media"]))]
            yield Response(json.dumps({"ok": True, "result": messages}).encode())
            return
        yield Response(message_id=len(self.calls), status=statuses.pop(0) if statuses else 200)


class QQStub:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((str(url), kwargs))
        return self.responses.pop(0) if self.responses else Response(PNG)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass


async def multipart_fields(form):
    class Writer:
        def __init__(self):
            self.body = bytearray()

        async def write(self, data):
            self.body.extend(data)

    payload = form()
    writer = Writer()

    async def write_file(part, writer):
        await writer.write(part._value.read())

    # Keep the real multipart framing, with a synchronous fixture-sized file read.
    with patch.object(aiohttp.payload.BufferedReaderPayload, "write", new=write_file):
        await payload.write(writer)
    header = f"Content-Type: {payload.content_type}\r\n\r\n".encode()
    message = BytesParser(policy=policy.default).parsebytes(header + writer.body)
    return {part.get_param("name", header="content-disposition"): part.get_payload(decode=True)
            for part in message.iter_parts()}


class TestQQMedia(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.route = bridge.Route(101, -201, "qq_to_tg", tg_topic_live=12)

    def config(self, *routes, **options):
        return bridge.Config(routes=list(routes or (self.route,)), tg_token="100091:synthetic",
                             **{"dry_run": False, **options})

    def image_event(self, *locators, msg_id=1, group=101):
        return qq_event([{"type": "image", "data": {"url": url}} for url in locators],
                        group=group, msg_id=msg_id)

    def runtime(self, store, config=None, source=None, tg=None):
        config = config or self.config()
        runtime = bridge.Bridge(config, store)
        runtime.media_session = source or QQStub()
        runtime.tg = bridge.Telegram(config, tg or TelegramStub())
        return runtime

    async def drain_sends(self, runtime):
        while await runtime._send_next():
            pass

    async def test_ingest_uploads_exact_archived_bytes_to_route_topic(self):
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            tg = runtime.tg.session
            await runtime.on_onebot_event(self.image_event(LOCATOR))
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)

            self.assertEqual([method for method, _ in tg.calls], ["sendPhoto"])
            _, request = tg.calls[-1]
            self.assertIn("data", request, "Telegram received a URL instead of a multipart original")
            fields = request["data"]
            self.assertNotIn("reply_parameters", fields)
            caption = fields.pop("caption").decode("utf-8")
            self.assertNotIn("[图片]", caption)
            self.assertIn(store.message_by_qq(101, 1)["archive_key"][:8], caption)
            self.assertEqual(fields, {"chat_id": b"-201", "message_thread_id": b"12", "photo": PNG})
            self.assertEqual(store.get_msg_map(101, 1)["relation"], "anchor")
            original, = store.db.execute("SELECT * FROM media")
            self.assertEqual(original["state"], "stored")
            self.assertEqual(original["sha256"], hashlib.sha256(PNG).hexdigest())
            self.assertEqual(original["bytes"], len(PNG))
            self.assertEqual(original["mime"], "image/png")
            self.assertEqual((self.root / original["relative_path"]).read_bytes(), PNG)

    async def test_multiple_images_duplicate_events_and_content(self):
        second = LOCATOR + "&image=second"
        event = self.image_event(LOCATOR, second)
        event["message"][0]["data"].update(file="../../fixture?.png", file_size=0, mime="text/html")
        event["message"][1]["data"].update(file="private\\fixture.png")
        event["message"].insert(1, {"type": "text", "data": {"text": "two images " + LOCATOR}})
        event["raw_message"] = f"[CQ:image,file={LOCATOR}] [CQ:image,url={second.replace('&', '&amp;')}]"
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            await runtime.on_onebot_event(event)
            await runtime.on_onebot_event(event)
            self.assertEqual(runtime.media_session.calls, [])
            self.assertEqual(store.backlog_count(), 2)
            message = store.message_by_qq(101, 1)
            self.assertNotIn("signature", message["raw_json"])
            self.assertNotIn("signature", message["body"])
            self.assertEqual(json.loads(message["raw_json"])["raw_message"], "[图片] [图片]")
            self.assertTrue(await runtime._fetch_next())
            self.assertTrue(await runtime._fetch_next())
            self.assertFalse(await runtime._fetch_next())
            await self.drain_sends(runtime)
            first, last = store.db.execute("SELECT * FROM media ORDER BY ordinal")
            self.assertEqual((first["ordinal"], last["ordinal"]), (0, 2))
            self.assertIsNone(first["original_name"])
            self.assertEqual(last["original_name"], "fixture.png")
            self.assertEqual(first["relative_path"], last["relative_path"])
            original = self.root / first["relative_path"]
            self.assertEqual(original.stat().st_mode & 0o777, 0o600)
            self.assertEqual(store.original_bytes(), len(PNG))
            self.assertEqual(list((self.root / "media" / "sha256").glob("*/*")), [original])
            self.assertEqual(list((self.root / "incoming").iterdir()), [])
            self.assertEqual([method for method, _ in runtime.tg.session.calls], ["sendMediaGroup"])
            fields = runtime.tg.session.calls[-1][1]["data"]
            self.assertNotIn("reply_parameters", fields)
            items = json.loads(fields["media"])
            self.assertEqual(len(items), 2)
            self.assertIn("two images [图片]", items[0]["caption"])
            self.assertEqual({k: v for k, v in items[0].items() if k != "caption"},
                             {"type": "photo", "media": "attach://item0"})
            self.assertEqual(items[1], {"type": "photo", "media": "attach://item1"})
            self.assertEqual((fields["item0"], fields["item1"]), (PNG, PNG))
            relations = [r["relation"] for r in store.db.execute("SELECT relation FROM msg_map ORDER BY tg_message_id")]
            self.assertEqual(relations, ["anchor", "media"])
            self.assertEqual(store.backlog_count(), 0)
            for row in store.db.execute("SELECT payload_json FROM outbox"):
                self.assertNotIn("signature", row["payload_json"])

    async def test_split_blocked_image_locator_is_removed_before_archive_and_delivery(self):
        start = "https://images.example.invalid/temporary?signature="
        end = "fixture-secret&expires=42"
        event = self.image_event(start + end)
        event["message"].extend([
            {"type": "text", "data": {"text": "普通文字之前 " + start}},
            {"type": "text", "data": {"text": end + " 普通文字之后"}},
        ])
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            self.assertTrue(await runtime.on_onebot_event(event))
            row = store.message_by_qq(101, 1)
            self.assertEqual(row["body"], "[图片]普通文字之前 [图片] 普通文字之后")
            fetch = store.db.execute("SELECT payload_json FROM outbox WHERE kind=?", (bridge.QQ_IMAGE_FETCH,))
            self.assertEqual(json.loads(fetch.fetchone()[0])["reason"], "blocked_locator")
            with self.assertLogs("bridge", "WARNING"):
                self.assertTrue(await runtime._fetch_next())
            anchor = store.db.execute("SELECT payload_json FROM outbox WHERE kind='send_anchor'").fetchone()[0]
            self.assertEqual(json.loads(anchor)["text"].partition("\n")[2], row["body"])
            self.assertNotIn("blocked_locator", anchor)
            for saved in (row["raw_json"], row["search_text"], anchor):
                self.assertNotIn(start, saved)
                self.assertNotIn(end, saved)
            self.assertEqual(runtime.media_session.calls, [])

    async def test_image_rows_and_fetch_jobs_roll_back_together(self):
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            enqueue = store.enqueue

            def fail_fetch(kind, *args, **kwargs):
                if kind == bridge.QQ_IMAGE_FETCH:
                    raise sqlite3.OperationalError("synthetic write failure")
                return enqueue(kind, *args, **kwargs)

            with patch.object(store, "enqueue", side_effect=fail_fetch), self.assertRaises(sqlite3.OperationalError):
                await runtime.on_onebot_event(self.image_event(LOCATOR))
            self.assertIsNone(store.message_by_qq(101, 1))
            self.assertEqual(store.db.execute("SELECT count(*) FROM media").fetchone()[0], 0)
            self.assertEqual(store.backlog_count(), 0)

    async def test_archive_only_and_ignored_routes(self):
        only = bridge.Route(101, -201, "tg_to_qq")
        disabled = bridge.Route(102, -202, enabled=False)
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(only, disabled))
            for group in (101, 102, 103):
                await runtime.on_onebot_event(self.image_event(LOCATOR, group=group))
            self.assertTrue(await runtime._fetch_next())
            self.assertFalse(await runtime._fetch_next())
            self.assertFalse(await runtime._send_next())
            self.assertEqual(runtime.tg.session.calls, [])
            self.assertEqual([tuple(row) for row in store.db.execute("SELECT kind, state FROM outbox")],
                             [(bridge.QQ_IMAGE_FETCH, "done")])
            self.assertEqual([row["group_id"] for row in store.search("图片原件已保存")], [101])

    async def test_missing_oversize_redirect_and_html_are_searchable_and_leave_no_partial(self):
        source = QQStub(Response(PNG), Response(status=302, headers={"Location": "https://example.invalid/"}),
                        Response(status=410), Response(b"<html>error</html>"))
        locators = (LOCATOR, LOCATOR + "&redirect=1", LOCATOR + "&expired=1", LOCATOR + "&html=1",
                    "https://multimedia.nt.qq.com.cn.example.invalid/", None)
        reasons = ("oversize", "redirect_blocked", "source_unavailable", "invalid_image", "blocked_locator",
                   "missing_locator")
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(media={"max_store_bytes": len(PNG) - 1}), source)
            for message_id, locator in enumerate(locators, 1):
                await runtime.on_onebot_event(self.image_event(locator, msg_id=message_id))
            with self.assertLogs("bridge", "WARNING") as logs:
                for reason in reasons:
                    self.assertTrue(await runtime._fetch_next())
                    self.assertEqual(len(store.search(f"图片原件未保存 {reason}")), 1)
            self.assertNotIn("signature", " ".join(logs.output))
            self.assertEqual(source.calls, [(locator, {"allow_redirects": False}) for locator in locators[:4]])
            self.assertEqual([row["reason"] for row in store.db.execute("SELECT * FROM media ORDER BY id")],
                             list(reasons))
            self.assertEqual(list((self.root / "incoming").iterdir()), [])
            self.assertEqual(list((self.root / "media").iterdir()), [])
            self.assertEqual(store.backlog_count(), len(locators))
            await self.drain_sends(runtime)
            self.assertEqual([method for method, _ in runtime.tg.session.calls], ["sendMessage"] * len(locators))
            self.assertFalse(store.db.execute("SELECT 1 FROM outbox WHERE payload_json LIKE '%signature%'").fetchone())

    async def test_capture_disabled_and_disk_limit_never_contact_source(self):
        for msg_id, reason, options in (
            (1, "capture_disabled", {"media": {"keep_originals": False}}),
            (2, "disk_limit", {"storage": {"hard_limit_gb": 0}}),
        ):
            with closing(bridge.Storage.open(self.root)) as store:
                runtime = self.runtime(store, self.config(**options))
                await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=msg_id))
                with self.assertLogs("bridge", "WARNING"):
                    self.assertTrue(await runtime._fetch_next())
                self.assertEqual(runtime.media_session.calls, [])
                self.assertEqual(store.search(reason)[0]["qq_message_id"], msg_id)

    async def test_locator_and_connection_resolver_reject_unsafe_destinations(self):
        for locator in ("http://multimedia.nt.qq.com.cn/a", "https://multimedia.nt.qq.com.cn:444/a",
                        "https://user:pass@multimedia.nt.qq.com.cn/a", "file:///tmp/image",
                        "https://multimedia.nt.qq.com.cn./a", "https://127.0.0.1/a"):
            with self.subTest(locator=locator), self.assertRaisesRegex(qq_media.MediaError, "blocked_locator"):
                qq_media.image_locator(locator)
        encoded = "https://multimedia.nt.qq.com.cn:443/a%2fb?signature=a%2B%2f"
        self.assertEqual(qq_media.image_locator(encoded).raw_path_qs, "/a%2fb?signature=a%2B%2f")
        public = {"host": "8.8.8.8"}
        with patch.object(aiohttp.ThreadedResolver, "resolve", new_callable=AsyncMock) as resolve:
            async with qq_media.image_session() as session:
                self.assertFalse(session.trust_env)
                self.assertFalse(session.auto_decompress)
                self.assertIsInstance(session.cookie_jar, aiohttp.DummyCookieJar)
                resolver = session.connector._resolver
                for address in ("127.0.0.1", "10.1.2.3", "169.254.169.254", "224.0.0.1", "::ffff:127.0.0.1", "::1"):
                    resolve.return_value = [public, {"host": address}]
                    with self.subTest(address=address), self.assertRaisesRegex(qq_media.MediaError, "blocked_address"):
                        await resolver.resolve("multimedia.nt.qq.com.cn", 443)
                resolve.return_value = [public]
                self.assertEqual(await resolver.resolve("multimedia.nt.qq.com.cn", 443), [public])

    async def test_fetch_runs_while_anchor_waits_and_cleans_partial_on_cancel(self):
        anchor_waiting = asyncio.Event()
        first_saved = asyncio.Event()
        partial_written = asyncio.Event()

        class SlowResponse(Response):
            async def iter_chunked(self, size):
                yield PNG[:16]
                partial_written.set()
                await asyncio.Future()

        source = QQStub(Response(PNG), SlowResponse())

        async def receive(_, callback):
            await callback(self.image_event(LOCATOR))
            await anchor_waiting.wait()
            await callback(self.image_event(LOCATOR + "&later=1", msg_id=2))
            await asyncio.Future()

        async def send(_, method, **params):
            self.assertEqual(method, "sendPhoto")
            anchor_waiting.set()
            await asyncio.Future()

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            save = store.update_image

            def saved(*args, **kwargs):
                save(*args, **kwargs)
                first_saved.set()

            with (patch.object(bridge.OneBot, "run", new=receive), patch.object(bridge.Telegram, "call", new=send),
                  patch.object(qq_media, "image_session", return_value=source),
                  patch.object(store, "update_image", side_effect=saved)):
                task = asyncio.create_task(runtime.run())
                try:
                    await asyncio.wait_for(first_saved.wait(), timeout=2)
                    await asyncio.wait_for(partial_written.wait(), timeout=2)
                    self.assertIsNone(store.get_msg_map(101, 1))
                    self.assertEqual(len(list((self.root / "incoming").iterdir())), 1)
                finally:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
            self.assertEqual(list((self.root / "incoming").iterdir()), [])
            row, = store.db.execute("SELECT * FROM outbox WHERE kind = ? AND state = 'pending'",
                                    (bridge.QQ_IMAGE_FETCH,))
            self.assertIn("&later=1", row["payload_json"])

    async def test_fetch_retry_and_restart_then_upload_retry_after_source_expires(self):
        source = QQStub(Response(status=503), Response(PNG), Response(status=410))
        tg = TelegramStub()
        tg.statuses["sendPhoto"] = [503]
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, source=source, tg=tg)
            await runtime.on_onebot_event(self.image_event(LOCATOR))
            with self.assertLogs("bridge", "WARNING"):
                self.assertTrue(await runtime._fetch_next())
            job, = store.db.execute("SELECT * FROM outbox WHERE kind = ?", (bridge.QQ_IMAGE_FETCH,))
            self.assertEqual((job["state"], job["last_error"]), ("pending", "source_http_error"))
            self.assertIn(LOCATOR, job["payload_json"])
            self.assertFalse(await runtime._fetch_next())
            # A process that dies with its next claim loses the owner on reopen.
            old_claim, = store.claim(job["next_attempt_at"], 1, kinds=(bridge.QQ_IMAGE_FETCH,))

        moved = self.config(bridge.Route(101, -901, "qq_to_tg", tg_topic_live=23))
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, moved, source=source, tg=tg)
            with patch.object(bridge, "now_ms", return_value=job["next_attempt_at"]):
                self.assertTrue(await runtime._fetch_next())
            self.assertFalse(store.ack(job["id"], owner=old_claim["owner"]))
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            job, = store.db.execute("SELECT * FROM outbox WHERE kind = 'send_anchor'")
            self.assertEqual((job["state"], job["last_error"]), ("pending", "telegram_http_503"))
            self.assertIsNone(store.msg_map_by_tg(-201, 1))

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, moved, source=source, tg=tg)
            self.assertFalse(await runtime._fetch_next())
            with patch.object(bridge, "now_ms", return_value=job["next_attempt_at"]):
                await self.drain_sends(runtime)
            self.assertEqual(len(source.calls), 2)
            self.assertEqual(source.responses[0].status, 410)
            self.assertEqual([method for method, _ in tg.calls], ["sendPhoto", "sendPhoto"])
            for _, request in tg.calls:
                fields = dict(request["data"])
                self.assertNotIn("reply_parameters", fields)
                self.assertIn("caption", fields)
                fields.pop("caption")
                self.assertEqual(fields, {"chat_id": b"-201", "message_thread_id": b"12", "photo": PNG})
            mapping = store.msg_map_by_tg(-201, 2)
            self.assertEqual((mapping["qq_message_id"], mapping["tg_topic_id"], mapping["relation"]), (1, 12, "anchor"))
            self.assertEqual(store.backlog_count(), 0)

    async def test_photo_fallback_and_chat_pause_keep_originals_and_backlog(self):
        tg = TelegramStub()
        tg.statuses = {"sendPhoto": [400, 403], "sendDocument": [200]}
        config = self.config(ratelimit={"tg_global_per_sec": 1000})
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, config, tg=tg)
            for msg_id in (1, 2):
                await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=msg_id))
                self.assertTrue(await runtime._fetch_next())
            await runtime.on_onebot_event(qq_event([{"type": "text", "data": {"text": "following"}}],
                                                   group=101, msg_id=3))
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([method for method, _ in tg.calls],
                             ["sendPhoto", "sendDocument", "sendPhoto"])
            self.assertEqual(tg.calls[1][1]["data"]["document"], PNG)
            self.assertIn("caption", tg.calls[1][1]["data"])
            self.assertEqual(len(store.search("图片原件已保存")), 2)
            self.assertEqual(store.backlog_count(), 2)
            self.assertIsNone(store.get_msg_map(101, 3))
            ops = egress_ops.Operations(runtime)
            pause = ops.request({"op": "status", "chat": -201})["targets"][0]["pause_event"]
            ops.request({"op": "resume", "chat": -201, "bot_id": 100091, "event": pause})
            await self.drain_sends(runtime)
            self.assertEqual([method for method, _ in tg.calls[-2:]], ["sendPhoto", "sendMessage"])
            self.assertIsNotNone(store.get_msg_map(101, 3))
            self.assertEqual(store.backlog_count(), 0)

    async def test_image_waits_for_all_text_parts_but_local_capture_does_not(self):
        tg = TelegramStub()
        tg.statuses["sendMessage"] = [200, 503]
        config = self.config(max_text=200, ratelimit={"tg_global_per_sec": 1000})
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, config, tg=tg)
            event = self.image_event(LOCATOR)
            event["message"].insert(0, {"type": "text", "data": {"text": "图文" * 400}})
            await runtime.on_onebot_event(event)
            self.assertTrue(await runtime._fetch_next())
            self.assertEqual(store.db.execute("SELECT state FROM media").fetchone()[0], "stored")
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([method for method, _ in tg.calls], ["sendMessage", "sendMessage"])
            retry_at = store.db.execute("SELECT max(next_attempt_at) FROM outbox").fetchone()[0]
            with patch.object(bridge, "now_ms", return_value=retry_at):
                await self.drain_sends(runtime)
            self.assertEqual(tg.calls[-1][0], "sendPhoto")
            self.assertEqual(json.loads(tg.calls[-1][1]["data"]["reply_parameters"]), {"message_id": 1})
            self.assertEqual(store.backlog_count(), 0)

    async def test_dry_run_capture_never_becomes_a_live_send(self):
        source, tg = QQStub(), TelegramStub()
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(dry_run=True), source, tg)
            await runtime.on_onebot_event(self.image_event(LOCATOR))
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual(tg.calls, [])
            self.assertEqual(len(store.search("图片原件已保存")), 1)
            self.assertIsNone(store.get_msg_map(101, 1))
            self.assertEqual([row["last_error"] for row in store.db.execute(
                "SELECT last_error FROM outbox WHERE kind LIKE 'send_%' ORDER BY id")], ["dry_run"])
            # A shutdown can leave both a text anchor and an image still queued.
            await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=2))

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, source=source, tg=tg)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual(len(source.calls), 2)
            self.assertEqual(tg.calls, [])
            self.assertIsNone(store.get_msg_map(101, 2))
            self.assertEqual(len(store.search("图片原件已保存")), 2)

    async def test_dry_run_keeps_real_pending_deliveries(self):
        tg = TelegramStub()
        with closing(bridge.Storage.open(self.root)) as store:
            original = self.runtime(store, tg=tg)
            await original.on_onebot_event(self.image_event(LOCATOR))
            simulation = self.runtime(store, self.config(dry_run=True), tg=tg)
            self.assertTrue(await simulation._fetch_next())
            self.assertFalse(await simulation._send_next())
            self.assertEqual(store.backlog_count(), 1)
            await self.drain_sends(original)
            self.assertEqual([method for method, _ in tg.calls], ["sendPhoto"])

    async def test_recover_published_original_if_sqlite_commit_was_interrupted(self):
        source = QQStub()
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, source=source)
            await runtime.on_onebot_event(self.image_event(LOCATOR))
            with patch.object(store, "update_image", side_effect=RuntimeError("interrupted registration")):
                with self.assertRaisesRegex(RuntimeError, "interrupted registration"):
                    await runtime._fetch_next()
            self.assertEqual(len(source.calls), 1)
        with closing(bridge.Storage.open(self.root)) as store:
            expired = QQStub(Response(status=410))
            runtime = self.runtime(store, source=expired)
            self.assertTrue(await runtime._fetch_next())
            self.assertEqual(expired.calls, [])
            row, = store.db.execute("SELECT * FROM media")
            self.assertEqual(row["state"], "stored")
            self.assertEqual((self.root / row["relative_path"]).read_bytes(), PNG)

    async def test_switch_to_archive_only_retires_pending_mirrors_without_discarding_images(self):
        tg = TelegramStub()
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, tg=tg)
            await runtime.on_onebot_event(self.image_event(LOCATOR))
        with closing(bridge.Storage.open(self.root)) as store:
            self.runtime(store, self.config(bridge.Route(101, -201, "tg_to_qq", tg_topic_live=12)))
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, tg=tg)
            self.assertTrue(await runtime._fetch_next())
            self.assertFalse(await runtime._send_next())
            self.assertEqual(tg.calls, [])
            self.assertEqual(len(store.search("图片原件已保存")), 1)

    async def test_full_original_quota_accepts_duplicate_bytes_but_not_new_object(self):
        source = QQStub(Response(PNG), Response(PNG), Response(PNG + b"\0"))
        config = self.config(storage={"hard_limit_gb": len(PNG) / 1024**3})
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, config, source=source)
            await runtime.on_onebot_event(self.image_event(LOCATOR, LOCATOR, LOCATOR))
            with self.assertLogs("bridge", "WARNING"):
                while await runtime._fetch_next():
                    pass
            rows = store.db.execute("SELECT state, reason, relative_path FROM media ORDER BY ordinal").fetchall()
            self.assertEqual([row["state"] for row in rows], ["stored", "stored", "failed"])
            self.assertEqual(rows[2]["reason"], "disk_limit")
            self.assertEqual(rows[0]["relative_path"], rows[1]["relative_path"])
            self.assertEqual(store.original_bytes(), len(PNG))

    def test_open_rejects_an_archive_root_readable_by_other_users(self):
        public = self.root / "public"
        public.mkdir(mode=0o755)
        public.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "0700"):
            bridge.Storage.open(public)
        self.assertFalse((public / "state").exists())

    async def test_legacy_url_only_job_is_retired_and_delivered_rows_are_untouched(self):
        with closing(bridge.Storage.open(self.root, self.config())) as store:
            row, _ = store.insert_message(101, 1, body="legacy", raw_json={"url": LOCATOR},
                                          route_id=store.route_ids[101])
            pending = store.enqueue("send_media", {"photo": LOCATOR}, message_id=row)
            delivered = store.enqueue("send_media", {"photo": LOCATOR}, message_id=row)
            claims = store.claim(bridge.now_ms(), 2)
            store.ack(delivered, owner=claims[-1]["owner"])
            store.set_msg_map(101, 1, -201, 5, relation="media", outbox_id=delivered)

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store)
            self.assertFalse(await runtime._send_next())
            self.assertFalse(await runtime._fetch_next())
            self.assertEqual(runtime.tg.session.calls, [])
            self.assertEqual(runtime.media_session.calls, [])
            jobs = {row["id"]: row for row in store.db.execute("SELECT * FROM outbox")}
            self.assertEqual((jobs[pending]["state"], jobs[pending]["payload_json"]), ("dead", "{}"))
            self.assertEqual((jobs[delivered]["state"], json.loads(jobs[delivered]["payload_json"])),
                             ("done", {"photo": LOCATOR}))
            self.assertEqual(store.msg_map_by_tg(-201, 5)["outbox_id"], delivered)
            self.assertEqual(len(store.search("legacy_original_missing")), 1)
            self.assertEqual(store.search("图片原件已保存"), [])

    async def test_single_image_and_short_mixed_text_merge_into_one_photo_anchor(self):
        with closing(bridge.Storage.open(self.root)) as store:
            cfg = self.config(id_prefix="＃")
            runtime = self.runtime(store, cfg)
            tg = runtime.tg.session
            # 1) 纯图：caption 仅含抬头，不含 [图片]
            await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=10))
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendPhoto"])
            cap0 = tg.calls[0][1]["data"]["caption"].decode("utf-8")
            key10 = store.message_by_qq(101, 10)["archive_key"][:8]
            self.assertIn(f"＃{key10}", cap0)
            self.assertNotIn("[图片]", cap0)
            self.assertEqual(len(cap0.splitlines()), 1)

            # 2) 短图文混合：caption 含抬头+正文，剔除已发 [图片]，库中 body 仍保留 [图片]
            mixed = qq_event([
                {"type": "text", "data": {"text": "看看这张图"}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=11)
            await runtime.on_onebot_event(mixed)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendPhoto", "sendPhoto"])
            cap1 = tg.calls[1][1]["data"]["caption"].decode("utf-8")
            key11 = store.message_by_qq(101, 11)["archive_key"][:8]
            self.assertIn(f"＃{key11}", cap1)
            self.assertIn("看看这张图", cap1)
            self.assertNotIn("[图片]", cap1)
            self.assertEqual(store.message_by_qq(101, 11)["body"], "看看这张图[图片]")
            self.assertEqual(store.db.execute("SELECT count(*) FROM msg_map WHERE relation='anchor'").fetchone()[0], 2)

    async def test_over_budget_caption_and_emoji_surrogate_boundary_fall_back_to_two_messages(self):
        with closing(bridge.Storage.open(self.root)) as store:
            cfg = self.config(ratelimit={"tg_global_per_sec": 1000, "tg_per_chat_per_min": 1000})
            runtime = self.runtime(store, cfg)
            tg = runtime.tg.session

            # 1) 恰好 900 字：合并为 1 条 sendPhoto
            ok900 = qq_event([
                {"type": "text", "data": {"text": "甲" * 900}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=20)
            await runtime.on_onebot_event(ok900)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendPhoto"])
            self.assertIn("甲" * 900, tg.calls[0][1]["data"]["caption"].decode("utf-8"))

            # 2) 901 字：超 900 字预算，回退 sendMessage + sendPhoto
            mark = len(tg.calls)
            over901 = qq_event([
                {"type": "text", "data": {"text": "乙" * 901}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=21)
            await runtime.on_onebot_event(over901)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            batch = tg.calls[mark:]
            self.assertEqual([m for m, _ in batch], ["sendMessage", "sendPhoto"])
            self.assertNotIn("caption", batch[1][1]["data"])

            # 3) 451 个代理对 emoji（902 UTF-16 码元 > 900）：回退 sendMessage + sendPhoto
            mark = len(tg.calls)
            emoji_over = qq_event([
                {"type": "text", "data": {"text": "😀" * 451}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=22)
            await runtime.on_onebot_event(emoji_over)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls[mark:]], ["sendMessage", "sendPhoto"])

            # 4) 抬头 + 正文总 UTF-16 超过 1024（正文 890 ≤ 900，但长昵称+长群名抬头使总长 > 1024）：回退 2 条
            mark = len(tg.calls)
            heading_push = qq_event([
                {"type": "text", "data": {"text": "丙" * 890}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=23, card="长昵称名" * 10) | {"group_name": "超长群名" * 20}
            await runtime.on_onebot_event(heading_push)
            self.assertTrue(await runtime._fetch_next())
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls[mark:]], ["sendMessage", "sendPhoto"])

            # 5) 入库时 defer_anchor=True，抓取阶段因失败附件提示使总 caption 超 1024：在 _schedule_media_mirrors 回退
            mark = len(tg.calls)
            notice_push = qq_event([
                {"type": "text", "data": {"text": "丁" * 800}},
                {"type": "image", "data": {"url": LOCATOR}},
                {"type": "file", "data": {"name": "a" * 140 + ".pdf", "file_id": "unsupported-ref"}},
            ], group=101, msg_id=24, card="长昵称名" * 10) | {"group_name": "超长群名" * 20}
            await runtime.on_onebot_event(notice_push)
            while await runtime._fetch_next():
                pass
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls[mark:]], ["sendMessage", "sendPhoto", "sendMessage"])
            self.assertIn("附件未存档", tg.calls[-1][1]["json"]["text"])
            self.assertNotIn("unsupported_source", tg.calls[-1][1]["json"]["text"])

    async def test_multi_image_album_anchor_and_overflow_split(self):
        with closing(bridge.Storage.open(self.root)) as store:
            cfg = self.config(
                id_prefix="＃",
                ratelimit={"tg_global_per_sec": 30, "tg_per_chat_per_min": 100, "tg_history_per_sec": 5},
            )
            runtime = self.runtime(store, cfg)
            tg = runtime.tg.session

            # 1) 12 图实时消息：首组 10 张为 send_anchor（仅 media[0] 带 caption），溢出 2 张为 send_media（无 caption，回复锚）
            ev12 = qq_event(
                [{"type": "text", "data": {"text": "十二连拍"}}]
                + [{"type": "image", "data": {"url": f"{LOCATOR}&i={i}"}} for i in range(12)],
                group=101, msg_id=30,
            )
            await runtime.on_onebot_event(ev12)
            while await runtime._fetch_next():
                pass
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendMediaGroup", "sendMediaGroup"])
            first_fields = tg.calls[0][1]["data"]
            second_fields = tg.calls[1][1]["data"]
            first_items = json.loads(first_fields["media"])
            second_items = json.loads(second_fields["media"])
            self.assertEqual((len(first_items), len(second_items)), (10, 2))
            self.assertIn("十二连拍", first_items[0]["caption"])
            self.assertNotIn("[图片]", first_items[0]["caption"])
            self.assertTrue(all("caption" not in item for item in first_items[1:]))
            self.assertTrue(all("caption" not in item for item in second_items))
            anchor_id = store.get_msg_map(101, 30)["tg_message_id"]
            self.assertEqual(json.loads(second_fields["reply_parameters"]), {"message_id": anchor_id})
            self.assertEqual(store.db.execute("SELECT sum(units) FROM tg_egress_spend").fetchone()[0], 12)

            # 2) 7 图历史消息（tg_history_per_sec=5）：自动按 5+2 拆组并准确扣费
            mark = len(tg.calls)
            now = bridge.now_ms()
            runtime.clock = lambda: now
            ev7 = qq_event(
                [{"type": "image", "data": {"url": f"{LOCATOR}&h={i}"}} for i in range(7)],
                group=101, msg_id=31,
            )
            with store.transaction():
                runtime.archive_qq_message(ev7, cfg.qq_routes[101], mirror=True, history=True)
            while await runtime._fetch_next():
                pass
            await self.drain_sends(runtime)
            self.assertEqual(len(tg.calls) - mark, 1)
            now += 1001
            await self.drain_sends(runtime)
            hist_calls = tg.calls[mark:]
            self.assertEqual([m for m, _ in hist_calls], ["sendMediaGroup", "sendMediaGroup"])
            h_first = json.loads(hist_calls[0][1]["data"]["media"])
            h_second = json.loads(hist_calls[1][1]["data"]["media"])
            self.assertEqual((len(h_first), len(h_second)), (5, 2))
            self.assertTrue(h_first[0]["caption"].startswith("[历史] "))
            self.assertTrue(all("caption" not in item for item in h_first[1:] + h_second))
            self.assertEqual(store.db.execute("SELECT sum(units) FROM tg_egress_spend").fetchone()[0], 19)

    async def test_single_image_anchor_corrupt_or_missing_degrades_to_text_without_losing_message(self):
        for mode in ("corrupt", "missing"):
            with self.subTest(mode=mode):
                sub_root = self.root / mode
                sub_root.mkdir(mode=0o700)
                with closing(bridge.Storage.open(sub_root)) as store:
                    runtime = self.runtime(store)
                    tg = runtime.tg.session
                    await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=40))
                    self.assertTrue(await runtime._fetch_next())
                    media_row, = store.db.execute("SELECT * FROM media")
                    path = sub_root / media_row["relative_path"]
                    if mode == "corrupt":
                        path.write_bytes(b"X" * len(PNG))
                    else:
                        path.unlink()
                    with self.assertLogs("bridge", "WARNING"):
                        await self.drain_sends(runtime)
                    self.assertEqual([m for m, _ in tg.calls], ["sendMessage"])
                    sent_text = tg.calls[0][1]["json"]["text"]
                    self.assertIn("附件未存档", sent_text)
                    self.assertNotIn("original_corrupt", sent_text)
                    self.assertNotIn("original_missing", sent_text)
                    self.assertIsNotNone(store.get_msg_map(101, 40))
                    self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 0)
                    expected_code = "original_corrupt" if mode == "corrupt" else "original_missing"
                    self.assertEqual(store.db.execute("SELECT mirror_reason FROM media").fetchone()[0], expected_code)
                    self.assertEqual(len(store.search(expected_code)), 1)

    async def test_single_image_anchor_photo_400_falls_back_to_document_preserving_caption(self):
        tg = TelegramStub()
        tg.statuses = {"sendPhoto": [400], "sendDocument": [200]}
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(id_prefix="＃"), tg=tg)
            ev = qq_event([
                {"type": "text", "data": {"text": "需保留的配文"}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=50)
            await runtime.on_onebot_event(ev)
            self.assertTrue(await runtime._fetch_next())
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendPhoto", "sendDocument"])
            photo_caption = tg.calls[0][1]["data"]["caption"].decode("utf-8")
            doc_caption = tg.calls[1][1]["data"]["caption"].decode("utf-8")
            self.assertEqual(photo_caption, doc_caption)
            self.assertIn("需保留的配文", doc_caption)
            self.assertEqual(tg.calls[1][1]["data"]["document"], PNG)
            self.assertEqual(store.get_msg_map(101, 50)["relation"], "anchor")

    async def test_startup_recovery_scan_is_idempotent_and_skips_dead_or_pending(self):
        archive_only = bridge.Route(102, -202, "tg_to_qq")
        with closing(bridge.Storage.open(self.root)) as store:
            cfg = self.config(self.route, archive_only, id_prefix="＃")
            runtime = self.runtime(store, cfg)
            r101 = store.route_ids[101]
            r102 = store.route_ids[102]
            # 1) 遗漏锚点的延迟实时消息（带 defer_anchor=true 的已完成任务但无 send_anchor）-> 应补建 1 条文本 send_anchor
            orphan_id, _ = store.insert_message(101, 61, body="遗漏消息", raw_json={}, route_id=r101)
            orphan_fetch = store.enqueue(bridge.QQ_IMAGE_FETCH, {"media_id": 1, "defer_anchor": True}, message_id=orphan_id)
            store.db.execute("UPDATE outbox SET state='done' WHERE id=?", (orphan_fetch,))
            # 1b) 从未创建过延迟锚点的裸消息（如 tg_to_qq 归档消息）-> 不得补建
            store.insert_message(101, 67, body="无延迟标记裸消息", raw_json={}, route_id=r101)
            # 2) 已有 dead send_anchor -> 不得重复补
            dead_id, _ = store.insert_message(101, 62, body="已死亡消息", raw_json={}, route_id=r101)
            dead_job = store.enqueue("send_anchor", {"text": "dead"}, message_id=dead_id)
            store.db.execute("UPDATE outbox SET state='dead', last_error='invalid_outbox_payload' WHERE id=?", (dead_job,))
            # 3) 仍有 pending fetch_qq_image -> 不得提前补
            pending_id, _ = store.insert_message(101, 63, body="[图片]", raw_json={}, route_id=r101)
            store.enqueue(bridge.QQ_IMAGE_FETCH, {"media_id": 1, "defer_anchor": True}, message_id=pending_id)
            # 4) 已有确认锚点 -> 不得重复补
            done_id, _ = store.insert_message(101, 64, body="已确认消息", raw_json={}, route_id=r101)
            store.set_msg_map(101, 64, -201, 888, 12, relation="anchor")
            # 5) 历史回填仅归档（is_backfill=1）-> 不得误发
            store.insert_message(101, 65, body="历史归档", raw_json={}, route_id=r101, is_backfill=True)
            # 6) 仅归档路由（tg_to_qq）-> 不得补建
            store.insert_message(102, 66, body="不回传群", raw_json={}, route_id=r102)

            self.assertEqual(runtime.recover_orphaned_anchors(), 1)
            # 幂等：再次扫描返回 0，不重复插入
            self.assertEqual(runtime.recover_orphaned_anchors(), 0)
            anchors = store.db.execute(
                "SELECT message_id, state, payload_json FROM outbox WHERE kind='send_anchor' ORDER BY id"
            ).fetchall()
            self.assertEqual([(a["message_id"], a["state"]) for a in anchors],
                             [(dead_id, "dead"), (orphan_id, "pending")])
            self.assertIn("遗漏消息", json.loads(anchors[1]["payload_json"])["text"])
            self.assertIn("＃", json.loads(anchors[1]["payload_json"])["text"])

    async def test_direction_switch_tg_to_qq_then_qq_to_tg_does_not_flood_archive_only_messages(self):
        # P0-1: tg_to_qq 期间仅归档的纯文字/图片/转发实时消息，切回 qq_to_tg 后绝不可被启动补偿灌入 TG
        from types import SimpleNamespace

        tg = TelegramStub()
        with closing(bridge.Storage.open(self.root)) as store:
            cfg_in = self.config(bridge.Route(101, -201, "tg_to_qq", tg_topic_live=12),
                                 archive={"expand_forwards": True})
            runtime = self.runtime(store, cfg_in, tg=tg)
            runtime.onebot = SimpleNamespace(
                send_available=True,
                call=AsyncMock(return_value={
                    "status": "ok", "retcode": 0,
                    "data": {"group_id": 101, "messages": [
                        {"message": [{"type": "text", "data": {"text": "仅归档转发节点"}}],
                         "sender": {"nickname": "甲", "user_id": 2001}},
                    ]},
                }),
            )
            await runtime.on_onebot_event(qq_event([{"type": "text", "data": {"text": "纯文字仅归档"}}],
                                                   group=101, msg_id=101))
            await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=102))
            await runtime.on_onebot_event(qq_event([{"type": "forward", "data": {"id": "tok_archive_only"}}],
                                                   group=101, msg_id=103))
            self.assertTrue(await runtime._fetch_next())
            self.assertTrue(await runtime._forward_next())
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE kind='send_anchor'").fetchone()[0], 0)

        # 同一 (tg_chat_id, topic_map) 切回 qq_to_tg 并重启：复用原 route_id，补偿扫描必须返回 0
        with closing(bridge.Storage.open(self.root)) as store:
            cfg_out = self.config(bridge.Route(101, -201, "qq_to_tg", tg_topic_live=12),
                                  archive={"expand_forwards": True})
            runtime = self.runtime(store, cfg_out, tg=tg)
            self.assertEqual(runtime.recover_orphaned_anchors(), 0)
            await self.drain_sends(runtime)
            self.assertEqual(tg.calls, [])
            # 再验证 qq_to_tg -> tg_to_qq（撤回镜像权产生墓碑）-> qq_to_tg 同样不会复活
            await runtime.on_onebot_event(self.image_event(LOCATOR, msg_id=104))
        with closing(bridge.Storage.open(self.root)) as store:
            cfg_in2 = self.config(bridge.Route(101, -201, "tg_to_qq", tg_topic_live=12))
            self.runtime(store, cfg_in2, tg=tg)
        with closing(bridge.Storage.open(self.root)) as store:
            cfg_out2 = self.config(bridge.Route(101, -201, "qq_to_tg", tg_topic_live=12))
            runtime = self.runtime(store, cfg_out2, tg=tg)
            self.assertEqual(runtime.recover_orphaned_anchors(), 0)
            await self.drain_sends(runtime)
            self.assertEqual(tg.calls, [])

    async def test_fetch_next_invalid_outbox_payload_schedules_deferred_fallback_anchor(self):
        # P0-2a: _fetch_next 命中 media state != pending (invalid_outbox_payload) 时在同一事务调度回退文本锚
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(id_prefix="＃"))
            tg = runtime.tg.session
            ev = qq_event([
                {"type": "text", "data": {"text": "不能丢的正文"}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=110)
            await runtime.on_onebot_event(ev)
            # 模拟媒体行已脱离 pending，导致 _fetch_next 走 invalid_outbox_payload 分支
            store.db.execute("UPDATE media SET state = 'failed', reason = 'corrupted_prior'")
            with self.assertLogs("bridge", "WARNING"):
                self.assertTrue(await runtime._fetch_next())
            fetch_row = store.db.execute(
                "SELECT state, last_error, payload_json FROM outbox WHERE kind = ?", (bridge.QQ_IMAGE_FETCH,)
            ).fetchone()
            self.assertEqual((fetch_row["state"], fetch_row["last_error"]), ("dead", "invalid_outbox_payload"))
            self.assertTrue(json.loads(fetch_row["payload_json"]).get("defer_anchor"))
            anchor = store.db.execute("SELECT state, payload_json FROM outbox WHERE kind = 'send_anchor'").fetchone()
            self.assertIsNotNone(anchor)
            self.assertEqual(anchor["state"], "pending")
            await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg.calls], ["sendMessage"])
            self.assertIn("不能丢的正文", tg.calls[0][1]["json"]["text"])
            self.assertIsNotNone(store.get_msg_map(101, 110))

    async def test_recover_orphaned_anchors_recovers_dead_defer_job_without_anchor(self):
        # P0-2b: 带 defer_anchor=true 的 dead 抓取/展开任务若缺失 send_anchor，启动补偿应补建文本锚
        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, self.config(id_prefix="＃"))
            r101 = store.route_ids[101]
            # 1) dead fetch_qq_image + defer_anchor=true，无 send_anchor -> 应补建
            m_img, _ = store.insert_message(101, 121, body="死任务图片消息", raw_json={}, route_id=r101)
            j_img = store.enqueue(bridge.QQ_IMAGE_FETCH, {"media_id": 1, "defer_anchor": True}, message_id=m_img)
            store.db.execute("UPDATE outbox SET state='dead', last_error='invalid_outbox_payload' WHERE id=?", (j_img,))
            # 2) dead expand_qq_forward + defer_anchor=true，无 send_anchor -> 应补建
            m_fwd, _ = store.insert_message(101, 122, body="[合并转发]", raw_json={}, route_id=r101)
            j_fwd = store.enqueue(bridge.FORWARD_EXPAND, {"defer_anchor": True}, message_id=m_fwd)
            store.db.execute("UPDATE outbox SET state='dead', last_error='action_rejected' WHERE id=?", (j_fwd,))
            # 3) 一死一 pending 同消息 -> 仍在等待中，暂不补建
            m_wait, _ = store.insert_message(101, 123, body="仍有pending任务", raw_json={}, route_id=r101)
            j_w1 = store.enqueue(bridge.QQ_IMAGE_FETCH, {"media_id": 2, "defer_anchor": True}, message_id=m_wait)
            store.enqueue(bridge.QQ_IMAGE_FETCH, {"media_id": 3, "defer_anchor": True}, message_id=m_wait)
            store.db.execute("UPDATE outbox SET state='dead', last_error='invalid_outbox_payload' WHERE id=?", (j_w1,))

            self.assertEqual(runtime.recover_orphaned_anchors(), 2)
            self.assertEqual(runtime.recover_orphaned_anchors(), 0)
            recovered = [
                row["message_id"] for row in store.db.execute(
                    "SELECT message_id FROM outbox WHERE kind='send_anchor' ORDER BY message_id"
                ).fetchall()
            ]
            self.assertEqual(recovered, [m_img, m_fwd])

    async def test_album_video_document_and_double_fallback_anchors_degrade_to_text_preserving_overflow(self):
        # P0-3: 相册/视频/文档(GIF) 媒体锚 400/413 与单图二次 400 均降级纯文本锚，且溢出批次存活回复降级锚
        origin = "https://files.example.invalid"
        mp4 = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 30
        gif = b"GIF89a\x01\x00\x01\x00\x00\x00\x00;"

        # 1) 12 图相册：首组 10 张 sendMediaGroup 返回 400 -> 降级纯文本 sendMessage，溢出 2 张存活并回复该文本锚
        tg_album = TelegramStub()
        tg_album.statuses = {"sendMediaGroup": [400]}
        sub1 = self.root / "album400"
        sub1.mkdir(mode=0o700)
        with closing(bridge.Storage.open(sub1)) as store:
            cfg = self.config(id_prefix="＃", ratelimit={"tg_per_chat_per_min": 40, "tg_global_per_sec": 40})
            runtime = self.runtime(store, cfg, source=QQStub(*([Response(PNG)] * 12)), tg=tg_album)
            ev12 = qq_event(
                [{"type": "text", "data": {"text": "十二图相册降级正文"}}]
                + [{"type": "image", "data": {"url": f"{LOCATOR}&a={i}"}} for i in range(12)],
                group=101, msg_id=130,
            )
            await runtime.on_onebot_event(ev12)
            while await runtime._fetch_next():
                pass
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg_album.calls], ["sendMediaGroup", "sendMessage", "sendMediaGroup"])
            anchor_text = tg_album.calls[1][1]["json"]["text"]
            self.assertIn("十二图相册降级正文", anchor_text)
            self.assertNotIn("telegram_http_400", anchor_text)
            anchor_id = store.get_msg_map(101, 130)["tg_message_id"]
            overflow_fields = tg_album.calls[2][1]["data"]
            self.assertEqual(len(json.loads(overflow_fields["media"])), 2)
            self.assertEqual(json.loads(overflow_fields["reply_parameters"]), {"message_id": anchor_id})
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 0)

        # 2) 单视频 sendVideo 413 -> 降级纯文本锚；单 GIF sendDocument 400 -> 降级纯文本锚
        tg_vid_doc = TelegramStub()
        tg_vid_doc.statuses = {"sendVideo": [413], "sendDocument": [400]}
        sub2 = self.root / "viddoc"
        sub2.mkdir(mode=0o700)
        with closing(bridge.Storage.open(sub2)) as store:
            cfg = self.config(id_prefix="＃", media={"trusted_origins": [origin]})
            runtime = self.runtime(store, cfg, source=QQStub(Response(mp4), Response(gif)), tg=tg_vid_doc)
            await runtime.on_onebot_event(qq_event([
                {"type": "text", "data": {"text": "视频配文"}},
                {"type": "video", "data": {"name": "clip.mp4", "url": f"{origin}/clip.mp4"}},
            ], group=101, msg_id=131))
            await runtime.on_onebot_event(qq_event([
                {"type": "text", "data": {"text": "动图配文"}},
                {"type": "image", "data": {"url": f"{LOCATOR}&g=1"}},
            ], group=101, msg_id=132))
            while await runtime._fetch_next():
                pass
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg_vid_doc.calls],
                             ["sendVideo", "sendMessage", "sendDocument", "sendMessage"])
            vid_text = tg_vid_doc.calls[1][1]["json"]["text"]
            gif_text = tg_vid_doc.calls[3][1]["json"]["text"]
            self.assertIn("视频配文", vid_text)
            self.assertIn("附件过大，仅本地存档", vid_text)
            self.assertNotIn("telegram_http_413", vid_text)
            self.assertIn("动图配文", gif_text)
            self.assertNotIn("telegram_http_400", gif_text)
            self.assertIsNotNone(store.get_msg_map(101, 131))
            self.assertIsNotNone(store.get_msg_map(101, 132))
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 0)

        # 3) 单图 sendPhoto 400 -> sendDocument 400 -> 二次降级为纯文本 sendMessage，且若 sendMessage 仍 400 则 dead（不循环）
        tg_double = TelegramStub()
        tg_double.statuses = {"sendPhoto": [400], "sendDocument": [400], "sendMessage": [200]}
        sub3 = self.root / "double400"
        sub3.mkdir(mode=0o700)
        with closing(bridge.Storage.open(sub3)) as store:
            runtime = self.runtime(store, self.config(id_prefix="＃"), tg=tg_double)
            await runtime.on_onebot_event(qq_event([
                {"type": "text", "data": {"text": "二次降级单图正文"}},
                {"type": "image", "data": {"url": LOCATOR}},
            ], group=101, msg_id=133))
            self.assertTrue(await runtime._fetch_next())
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg_double.calls], ["sendPhoto", "sendDocument", "sendMessage"])
            self.assertIn("二次降级单图正文", tg_double.calls[2][1]["json"]["text"])
            self.assertIsNotNone(store.get_msg_map(101, 133))
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 0)

            # 若第三次 sendMessage 自身返回 400，直接 dead，不得无限降级
            tg_double.calls.clear()
            tg_double.statuses = {"sendPhoto": [400], "sendDocument": [400], "sendMessage": [400]}
            await runtime.on_onebot_event(qq_event([
                {"type": "text", "data": {"text": "三次都失败"}},
                {"type": "image", "data": {"url": LOCATOR + "&dead=1"}},
            ], group=101, msg_id=134))
            self.assertTrue(await runtime._fetch_next())
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual([m for m, _ in tg_double.calls], ["sendPhoto", "sendDocument", "sendMessage"])
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 1)

    async def test_small_max_text_media_anchor_fallback_keeps_full_body_without_orphan_page_marker(self):
        # P1-2a: 小 max_text=200 下含较多 [图片] + 短正文合并后降级文本时，不得截断后半段正文或留下孤立 1/2
        with closing(bridge.Storage.open(self.root)) as store:
            cfg = self.config(max_text=200, id_prefix="＃", ratelimit={"tg_per_chat_per_min": 40, "tg_global_per_sec": 40})
            runtime = self.runtime(store, cfg, source=QQStub(*([Response(PNG)] * 16)))
            tg = runtime.tg.session
            ev = qq_event(
                [{"type": "image", "data": {"url": f"{LOCATOR}&p={i}"}} for i in range(16)]
                + [{"type": "text", "data": {"text": "A" * 80 + "尾巴正文必须完整保留"}}],
                group=101, msg_id=140,
            )
            await runtime.on_onebot_event(ev)
            while await runtime._fetch_next():
                pass
            # 删除原件使首组相册锚走 LOCAL_ERRORS 降级文本锚
            first_media = store.db.execute("SELECT relative_path FROM media ORDER BY ordinal LIMIT 1").fetchone()
            (self.root / first_media["relative_path"]).unlink()
            with self.assertLogs("bridge", "WARNING"):
                await self.drain_sends(runtime)
            self.assertEqual(tg.calls[0][0], "sendMessage")
            sent_text = tg.calls[0][1]["json"]["text"]
            self.assertIn("尾巴正文必须完整保留", sent_text)
            self.assertNotIn("· 1/2", sent_text)
