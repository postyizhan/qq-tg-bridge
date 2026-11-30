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

            self.assertEqual([method for method, _ in tg.calls], ["sendMessage", "sendPhoto"])
            _, request = tg.calls[-1]
            self.assertIn("data", request, "Telegram received a URL instead of a multipart original")
            fields = request["data"]
            self.assertEqual(json.loads(fields.pop("reply_parameters")), {"message_id": 1})
            self.assertEqual(fields, {"chat_id": b"-201", "message_thread_id": b"12", "photo": PNG})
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
            self.assertEqual(store.backlog_count(), 3)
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
            self.assertEqual([method for method, _ in runtime.tg.session.calls],
                             ["sendMessage", "sendMediaGroup"])
            fields = runtime.tg.session.calls[-1][1]["data"]
            self.assertEqual(json.loads(fields["reply_parameters"]), {"message_id": 1})
            self.assertEqual(json.loads(fields["media"]), [
                {"type": "photo", "media": "attach://item0"}, {"type": "photo", "media": "attach://item1"},
            ])
            self.assertEqual((fields["item0"], fields["item1"]), (PNG, PNG))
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
            anchor = store.db.execute("SELECT payload_json FROM outbox WHERE kind='send_anchor'").fetchone()[0]
            self.assertEqual(json.loads(anchor)["text"].partition("\n")[2], row["body"])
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
            self.assertEqual(method, "sendMessage")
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
            job, = store.db.execute("SELECT * FROM outbox WHERE kind = 'send_media'")
            self.assertEqual((job["state"], job["last_error"]), ("pending", "telegram_http_503"))
            self.assertEqual(store.msg_map_by_tg(-201, 1)["relation"], "anchor")
            self.assertIsNone(store.msg_map_by_tg(-201, 2))

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = self.runtime(store, moved, source=source, tg=tg)
            self.assertFalse(await runtime._fetch_next())
            with patch.object(bridge, "now_ms", return_value=job["next_attempt_at"]):
                await self.drain_sends(runtime)
            self.assertEqual(len(source.calls), 2)
            self.assertEqual(source.responses[0].status, 410)
            self.assertEqual([method for method, _ in tg.calls], ["sendMessage", "sendPhoto", "sendPhoto"])
            for _, request in tg.calls[1:]:
                fields = request["data"]
                self.assertEqual(json.loads(fields.pop("reply_parameters")), {"message_id": 1})
                self.assertEqual(fields, {"chat_id": b"-201", "message_thread_id": b"12", "photo": PNG})
            mapping = store.msg_map_by_tg(-201, 3)
            self.assertEqual((mapping["qq_message_id"], mapping["tg_topic_id"], mapping["relation"]), (1, 12, "media"))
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
                             ["sendMessage", "sendPhoto", "sendDocument", "sendMessage", "sendPhoto"])
            self.assertEqual(tg.calls[2][1]["data"]["document"], PNG)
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
                "SELECT last_error FROM outbox WHERE kind LIKE 'send_%' ORDER BY id")], ["dry_run", "dry_run"])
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
            self.assertEqual(store.backlog_count(), 2)
            await self.drain_sends(original)
            self.assertEqual([method for method, _ in tg.calls], ["sendMessage", "sendPhoto"])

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
