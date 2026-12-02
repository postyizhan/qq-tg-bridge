"""Real subprocesses over loopback, with a fresh archive and a fake OneBot feed."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import struct
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import WSMsgType, web

import delivery_ipc
import forward_card
from bridge import Bridge, Config, Route
from storage import Storage, now_ms
from test_bridge import qq_event
from test_qq_media import PNG
from test_reverse import MEMBER, sent, update

REPO = Path(__file__).resolve().parents[1]
GROUP = 100000101
CHAT = -1000000000101
BOT = 100091


class SplitBridgeTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory(prefix="qb-")
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        self.archive = self.tmp / "a"
        self.db = self.archive / "state" / "archive.sqlite3"
        self.sockets = asyncio.Queue()
        self.history_requests = None
        self.reverse_requests = None
        self.reverse_updates = []
        self.poll_offsets = []
        self.ws_barrier = asyncio.Event()
        self.tg_requests = []
        self.hold_first_send = False
        self.redirect_first_send = False
        self.release_tg = asyncio.Event()
        app = web.Application()
        app.router.add_get("/qq", self._qq)
        app.router.add_post("/bot{token}/{method}", self._tg)
        runner = web.AppRunner(app, access_log=None, shutdown_timeout=2)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        self.addCleanup(self.release_tg.set)
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        self.host = f"127.0.0.1:{runner.addresses[0][1]}"
        self.cfg = self.tmp / "test.toml"
        self.write_config()

    async def _qq(self, request):
        ws = web.WebSocketResponse(autoping=False)
        await ws.prepare(request)
        self.sockets.put_nowait(ws)
        async for frame in ws:
            if frame.type is WSMsgType.PING:
                await ws.pong(frame.data)
            elif frame.type is WSMsgType.PONG and frame.data == b"test-barrier":
                self.ws_barrier.set()
            elif frame.type is WSMsgType.TEXT and self.reverse_requests is not None:
                self.reverse_requests.put_nowait(frame.json())
            elif frame.type is WSMsgType.TEXT and self.history_requests is not None:
                self.history_requests.put_nowait(frame.json())
            else:
                self.fail("The receiver must not issue QQ actions in this slice")
        return ws

    async def _tg(self, request):
        if request.content_type == "multipart/form-data":
            body = {}
            async for part in await request.multipart():
                body[part.name] = bytes(await part.read()) if part.filename else await part.text()
        else:
            body = await request.json()
        method = request.match_info["method"]
        self.tg_requests.append((method, body))
        if self.reverse_requests is not None:
            if method == "getMe":
                return web.json_response({"ok": True, "result": {"id": BOT, "is_bot": True}})
            if method == "getUpdates":
                offset = body["offset"]
                self.poll_offsets.append(offset)
                self.reverse_updates[:] = [item for item in self.reverse_updates if item["update_id"] >= offset]
                return web.json_response({"ok": True, "result": self.reverse_updates[:body["limit"]]})
            self.fail("Unexpected Telegram method on a reverse-only route")
        message_id = len(self.tg_requests)
        if self.redirect_first_send and message_id == 1:
            return web.Response(status=302, headers={"Location": "http://127.0.0.1:1/unused"})
        if self.hold_first_send and message_id == 1:
            await self.release_tg.wait()
        if method == "sendMediaGroup":
            items = json.loads(body["media"])
            base = sum(len(json.loads(req[1]["media"])) if req[0] == "sendMediaGroup" else 1
                       for req in self.tg_requests[:-1]) + 1
            chat_id = int(body["chat_id"])
            topic = int(body["message_thread_id"]) if "message_thread_id" in body else None
            return web.json_response({"ok": True, "result": [
                {"message_id": base + idx, "chat": {"id": chat_id},
                 **({"message_thread_id": topic} if topic is not None else {})}
                for idx in range(len(items))
            ]})
        return web.json_response({"ok": True, "result": {"message_id": message_id}})

    def write_config(self, *, dry_run=False, direction="qq_to_tg", token=False, extra="", api_base=None, members=()):
        # An unreadable token target detects accidental token loading by the receiver.
        secret_path = self.tmp / "test-token" if token else self.tmp
        if token:
            secret_path.write_text(f"{BOT}:synthetic", encoding="utf-8")
        self.cfg.write_text(f'''
qq_ws_url = "ws://{self.host}/qq"
tg_api_base = {json.dumps(api_base or f"http://{self.host}")}
tg_token_file = {json.dumps(str(secret_path))}
dry_run = {str(dry_run).lower()}
{extra}
[[routes]]
qq_group_id = {GROUP}
tg_chat_id = {CHAT}
tg_topic_live = 7
direction = "{direction}"
tg_allowed_user_ids = {list(members)}
[storage]
root = {json.dumps(str(self.archive))}
''', encoding="utf-8")

    async def spawn(self, role):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-B", str(REPO / "split_bridge.py"), role, str(self.cfg),
            cwd=REPO, env={"HOME": str(self.tmp), "PATH": os.defpath, "TMPDIR": str(self.tmp)},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        )
        assert proc.stdout is not None
        output = asyncio.create_task(proc.stdout.read())
        self.addAsyncCleanup(self.stop, proc, output)
        return proc, output

    async def stop(self, proc, output):
        if proc.returncode is None:
            proc.kill()
        await asyncio.wait_for(proc.wait(), 5)
        await asyncio.wait_for(output, 5)

    async def eventually(self, condition, *processes):
        async with asyncio.timeout(8):
            while True:
                for proc, output in processes:
                    if proc.returncode is not None:
                        self.fail(f"Bridge exited {proc.returncode}: {(await output).decode()}")
                value = condition()
                if value:
                    return value
                await asyncio.sleep(0.03)

    async def connect(self, *processes):
        return await self.eventually(lambda: None if self.sockets.empty() else self.sockets.get_nowait(),
                                     *processes)

    async def emit(self, ws, msg_id, text, **metadata):
        event = qq_event([{"type": "text", "data": {"text": text}}], msg_id=msg_id)
        await ws.send_json(event | metadata)

    async def open_ipc(self):
        reader, writer = await asyncio.open_unix_connection(self.archive / "state" / "delivery.sock")

        async def close():
            writer.close()
            await writer.wait_closed()
        self.addAsyncCleanup(close)
        return reader, writer

    def hello(self, *, chat=CHAT):
        return dict(op="hello", version=delivery_ipc.PROTOCOL_VERSION, group=GROUP, dry_run=False,
                    route=[chat, 7], history_route=[chat, 7], api_base=f"http://{self.host}", bot_id=BOT)

    @staticmethod
    async def request(peer, **fields):
        reader, writer = peer
        writer.write((json.dumps(fields) + "\n").encode())
        await writer.drain()
        response = await asyncio.wait_for(reader.readline(), 3)
        return json.loads(response) if response else None

    def select(self, sql):
        if not self.db.is_file():
            return []
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(sql).fetchall()

    async def test_receiver_commits_ordinary_message_without_sender_or_tg_token(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 1, "未提及机器人的合成文本")
        await self.eventually(lambda: self.select("SELECT body FROM messages"), receiver)
        self.assertEqual(self.select("SELECT body FROM messages"), [("未提及机器人的合成文本",)])
        self.assertEqual(self.select("SELECT kind, state FROM outbox"), [("send_anchor", "pending")])
        self.assertEqual(self.tg_requests, [])

    async def test_reverse_split_poll_owner_restart_and_verified_qq_send(self):
        self.reverse_requests = asyncio.Queue()
        self.reverse_updates.append(update(9, now_ms() - 10_000))
        self.write_config(direction="tg_to_qq", token=True, members=(MEMBER,),
                          extra=f"split_tg_to_qq = true\ntg_bot_id = {BOT}\ntg_poll_timeout = 0")
        with self.cfg.open("a", encoding="utf-8") as config:
            config.write("\n[ratelimit]\nqq_per_group_per_min = 60000\n")
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 11, "archive before polling")
        await self.eventually(lambda: self.select("SELECT body FROM messages WHERE qq_message_id=11"), receiver)
        self.assertEqual(self.select("SELECT id FROM outbox"), [])
        self.assertEqual(self.tg_requests, [])
        sender = await self.spawn("send")
        await self.eventually(lambda: 10 in self.poll_offsets, receiver, sender)
        self.assertEqual(self.select("SELECT id FROM qq_reverse_jobs"), [])
        active = self.select("SELECT activated_after FROM tg_reverse_routes")[0][0]
        await self.eventually(lambda: int(time.time()) * 1000 > active, receiver, sender)
        competitor = await self.spawn("send")
        self.reverse_updates.extend([update(20, now_ms()), update(21, now_ms(), topic=8), update(22, now_ms(), bot=True)])
        request = await asyncio.wait_for(self.reverse_requests.get(), 5)
        self.assertEqual((request["action"], request["params"]["group_id"]), ("send_group_msg", GROUP))
        await self.emit(ws, 12, "archive before QQ echo")
        await self.eventually(lambda: self.select("SELECT body FROM messages WHERE qq_message_id=12"), receiver, sender)
        self.assertEqual(self.select("SELECT state FROM qq_reverse_jobs"), [("sending",)])
        await ws.send_json(sent(81, group_id=GROUP) | {"echo": request["echo"]})
        await self.eventually(lambda: 23 in self.poll_offsets and self.select(
            "SELECT group_id, qq_message_id, relation FROM msg_map WHERE tg_message_id=20"), receiver, sender)
        self.assertEqual(self.select("SELECT state, qq_message_id FROM qq_reverse_jobs"), [("confirmed", 81)])
        self.assertEqual([method for method, _ in self.tg_requests].count("getMe"), 1)
        await self.stop(*competitor)
        await self.stop(*sender)
        self.reverse_updates.append(update(29, now_ms()))
        restarted = await self.spawn("send")
        continued = await asyncio.wait_for(self.reverse_requests.get(), 5)
        self.assertEqual(continued["params"]["group_id"], GROUP)
        await ws.send_json(sent(82, group_id=GROUP) | {"echo": continued["echo"]})
        await self.eventually(lambda: 30 in self.poll_offsets and self.select(
            "SELECT 1 FROM qq_reverse_jobs WHERE tg_message_id=29 AND state='confirmed'"), receiver, restarted)
        self.assertEqual(self.select("SELECT tg_message_id, state, attempts FROM qq_reverse_jobs ORDER BY id"),
                         [(20, "confirmed", 1), (29, "confirmed", 1)])
        self.assertTrue(self.reverse_requests.empty())

    async def test_killed_sender_releases_claim_and_receiver_keeps_archiving(self):
        self.write_config(token=True)
        self.hold_first_send = True
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        sender = await self.spawn("send")
        await self.emit(ws, 11, "合成消息一")
        await self.eventually(lambda: self.tg_requests, receiver, sender)
        self.assertEqual(self.select("SELECT state FROM outbox"), [("inflight",)])
        await self.stop(*sender)
        self.release_tg.set()
        await self.eventually(lambda: self.select("SELECT state FROM outbox") == [("pending",)], receiver)
        await self.emit(ws, 12, "合成消息二")
        await self.emit(ws, 12, "重复帧不另建任务")
        await self.eventually(lambda: len(self.select("SELECT id FROM messages")) == 2, receiver)
        self.assertEqual(len(self.tg_requests), 1)
        self.assertEqual(self.select("SELECT action, reason FROM tg_egress_events"),
                         [("unknown", "delivery_unconfirmed")])
        [(deadline,)] = self.select("SELECT next_attempt_at FROM outbox WHERE last_error='delivery_unconfirmed'")
        await self.eventually(lambda: now_ms() >= deadline, receiver)

        resumed = await self.spawn("send")
        await self.eventually(lambda: len(self.select("SELECT tg_message_id FROM msg_map")) == 2,
                              receiver, resumed)
        self.assertEqual(self.select("SELECT qq_message_id, tg_message_id, tg_topic_id FROM msg_map"
                                     " ORDER BY qq_message_id"), [(11, 2, 7), (12, 3, 7)])
        self.assertEqual(self.select("SELECT state FROM outbox ORDER BY id"), [("done",), ("done",)])
        self.assertEqual([(method, body["chat_id"], body["message_thread_id"], body["text"].split("\n", 1)[1])
                          for method, body in self.tg_requests], [
            ("sendMessage", CHAT, 7, "合成消息一"), ("sendMessage", CHAT, 7, "合成消息一"),
            ("sendMessage", CHAT, 7, "合成消息二"),
        ])
        self.assertEqual(self.tg_requests[0], self.tg_requests[1])

    async def test_qq_disconnect_is_persisted_and_reconnect_does_not_repair_the_gap(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 21, "断线前")
        await self.eventually(lambda: self.select("SELECT resumed_at FROM qq_receive_gaps WHERE resumed_at IS NOT NULL"),
                              receiver)
        await ws.close()
        query = "SELECT id, started_at, resumed_at, coverage FROM qq_receive_gaps WHERE reason = 'onebot_disconnect'"
        [(gap_id, started, resumed, coverage)] = await self.eventually(lambda: self.select(query), receiver)
        self.assertIsNone(resumed)
        self.assertEqual(coverage, "unverified")
        restored_ws = await self.connect(receiver)
        self.assertEqual(self.select(query), [(gap_id, started, None, "unverified")])
        await self.emit(restored_ws, 22, "重连后")
        [(same_gap, _, resumed, coverage)] = await self.eventually(
            lambda: self.select(query + " AND resumed_at IS NOT NULL"), receiver)
        self.assertEqual(same_gap, gap_id)
        self.assertGreaterEqual(resumed, started)
        self.assertEqual(coverage, "unverified")
        self.assertEqual(self.select("SELECT body FROM messages ORDER BY id"), [("断线前",), ("重连后",)])

    async def test_killed_receiver_recovers_from_durable_checkpoint_and_stale_socket(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 31, "崩溃前已提交")
        [(checkpoint,)] = await self.eventually(
            lambda: self.select("SELECT last_confirmed_at FROM qq_receive_checkpoint"), receiver)
        await self.stop(*receiver)
        restarted = await self.spawn("receive")
        ws = await self.connect(restarted)
        query = "SELECT started_at, resumed_at, coverage FROM qq_receive_gaps WHERE reason = 'collector_restart'"
        self.assertEqual(self.select(query), [(checkpoint, None, "unverified")])
        await self.emit(ws, 31, "重送，不应改写原文")
        await ws.ping(b"test-barrier")
        await asyncio.wait_for(self.ws_barrier.wait(), 3)
        self.assertEqual(self.select(query), [(checkpoint, None, "unverified")])
        await self.emit(ws, 32, "重启后新消息")
        await self.eventually(lambda: self.select(query + " AND resumed_at IS NOT NULL"), restarted)
        self.assertEqual(self.select("SELECT body FROM messages ORDER BY id"), [("崩溃前已提交",), ("重启后新消息",)])
        self.assertEqual(self.select("SELECT state FROM outbox"), [("pending",), ("pending",)])

    async def test_oversized_group_name_does_not_wedge_receive(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 41, "正文保留", group_name="测试群" * 1500)
        await self.eventually(lambda: self.select("SELECT body FROM messages"), receiver)
        [(payload,)] = self.select("SELECT payload_json FROM outbox")
        text = json.loads(payload)["text"]
        self.assertLessEqual(len(text.encode("utf-16-le")) // 2, 4096)
        self.assertEqual(text.split("\n", 1)[1], "正文保留")

    async def test_tg_mapping_conflict_keeps_receiver_and_original_ack_alive(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 51, "先确认这条")
        await self.emit(ws, 52, "服务端重复映射 ID")
        await self.eventually(lambda: len(self.select("SELECT id FROM outbox")) == 2, receiver)
        peer = await self.open_ipc()
        self.assertEqual(await self.request(peer, **self.hello()), {"ok": True})
        claimed = await self.request(peer, op="claim")
        assert claimed is not None
        first = claimed["job"]
        self.assertEqual(await self.request(peer, op="start", id=first["id"], lease=first["lease"]), {"ok": True})
        self.assertEqual(await self.request(peer, op="finish", id=first["id"], lease=first["lease"],
                                            result={"message_id": 1, "topic": 7}),
                         {"ok": True, "confirmed": True})
        claimed = await self.request(peer, op="claim")
        assert claimed is not None
        second = claimed["job"]
        self.assertEqual(await self.request(peer, op="start", id=second["id"], lease=second["lease"]), {"ok": True})
        self.assertEqual(await self.request(peer, op="finish", id=second["id"], lease=second["lease"],
                                            result={"message_id": 1, "topic": 7}),
                         {"ok": True, "confirmed": False})
        self.assertEqual(self.select("SELECT qq_message_id, tg_message_id FROM msg_map"), [(51, 1)])
        self.assertEqual(self.select("SELECT state, last_error FROM outbox ORDER BY id"),
                         [("done", None), ("pending", "tg_mapping_conflict")])
        await self.emit(ws, 53, "确认故障不影响后续接收")
        await self.eventually(lambda: self.select("SELECT id FROM messages WHERE qq_message_id = 53"), receiver)

    async def test_claim_stays_connection_scoped_and_shutdown_closes_active_ipc(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 61, "本地领取测试")
        await self.eventually(lambda: self.select("SELECT id FROM outbox"), receiver)
        path = self.archive / "state" / "delivery.sock"
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        hello = self.hello()
        holder = await self.open_ipc()
        self.assertEqual(await self.request(holder, **hello), {"ok": True})
        claimed = await self.request(holder, op="claim")
        assert claimed is not None
        job_id = claimed["job"]["id"]
        intruder = await self.open_ipc()
        self.assertEqual(await self.request(intruder, **hello), {"error": "group_in_use"})
        self.assertEqual(self.select("SELECT state FROM outbox"), [("inflight",)])

        self.assertIsNone(await self.request(holder, op="finish", id=job_id + 1, lease=claimed["job"]["lease"],
                                             result={"message_id": 4, "topic": 7}))
        self.assertEqual(self.select("SELECT state, attempts, last_error FROM outbox"), [("pending", 0, None)])
        self.assertEqual(self.select("SELECT tg_message_id FROM msg_map"), [])

        active = await self.open_ipc()
        self.assertEqual(await self.request(active, **hello), {"ok": True})
        claimed = await self.request(active, op="claim")
        assert claimed is not None
        self.assertEqual(claimed["job"]["id"], job_id)
        proc, _ = receiver
        proc.terminate()
        self.assertEqual(await asyncio.wait_for(proc.wait(), 5), 0)
        self.assertFalse(path.exists())
        self.assertEqual(await asyncio.wait_for(active[0].read(), 3), b"")
        self.assertEqual(self.select("SELECT state FROM outbox"), [("pending",)])

    async def test_simulation_sender_without_token_cannot_publish_simulation_jobs(self):
        self.write_config(dry_run=True)
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        sim = await self.spawn("send")
        await self.emit(ws, 71, "模拟发送一")
        await self.eventually(lambda: self.select("SELECT state FROM outbox") == [("done",)], receiver, sim)
        await self.stop(*sim)
        await self.emit(ws, 72, "尚未处理的模拟发送")
        await self.eventually(lambda: len(self.select("SELECT id FROM messages")) == 2, receiver)
        await self.stop(*receiver)
        self.write_config(token=True)
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        sender = await self.spawn("send")
        await self.emit(ws, 73, "唯一真实模式夹具")
        await self.eventually(lambda: self.select("SELECT qq_message_id FROM msg_map") == [(73,)], receiver, sender)
        self.assertEqual(self.select("SELECT last_error FROM outbox ORDER BY id"), [("dry_run",), ("dry_run",), (None,)])
        self.assertEqual(len(self.tg_requests), 1)

    async def test_sender_uploads_archived_image_bytes_as_reply_without_qq_download(self):
        self.write_config(token=True)
        digest = hashlib.sha256(PNG).hexdigest()
        rel = Path("media") / "sha256" / digest[:2] / digest
        run = Config(routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)], dry_run=False)
        with closing(Storage.open(self.archive, run)) as storage:
            bridge = Bridge(run, storage)
            await bridge.on_onebot_event(qq_event([{"type": "text", "data": {"text": "合成锚点"}}], msg_id=81))
            (self.archive / rel).parent.mkdir(parents=True)
            (self.archive / rel).write_bytes(PNG)
            message = storage.message_by_qq(GROUP, 81)
            assert message is not None
            media = storage.attach_media(message["id"], kind="image")
            storage.update_image(media, state="stored", relative_path=str(rel), bytes=len(PNG), sha256=digest,
                                 mime="image/png")
            anchor = storage.db.execute("SELECT id FROM outbox WHERE message_id = ?", (message["id"],)).fetchone()[0]
            storage.enqueue("send_media", {"media_id": media}, message_id=message["id"], depends_on=anchor)
        receiver = await self.spawn("receive")
        await self.connect(receiver)
        sender = await self.spawn("send")
        await self.eventually(lambda: len(self.select("SELECT relation FROM msg_map")) == 2, receiver, sender)
        self.assertEqual([method for method, _ in self.tg_requests], ["sendMessage", "sendPhoto"])
        image = self.tg_requests[1][1]
        self.assertEqual(image["photo"], PNG)
        self.assertEqual(image["chat_id"], str(CHAT))
        self.assertEqual(image["message_thread_id"], "7")
        self.assertEqual(json.loads(image["reply_parameters"]), {"message_id": 1})

    async def test_sender_uploads_forward_card_and_album_anchor_over_ipc(self):
        self.write_config(token=True)
        digest = hashlib.sha256(PNG).hexdigest()
        rel = Path("media") / "sha256" / digest[:2] / digest
        run = Config(routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)], dry_run=False, id_prefix="＃")
        with closing(Storage.open(self.archive, run)) as storage:
            # 1) 合并转发 660px 卡片锚（经 delivery_ipc v5 传轻量元数据，send 侧只读 open_card）
            card_png = forward_card.render_card_png(
                forward_card.CardSpec(
                    nodes=(forward_card.CardNode(sender_label="甲", sender_id=None, body="跨进程卡片测试"),),
                    total_count=1,
                ),
                {},
            )
            artifact = forward_card.save_card(self.archive, card_png)
            m1, _ = storage.insert_message(GROUP, 82, body="[合并转发]", route_id=storage.route_ids[GROUP])
            storage.enqueue("send_anchor", {
                "forward_card": {
                    "relative_path": artifact.relative_path, "sha256": artifact.sha256,
                    "bytes": artifact.bytes, "width": artifact.width, "height": artifact.height,
                },
                "caption": "<b>＃测试用户</b> · 群 · 12-03 00:00\n<blockquote expandable>甲: 跨进程卡片测试</blockquote>\n完整内容：归档 ＃12345678",
                "parse_mode": "HTML",
                "fallback_text": "<b>＃测试用户</b> · 群 · 12-03 00:00\n完整内容：归档 ＃12345678",
                "fallback_parse_mode": "HTML",
                "_text_projected": True,
            }, message_id=m1)

            # 2) 两图相册锚（经 delivery_ipc v5 传 album_caption，仅 media[0] 带 caption）
            (self.archive / rel).parent.mkdir(parents=True, exist_ok=True)
            (self.archive / rel).write_bytes(PNG)
            m2, _ = storage.insert_message(GROUP, 83, body="相册图文[图片][图片]", route_id=storage.route_ids[GROUP])
            mid1 = storage.attach_media(m2, kind="image", ordinal=0)
            mid2 = storage.attach_media(m2, kind="image", ordinal=1)
            for mid in (mid1, mid2):
                storage.update_image(mid, state="stored", relative_path=str(rel), bytes=len(PNG),
                                     sha256=digest, mime="image/png")
            storage.enqueue("send_anchor", {
                "media_ids": [mid1, mid2],
                "caption": "[12-03 00:00] 测试用户 · ＃87654321\n相册图文",
                "fallback_text": "[12-03 00:00] 测试用户 · ＃87654321\n相册图文[图片][图片]",
                "_text_projected": True,
            }, message_id=m2)

        receiver = await self.spawn("receive")
        await self.connect(receiver)
        sender = await self.spawn("send")
        await self.eventually(lambda: len(self.select("SELECT relation FROM msg_map")) == 3, receiver, sender)
        self.assertEqual([method for method, _ in self.tg_requests], ["sendPhoto", "sendMediaGroup"])
        card_req = self.tg_requests[0][1]
        self.assertEqual(card_req["photo"], card_png)
        self.assertEqual(card_req["parse_mode"], "HTML")
        self.assertIn("<blockquote expandable>", card_req["caption"])
        album_req = self.tg_requests[1][1]
        album_items = json.loads(album_req["media"])
        self.assertEqual(len(album_items), 2)
        self.assertIn("相册图文", album_items[0]["caption"])
        self.assertNotIn("caption", album_items[1])
        self.assertEqual(self.select("SELECT qq_message_id, relation FROM msg_map ORDER BY tg_message_id"),
                         [(82, "anchor"), (83, "anchor"), (83, "media")])

    async def test_onebot_reporting_offline_does_not_require_ws_to_close(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        heartbeat = {"post_type": "meta_event", "meta_event_type": "heartbeat"}
        await ws.send_json(heartbeat | {"status": {"online": True, "good": True}})
        await self.eventually(lambda: self.select("SELECT last_confirmed_at FROM qq_receive_checkpoint"), receiver)
        await ws.send_json(heartbeat | {"status": {"online": False, "good": True}})
        query = "SELECT resumed_at, coverage FROM qq_receive_gaps WHERE reason = 'onebot_offline'"
        self.assertEqual(await self.eventually(lambda: self.select(query), receiver), [(None, "unverified")])
        await ws.send_json(heartbeat | {"status": {"online": True, "good": True}})
        self.assertTrue(await self.eventually(lambda: self.select(query + " AND resumed_at IS NOT NULL"), receiver))
        self.assertEqual(self.select("SELECT id FROM messages"), [])

    async def test_config_mismatch_refuses_old_destination(self):
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 91, "不要发往旧群")
        await self.eventually(lambda: self.select("SELECT state FROM outbox"), receiver)
        peer = await self.open_ipc()
        self.assertEqual(await self.request(peer, **self.hello(chat=CHAT - 1)), {"error": "incompatible_sender"})
        self.assertEqual(self.select("SELECT state FROM outbox"), [("pending",)])

    async def test_ipc_version_mismatch_refuses_sender_and_logs_rate_limited_warning(self):
        # P2-3 & P2-4: IPC version=4 显式拒连不丢任务，且 receive 侧打限频 WARNING
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        await self.emit(ws, 92, "版本不兼容时不丢任务")
        await self.eventually(lambda: self.select("SELECT state FROM outbox"), receiver)
        peer = await self.open_ipc()
        bad_hello = self.hello() | {"version": 4}
        self.assertEqual(await self.request(peer, **bad_hello), {"error": "incompatible_sender"})
        self.assertEqual(self.select("SELECT state FROM outbox"), [("pending",)])
        await self.stop(*receiver)

        # 进程内验证 DeliveryServer 在连续两次 version=4 握手时只输出 1 条限频 WARNING
        cfg = Config(routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)],
                     tg_api_base=f"http://{self.host}", dry_run=False, tg_bot_id=BOT)
        with closing(Storage.open(self.archive, cfg)) as store:
            runtime = Bridge(cfg, store)
            server = delivery_ipc.DeliveryServer(runtime)

            class FakeWriter:
                def __init__(self):
                    self.frames: list[bytes] = []
                    self.transport = SimpleNamespace(abort=lambda: None)

                def get_extra_info(self, name):
                    if name == "socket":
                        return SimpleNamespace(getsockopt=lambda *_: struct.pack("iII", 1, os.geteuid(), 1))
                    return None

                def write(self, data: bytes):
                    self.frames.append(data)

                async def drain(self):
                    pass

                def close(self):
                    pass

                async def wait_closed(self):
                    pass

            with self.assertLogs("delivery_ipc", "WARNING") as logs:
                for _ in range(2):
                    reader = asyncio.StreamReader()
                    reader.feed_data((json.dumps(bad_hello) + "\n").encode())
                    reader.feed_eof()
                    writer = FakeWriter()
                    await server.handle(reader, writer)
                    self.assertEqual(json.loads(writer.frames[0]), {"error": "incompatible_sender"})
            self.assertEqual(len(logs.records), 1)
            self.assertIn("4", logs.output[0])
            self.assertIn(str(delivery_ipc.PROTOCOL_VERSION), logs.output[0])

    async def test_split_cli_rejects_bad_max_text_and_non_loopback_plain_tg(self):
        for role, field, extra, api_base in (
            ("receive", "max_text", 'max_text = "3500"', None),
            ("send", "tg_api_base", "", "http://192.0.2.1"),
        ):
            with self.subTest(role=role, field=field):
                self.write_config(extra=extra, api_base=api_base, token=role == "send")
                proc, output = await self.spawn(role)
                with self.assertRaisesRegex(AssertionError, "exited 2"):
                    await asyncio.wait_for(self.eventually(lambda: self.archive.exists(), (proc, output)), 2)
                self.assertIn(field, (await output).decode())
                self.assertFalse(self.archive.exists())

    async def test_redirect_is_not_followed_and_records_bounded_retry(self):
        self.write_config(token=True)
        self.redirect_first_send = True
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        sender = await self.spawn("send")
        await self.emit(ws, 101, "测试重定向")
        await self.eventually(lambda: self.select("SELECT next_attempt_at FROM outbox WHERE last_error='tg_redirect'"),
                              receiver, sender)
        self.assertEqual(len(self.tg_requests), 1)
        await self.eventually(lambda: self.select("SELECT state FROM outbox") == [("done",)], receiver, sender)
        self.assertEqual(len(self.tg_requests), 2)

    async def test_bad_saved_tasks_do_not_stop_or_starve_receiver(self):
        self.write_config(token=True)
        cfg = Config(routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)], dry_run=False)
        with closing(Storage.open(self.archive, cfg)) as store:
            row, _ = store.insert_message(GROUP, 111, body="合成归档", route_id=store.route_ids[GROUP])
            store.enqueue("send_anchor", {}, message_id=row)
            bad = store.enqueue("send_media", {}, message_id=row)
            store.db.execute("UPDATE outbox SET payload_json = ? WHERE id = ?", ("not-json", bad))
            store.enqueue("fetch_qq_image", {}, message_id=row)
            other, _ = store.insert_message(GROUP, 112, body="另一条归档", route_id=store.route_ids[GROUP])
            media = store.attach_media(other, kind="image")
            store.enqueue("fetch_qq_image", {"media_id": media, "reason": "missing_locator"}, message_id=other)
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        sender = await self.spawn("send")
        await self.emit(ws, 113, "正常消息继续接收")
        await self.eventually(lambda: self.select("SELECT qq_message_id FROM msg_map") == [(113,)], receiver, sender)
        self.assertEqual(self.select("SELECT state, last_error FROM outbox ORDER BY id"), [
            ("dead", "invalid_outbox_payload"), ("dead", "legacy_original_missing"),
            ("dead", "invalid_outbox_payload"), ("dead", "missing_locator"), ("done", None),
        ])

    async def test_stalled_sender_lease_expires_without_a_disconnect_from_client(self):
        cfg = Config(routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=7)], dry_run=False,
                     tg_api_base=f"http://{self.host}")
        with closing(Storage.open(self.archive, cfg)) as store, patch.object(delivery_ipc, "CLAIM_TIMEOUT", 0.1):
            bridge = Bridge(cfg, store)
            await bridge.on_onebot_event(qq_event([{"type": "text", "data": {"text": "租约夹具"}}], msg_id=121))
            async with asyncio.TaskGroup() as workers, delivery_ipc.listen(bridge, workers):
                holder = await self.open_ipc()
                self.assertEqual(await self.request(holder, **self.hello()), {"ok": True})
                claimed = await self.request(holder, op="claim")
                assert claimed is not None
                self.assertEqual(await asyncio.wait_for(holder[0].read(), 2), b"")
                self.assertEqual(self.select("SELECT state, attempts FROM outbox"), [("pending", 0)])
                successor = await self.open_ipc()
                self.assertEqual(await self.request(successor, **self.hello()), {"ok": True})
                reclaimed = (await self.request(successor, op="claim"))["job"]
                self.assertNotEqual(reclaimed.pop("lease"), claimed["job"].pop("lease"))
                self.assertEqual(reclaimed, claimed["job"])

    async def test_history_cli_and_rpc_use_the_running_collector(self):
        self.history_requests = asyncio.Queue()
        receiver = await self.spawn("receive")
        ws = await self.connect(receiver)
        path = self.archive / "state" / "history.sock"
        await self.eventually(path.is_socket, receiver)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)

        async def cli(*arguments):
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-B", str(REPO / "backfill.py"), str(self.cfg), *arguments,
                cwd=REPO, env={"HOME": str(self.tmp), "PATH": os.defpath},
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), 5)
            self.assertEqual(proc.returncode, 0, stderr.decode())
            return json.loads(stdout)

        group = str(GROUP)
        self.assertIsNone(await cli("status", group))
        started = await cli("start", group, "--limit", "1", "--max-pages", "2")
        self.assertEqual(started["state"], "pending")
        request = await asyncio.wait_for(self.history_requests.get(), 5)
        self.assertEqual(request["action"], "get_group_msg_history")
        self.assertEqual(request["params"], {"group_id": GROUP, "count": 50})
        await self.emit(ws, 131, "live during history")
        await self.emit(ws, 132, "unmatched echo", echo="different-correlation")
        await self.eventually(lambda: self.select("SELECT id FROM messages"), receiver)
        history = qq_event([{"type": "text", "data": {"text": "history fixture"}}], msg_id=133)
        await ws.send_json({"echo": request["echo"], "retcode": 0,
                            "data": {"messages": [history | {"message_seq": 400, "time": 1735689600}]}})
        await self.eventually(lambda: len(self.select("SELECT id FROM messages")) == 2, receiver)
        self.assertEqual(self.select("SELECT qq_message_id, is_backfill FROM messages ORDER BY id"),
                         [(131, 0), (133, 1)])
        self.assertEqual(self.select("SELECT priority, kind FROM outbox"), [(0, "send_anchor")])
        self.assertEqual((await cli("status", group))["reason"], "limit")
        started = await cli("start", group, "--limit", "1", "--max-pages", "1")
        self.assertEqual((await cli("pause", group))["state"], "paused")
        abandoned = await cli("abandon", group)
        self.assertEqual((abandoned["id"], abandoned["state"], abandoned["reason"]),
                         (started["id"], "blocked", "operator_abandoned"))
        self.assertEqual(await cli("status", group), abandoned)
