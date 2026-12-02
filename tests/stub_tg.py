#!/usr/bin/env python3
"""假的 Telegram Bot API，用来在没有真 token 的情况下自测桥的 TG 侧。

    python3 tests/stub_tg.py 18081

支持的接口（够桥用就行）：
    POST /bot<token>/getMe
    POST /bot<token>/getUpdates      ← 由 POST /_inject 注入
    POST /bot<token>/sendMessage     ← 记录到 /_sent
    POST /bot<token>/sendPhoto       ← 记录到 /_sent
    POST /bot<token>/sendDocument    ← 记录到 /_sent
    POST /bot<token>/getFile
    GET  /file/bot<token>/<path>
    POST /_inject   {"text": "...", "chat": -1000000000101, "user": 10002}  或 {"photo": "F1"}
    GET  /_sent                                                              ← 已发送记录
    POST /_clear
"""

from __future__ import annotations

import hashlib
import json
import sys
import time

from aiohttp import web

UPDATES: list[dict] = []
SENT: list[dict] = []
NEXT_UPDATE_ID = 1000


async def get_me(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "result": {
        "id": 777, "is_bot": True, "first_name": "stub", "username": "stub_bot"}})


async def get_updates(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "result": UPDATES})


async def record(request: web.Request) -> web.Response:
    if getattr(request, "content_type", None) == "multipart/form-data":
        body = {}
        async for part in await request.multipart():
            if part.filename is None:
                body[part.name] = await part.text()
                continue
            digest = hashlib.sha256()
            size = 0
            while chunk := await part.read_chunk():
                digest.update(chunk)
                size += len(chunk)
            body[part.name] = {"filename": part.filename, "bytes": size, "sha256": digest.hexdigest()}
    else:
        body = await request.json()
    method = request.match_info["method"]
    base_id = sum(len(item.get("message_ids", [1])) for item in SENT) + 1
    if method == "sendMediaGroup":
        items = json.loads(body["media"])
        chat_id = int(body["chat_id"])
        topic = int(body["message_thread_id"]) if "message_thread_id" in body else None
        msg_ids = list(range(base_id, base_id + len(items)))
        SENT.append({"method": method, "params": body, "ts": time.time(), "message_ids": msg_ids})
        result = [
            {"message_id": mid, "chat": {"id": chat_id},
             **({"message_thread_id": topic} if topic is not None else {})}
            for mid in msg_ids
        ]
        return web.json_response({"ok": True, "result": result})
    SENT.append({"method": method, "params": body, "ts": time.time(), "message_ids": [base_id]})
    return web.json_response({"ok": True, "result": {"message_id": base_id}})


async def get_file(request: web.Request) -> web.Response:
    body = await request.json()
    return web.json_response({"ok": True, "result": {
        "file_id": body.get("file_id"), "file_path": "photos/fake.jpg", "file_size": 11}})


async def file_dl(request: web.Request) -> web.Response:
    return web.Response(body=b"\xff\xd8\xff\xe0fakejpeg", content_type="image/jpeg")


async def inject(request: web.Request) -> web.Response:
    global NEXT_UPDATE_ID
    body = await request.json()
    msg: dict = {"message_id": NEXT_UPDATE_ID,
                 "chat": {"id": body.get("chat", -1000000000101)},
                 "from": {"id": body.get("user", 10002), "first_name": "测试用户"}}
    if body.get("photo"):
        msg["photo"] = [{"file_id": body["photo"], "file_size": 11}]
        if body.get("text"):
            msg["caption"] = body["text"]
    else:
        msg["text"] = body.get("text", "")
    UPDATES.append({"update_id": NEXT_UPDATE_ID, "message": msg})
    NEXT_UPDATE_ID += 1
    return web.json_response({"ok": True, "update_id": NEXT_UPDATE_ID - 1})


async def sent(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "result": SENT})


async def clear(request: web.Request) -> web.Response:
    UPDATES.clear()
    SENT.clear()
    return web.json_response({"ok": True})


def make_app() -> web.Application:
    app = web.Application()
    app.router.add_post("/bot{token}/getMe", get_me)
    app.router.add_post("/bot{token}/getUpdates", get_updates)
    app.router.add_post("/bot{token}/{method:sendMessage|sendPhoto|sendDocument|sendVideo|sendMediaGroup}", record)
    app.router.add_post("/bot{token}/getFile", get_file)
    app.router.add_get("/file/bot{token}/{tail:.*}", file_dl)
    app.router.add_post("/_inject", inject)
    app.router.add_get("/_sent", sent)
    app.router.add_post("/_clear", clear)
    return app


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 18081
    print(json.dumps({"stub_tg": "listening", "port": port}), flush=True)
    web.run_app(make_app(), host="127.0.0.1", port=port, print=None)
