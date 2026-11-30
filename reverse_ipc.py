"""Same-UID Telegram poll session. Only the collector commits the cursor and queue."""
from __future__ import annotations

import asyncio
import errno
import logging
import os
import socket
import sqlite3
from contextlib import asynccontextmanager, contextmanager

import aiohttp

import delivery_ipc
import reverse
from bridge import TelegramError
from storage import now_ms
from tg_egress import token_bot_id, valid_int

LOG = logging.getLogger("reverse_ipc")
RESULT_LIMIT = 512 * 1024
FRAME_LIMIT = 2 * RESULT_LIMIT
POLL_IDLE = 75
VERSION = 1


def socket_path(root):
    return root / "state" / "reverse.sock"


class PollServer:
    def __init__(self, delivery):
        self.delivery = delivery
        self.active = False

    async def handle(self, reader, writer):
        acquired = bound = False
        cursor = None
        expires_at = 0
        try:
            delivery_ipc._check_peer(writer)
            hello = await _read(reader, delivery_ipc.IO_TIMEOUT)
            if self.delivery.store.restore_held:
                await delivery_ipc._write(writer, {"ok": False, "error": "restore_held"})
                return
            bot = hello.get("bot_id")
            account = self.delivery.store.egress.bot()
            if (hello.keys() != {"op", "version", "bot_id", "policy"} or hello["op"] != "hello"
                    or type(hello["version"]) is not int or hello["version"] != VERSION or not valid_int(bot)
                    or self.delivery.cfg.tg_bot_id not in (0, bot) or account not in (None, bot)
                    or not self.delivery.routes or hello["policy"] != self.delivery.policy):
                await delivery_ipc._write(writer, {"ok": False, "error": "incompatible_poller"})
                return
            if self.active:
                await delivery_ipc._write(writer, {"ok": False, "error": "poller_in_use"})
                return
            self.active = acquired = True
            await delivery_ipc._write(writer, {"ok": True, "result": {}})
            while True:
                request = await _read(reader, POLL_IDLE)
                if request == {"op": "cursor"}:
                    if not bound:
                        bound = self.delivery.bind(bot)
                        if not bound:
                            raise reverse.ReverseError("incompatible_poller")
                    cursor = self.delivery.cursor(bot)
                    expires_at = self.delivery.clock() + POLL_IDLE * 1000
                    result = cursor | {"expires_at": expires_at}
                elif (cursor is not None and request.keys() == {"op", "epoch", "offset", "updates"}
                      and request["op"] == "batch" and valid_int(request["epoch"])
                      and valid_int(request["offset"], minimum=0)
                      and (request["epoch"], request["offset"]) == (cursor["epoch"], cursor["offset"])):
                    if not 0 < expires_at - self.delivery.clock() <= POLL_IDLE * 1000:
                        raise reverse.ReverseError("stale_cursor")
                    result = self.delivery.ingest(bot, cursor, request["updates"])
                    cursor = None
                else:
                    raise reverse.ReverseError("invalid_poll_request")
                await delivery_ipc._write(writer, {"ok": True, "result": result})
        except (EOFError, OSError, TimeoutError, delivery_ipc.ProtocolError):
            pass
        except (reverse.ReverseError, sqlite3.Error) as exc:
            error = str(exc) if isinstance(exc, reverse.ReverseError) else "archive_write_failed"
            try:
                await delivery_ipc._write(writer, {"ok": False, "error": error})
            except (OSError, TimeoutError):
                pass
        finally:
            if acquired:
                self.active = False
            await delivery_ipc._close(writer)


@asynccontextmanager
async def listen(delivery, workers):
    if not delivery.routes:
        yield
        return
    server = PollServer(delivery)
    async with delivery_ipc.listen_private(socket_path(delivery.store.root), server.handle, workers,
                                           frame_limit=FRAME_LIMIT, max_clients=4):
        yield


async def _read(reader, timeout):
    return await asyncio.wait_for(delivery_ipc._read(reader, limit=FRAME_LIMIT,
                                                     object_pairs_hook=delivery_ipc.unique_fields), timeout)


async def _rpc(reader, writer, **request):
    await delivery_ipc._write(writer, request, limit=FRAME_LIMIT)
    reply = await _read(reader, delivery_ipc.IO_TIMEOUT)
    if reply.keys() != {"ok", "result"} or reply["ok"] is not True or not isinstance(reply["result"], dict):
        raise reverse.ReverseError("collector_rejected")
    return reply["result"]


async def poll_once(telegram, reader, writer):
    cursor = await _rpc(reader, writer, op="cursor")
    if (cursor.keys() != {"epoch", "offset", "expires_at"} or not valid_int(cursor["epoch"])
            or not valid_int(cursor["offset"], minimum=0) or not valid_int(cursor["expires_at"])):
        raise reverse.ReverseError("invalid_cursor")
    if not 0 < cursor["expires_at"] - now_ms() <= POLL_IDLE * 1000:
        raise reverse.ReverseError("stale_cursor")
    offset = cursor["offset"]
    updates = await telegram.call("getUpdates", offset=offset, timeout=telegram.cfg.tg_poll_timeout,
                                  limit=reverse.BATCH_LIMIT, allowed_updates=["message"], result_limit=RESULT_LIMIT)
    reverse.validate_batch(updates)
    result = await _rpc(reader, writer, op="batch", epoch=cursor["epoch"], offset=offset, updates=updates)
    if (result.keys() != {"queued", "duplicates", "filtered", "pending_offset", "acknowledged_offset"}
            or not isinstance(result["filtered"], dict)
            or not valid_int(result["pending_offset"], minimum=0)
            or result["pending_offset"] != max(offset, max((item["update_id"] + 1 for item in updates), default=0))
            or not valid_int(result["acknowledged_offset"], minimum=0) or result["acknowledged_offset"] != offset):
        raise reverse.ReverseError("invalid_batch_receipt")
    counts = [result["queued"], result["duplicates"], *result["filtered"].values()]
    if any(not valid_int(count, minimum=0) for count in counts) or sum(counts) != len(updates):
        raise reverse.ReverseError("invalid_batch_receipt")
    return result


@contextmanager
def poll_owner(bot):
    # Linux abstract Unix address, scoped to this UID and network namespace. The
    # kernel releases it when the process exits, including after a crash.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as owner:
        try:
            owner.bind(f"\0qq-tg-bridge-poll-{os.geteuid()}-{bot}")
        except OSError as exc:
            if exc.errno == errno.EADDRINUSE:
                raise reverse.ReverseError("poller_in_use") from None
            raise
        yield


async def _poll_session(telegram, root, bot, path):
    delivery_ipc._check_archive(root)
    if delivery_ipc._check_socket(path).st_mode & 0o077:
        raise reverse.ReverseError("unsafe_socket")
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path, limit=FRAME_LIMIT),
                                            delivery_ipc.IO_TIMEOUT)
    try:
        delivery_ipc._check_peer(writer)
        if await _rpc(reader, writer, op="hello", version=VERSION, bot_id=bot,
                      policy=reverse.policy_id(telegram.cfg)) != {}:
            raise reverse.ReverseError("invalid_handshake")
        me = await telegram.call("getMe", result_limit=8192)
        if not isinstance(me, dict) or not valid_int(me.get("id")) or me["id"] != bot or me.get("is_bot") is not True:
            raise reverse.ReverseError("bot_identity_mismatch")
        loop = asyncio.get_running_loop()
        while True:
            started = loop.time()
            await poll_once(telegram, reader, writer)
            await asyncio.sleep(max(0, 0.5 - (loop.time() - started)))
    finally:
        await delivery_ipc._close(writer)


async def run(telegram, root):
    cfg = telegram.cfg
    if not reverse.enabled_routes(cfg):
        return
    bot = token_bot_id(cfg.tg_token)
    if bot is None or cfg.tg_bot_id not in (0, bot):
        raise reverse.ReverseError("bot_identity_mismatch")
    path = socket_path(root)
    last_error = None
    while True:
        try:
            with poll_owner(bot):
                await _poll_session(telegram, root, bot, path)
        except (EOFError, OSError, TimeoutError, ValueError, TelegramError, aiohttp.ClientError) as exc:
            code = exc.code if isinstance(exc, TelegramError) else type(exc).__name__
            if code != last_error:
                LOG.warning("TG 回传轮询等待恢复（%s）", code)
                last_error = code
            delay = exc.retry_after_ms if isinstance(exc, TelegramError) else None
            await asyncio.sleep(max(3, delay / 1000) if valid_int(delay) else 3)
