"""Private Unix socket: one sender session per QQ group, with one outstanding claim."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import stat
import struct
from contextlib import asynccontextmanager, suppress
from pathlib import Path

import tg_egress
from bridge import TG_CLAIM_TIMEOUT, TG_SEND_TIMEOUT, Bridge

LOG = logging.getLogger("delivery_ipc")
FRAME_LIMIT = 64 * 1024
IO_TIMEOUT = 5
IDLE_TIMEOUT = 15
SEND_TIMEOUT = TG_SEND_TIMEOUT
CLAIM_TIMEOUT = TG_CLAIM_TIMEOUT
POLL_INTERVAL = 1
PROTOCOL_VERSION = 5
VERSION_WARN_INTERVAL = 60


class ProtocolError(ValueError):
    pass


class LeaseDisconnected(RuntimeError):
    pass


def socket_path(root: Path) -> Path:
    return root / "state" / "delivery.sock"


def _check_socket(path: Path):
    info = path.lstat()
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
        raise ValueError(f"{path.name} 必须是运行用户持有的 Unix socket")
    return info


def _check_archive(root: Path) -> None:
    for path in (root, root / "state"):
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or (path == root and info.st_mode & 0o077):
            raise ValueError("归档目录必须为运行用户私有")


def _check_peer(writer) -> None:
    sock = writer.get_extra_info("socket")
    if sock is None:
        raise ProtocolError("missing_peer_credentials")
    creds = struct.Struct("iII")
    _, uid, _ = creds.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, creds.size))
    if uid != os.geteuid():
        raise ProtocolError("peer_uid_mismatch")


async def _read(reader, *, limit=FRAME_LIMIT, object_pairs_hook=None) -> dict:
    try:
        frame = await reader.readline()
        if not frame:
            raise EOFError
        if not frame.endswith(b"\n") or len(frame) > limit:
            raise ProtocolError("invalid_frame")
        value = json.loads(frame, object_pairs_hook=object_pairs_hook)
    except (ValueError, RecursionError) as exc:
        raise ProtocolError("invalid_frame") from exc
    if not isinstance(value, dict):
        raise ProtocolError("invalid_frame")
    return value


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("invalid_frame")
        result[key] = value
    return result


async def _write(writer, value: dict, *, limit=FRAME_LIMIT) -> None:
    frame = (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode(errors="backslashreplace")
    if len(frame) > limit:
        raise ProtocolError("frame_too_large")
    writer.write(frame)
    await asyncio.wait_for(writer.drain(), IO_TIMEOUT)


async def _close(writer) -> None:
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), IO_TIMEOUT)
    except OSError:
        writer.transport.abort()
    except asyncio.CancelledError:
        writer.transport.abort()
        raise


class DeliveryServer:
    def __init__(self, bridge: Bridge) -> None:
        self.bridge = bridge
        self.groups: set[int] = set()
        self.busy: set[int] = set()
        self.stopping = False
        self._version_warn_at: float = float("-inf")

    def _compatible(self, hello):
        cfg = self.bridge.cfg
        group = hello.get("group")
        if (hello.keys() != {"op", "version", "group", "dry_run", "route", "history_route", "api_base", "bot_id"}
                or hello["op"] != "hello" or type(hello["version"]) is not int or hello["version"] != PROTOCOL_VERSION
                or type(group) is not int or group not in self.bridge._outbox_ready
                or hello["dry_run"] is not cfg.dry_run or hello["api_base"] != cfg.tg_api_base.rstrip("/")):
            return False
        route = cfg.qq_routes[group]
        for key, expected in (("route", route.live_target), ("history_route", route.history_target)):
            target = hello[key]
            if not isinstance(target, list) or any(type(item) is not int for item in target) or tuple(target) != expected:
                return False
        bot_id = hello["bot_id"]
        return bot_id is None if cfg.dry_run else (tg_egress.valid_int(bot_id) and cfg.tg_bot_id in (0, bot_id))

    async def handle(self, reader, writer) -> None:
        active_group = None
        job = spec = deadline = None
        started = expired = cancelled = False
        store = self.bridge.storage
        assert store is not None
        loop = asyncio.get_running_loop()
        try:
            _check_peer(writer)
            hello = await asyncio.wait_for(_read(reader, object_pairs_hook=unique_fields), IO_TIMEOUT)
            if store.restore_held:
                await _write(writer, {"error": "restore_held"})
                return
            if not self._compatible(hello):
                if hello.get("op") == "hello" and hello.get("version") != PROTOCOL_VERSION:
                    now = loop.time()
                    if now - self._version_warn_at >= VERSION_WARN_INTERVAL:
                        self._version_warn_at = now
                        LOG.warning(
                            "拒绝不兼容的发送器协议版本（收到 %r，期望 %s），请同步升级收发进程",
                            hello.get("version"), PROTOCOL_VERSION,
                        )
                await _write(writer, {"error": "incompatible_sender"})
                return
            group, bot_id = hello["group"], hello["bot_id"]
            if group in self.groups:
                await _write(writer, {"error": "group_in_use"})
                return
            if bot_id is not None and not store.egress.bind(bot_id, self.bridge.cfg.tg_bot_id):
                await _write(writer, {"error": "incompatible_sender"})
                return
            self.groups.add(group)
            active_group = group
            await _write(writer, {"ok": True})
            while True:
                timeout = max(0, deadline - loop.time()) if deadline is not None else IDLE_TIMEOUT
                request = await asyncio.wait_for(_read(reader, object_pairs_hook=unique_fields), timeout)
                if request == {"op": "claim"} and job is None:
                    claimed = self.bridge._claim_tg_job((group,), bot_id, peers=tuple(self.groups - self.busy),
                                                        lease_ms=int(CLAIM_TIMEOUT * 1000))
                    if claimed is not None and claimed[1] is not None:
                        job, spec = claimed
                        self.busy.add(group)
                        deadline = loop.time() + CLAIM_TIMEOUT
                    await _write(writer, {"job": spec})
                    continue
                if (job is None or type(request.get("id")) is not int or request["id"] != job["id"]
                        or request.get("lease") != job["owner"]):
                    raise ProtocolError("unexpected_request")
                if request.keys() == {"op", "id", "lease"} and request["op"] == "start" and not started:
                    if spec["simulated"]:
                        raise ProtocolError("invalid_start")
                    started = self.bridge._start_tg_job(job)
                    if not started:
                        job = spec = deadline = None
                        self.busy.remove(group)
                    await _write(writer, {"ok": started})
                elif (request.keys() == {"op", "id", "lease", "result"} and request["op"] == "finish"
                      and isinstance(request["result"], dict)):
                    try:
                        confirmed = self.bridge._finish_tg_job(job, spec, request["result"])
                    except ValueError as exc:
                        raise ProtocolError("invalid_finish") from exc
                    store.egress.abandon(job, self.bridge.clock(), expired=True)
                    job = spec = deadline = None
                    started = False
                    self.busy.remove(group)
                    await _write(writer, {"ok": True, "confirmed": confirmed})
                else:
                    raise ProtocolError("unexpected_request")
        except TimeoutError:
            expired = True
        except asyncio.CancelledError:
            cancelled = True
            raise
        except (EOFError, OSError, ProtocolError):
            pass
        finally:
            try:
                if job is not None:
                    store.egress.abandon(job, self.bridge.clock(), expired=expired,
                                         collector_exit=self.stopping or cancelled)
            finally:
                if active_group is not None:
                    self.busy.discard(active_group)
                    self.groups.remove(active_group)
                await _close(writer)


@asynccontextmanager
async def listen(bridge: Bridge, workers: asyncio.TaskGroup):
    store = bridge.storage
    assert store is not None and store.root is not None
    server = DeliveryServer(bridge)
    async with listen_private(socket_path(store.root), server.handle, workers,
                              max_clients=len(bridge._outbox_ready) + 8):
        try:
            yield
        finally:
            server.stopping = True


@asynccontextmanager
async def listen_private(path: Path, handle, workers: asyncio.TaskGroup, *,
                         frame_limit=FRAME_LIMIT, max_clients=None):
    try:
        old = _check_socket(path)
    except FileNotFoundError:
        pass
    else:
        # The SQLite writer lock excludes another collector; still refuse a live socket.
        try:
            _, writer = await asyncio.wait_for(asyncio.open_unix_connection(path), IO_TIMEOUT)
        except ConnectionRefusedError:
            current = _check_socket(path)
            if (current.st_dev, current.st_ino) != (old.st_dev, old.st_ino):
                raise RuntimeError(f"{path.name} 在启动时已被替换")
            path.unlink()
        else:
            await _close(writer)
            raise RuntimeError(f"{path.name} 已在监听")
    streams = set()
    stopping = False

    async def serve(reader, writer):
        try:
            await handle(reader, writer)
        finally:
            streams.discard(writer)

    def on_client(reader, writer):
        if stopping or (max_clients is not None and len(streams) >= max_clients):
            writer.close()
            return
        streams.add(writer)
        child = serve(reader, writer)
        try:
            workers.create_task(child)
        except RuntimeError:
            child.close()
            streams.discard(writer)
            writer.close()

    server = await asyncio.start_unix_server(on_client, path=path, limit=frame_limit,
                                             backlog=100 if max_clients is None else max_clients)
    bound = path.lstat()
    try:
        path.chmod(0o600)
        yield
    finally:
        stopping = True
        server.close()
        for writer in tuple(streams):
            writer.transport.abort()
        with suppress(TimeoutError):
            await asyncio.wait_for(server.wait_closed(), IO_TIMEOUT)
        with suppress(FileNotFoundError):
            current = path.lstat()
            if (current.st_dev, current.st_ino) == (bound.st_dev, bound.st_ino):
                path.unlink()


async def _rpc(reader, writer, **request) -> dict:
    await _write(writer, request)
    result = await asyncio.wait_for(_read(reader, object_pairs_hook=unique_fields), IO_TIMEOUT)
    if "error" in result:
        code = result["error"]
        raise ProtocolError(code if code in ("group_in_use", "incompatible_sender", "restore_held") else "invalid_response")
    return result


async def deliver_route(bridge: Bridge, root: Path, group: int) -> None:
    path = socket_path(root)
    route = bridge.cfg.qq_routes[group]
    bot_id = None if bridge.cfg.dry_run else tg_egress.token_bot_id(bridge.cfg.tg_token)
    waiting = False
    while True:
        try:
            _check_archive(root)
            if _check_socket(path).st_mode & 0o077:
                raise ValueError("delivery.sock 权限必须为运行用户私有")
            reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path, limit=FRAME_LIMIT), IO_TIMEOUT)
            try:
                _check_peer(writer)
                reply = await _rpc(reader, writer, op="hello", version=PROTOCOL_VERSION, group=group,
                                   dry_run=bridge.cfg.dry_run, route=list(route.live_target),
                                   history_route=list(route.history_target), api_base=bridge.cfg.tg_api_base.rstrip("/"),
                                   bot_id=bot_id)
                if reply != {"ok": True}:
                    raise ProtocolError("invalid_handshake")
                waiting = False
                LOG.info("发送器已连接归档接收器")
                while True:
                    reply = await _rpc(reader, writer, op="claim")
                    if reply.keys() != {"job"}:
                        raise ProtocolError("invalid_claim")
                    job = reply["job"]
                    if job is None:
                        await asyncio.sleep(POLL_INTERVAL)
                        continue
                    if bridge.cfg.dry_run and job["simulated"] is not True:
                        raise ProtocolError("live_job_in_dry_run")

                    async def start():
                        try:
                            response = await _rpc(reader, writer, op="start", id=job["id"], lease=job["lease"])
                            if response.keys() != {"ok"} or type(response["ok"]) is not bool:
                                raise ProtocolError("invalid_start_reply")
                            return response["ok"]
                        except (EOFError, OSError, ProtocolError) as exc:
                            raise LeaseDisconnected from exc

                    try:
                        async with asyncio.timeout(SEND_TIMEOUT):
                            result = await bridge._attempt_tg_job(job, root, start)
                    except TimeoutError:
                        result = {"error": "TimeoutError"}
                    if result is None:
                        continue
                    reply = await _rpc(reader, writer, op="finish", id=job["id"], lease=job["lease"], result=result)
                    if reply.get("ok") is not True or type(reply.get("confirmed")) is not bool:
                        raise ProtocolError("invalid_finish_reply")
                    if reply["confirmed"]:
                        LOG.info("已确认 TG 待发任务 %s（dry_run=%s）", job["id"], job["simulated"])
            finally:
                await _close(writer)
        except (EOFError, OSError, ProtocolError, LeaseDisconnected) as exc:
            if not waiting:
                LOG.warning("无法使用归档接收器（%s），等待重连", str(exc) if isinstance(exc, ProtocolError)
                            else type(exc).__name__)
            waiting = True
            await asyncio.sleep(POLL_INTERVAL)
