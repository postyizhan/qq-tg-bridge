"""Serve or query a local archive over a dedicated Unix socket."""
from __future__ import annotations

import argparse
import asyncio
import errno
import fcntl
import hashlib
import json
import os
import re
import signal
import socket
import stat
import struct
import sys
import tempfile
from concurrent.futures.thread import BrokenThreadPool
from contextlib import closing, contextmanager, suppress
from pathlib import Path

from archive_reader import (
    Archive, CLIENT_LIMIT, FILE_CHUNK, FILE_LIMIT, QueryError, directory, id_value,
)

REQUEST_LIMIT = 8 * 1024
RESPONSE_LIMIT = 512 * 1024
REQUEST_SECONDS = 3
SESSION_SECONDS = 15
PEERCRED = struct.Struct("iII")
EXIT_CODES = {
    "not_found": 3, "unauthorized_peer": 4, "archive_busy": 5, "archive_unavailable": 5,
    "query_timeout": 5, "invalid_response": 5, "service_unavailable": 5, "response_limit": 5,
}


def check_peer(sock, allowed):
    try:
        if sock is None:
            raise ValueError
        pid, uid, _ = PEERCRED.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, PEERCRED.size))
    except (AttributeError, OSError, ValueError, struct.error):
        raise QueryError("unauthorized_peer") from None
    if pid <= 0 or uid not in allowed:
        raise QueryError("unauthorized_peer")
    return uid


def _unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError
        obj[key] = value
    return obj


def _invalid_constant(_value):
    raise ValueError


def _decode(frame, limit, error):
    try:
        if len(frame) > limit or not frame.endswith(b"\n"):
            raise ValueError
        value = json.loads(frame.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_invalid_constant)
        if not isinstance(value, dict):
            raise ValueError
        return value
    except (ValueError, RecursionError):
        raise QueryError(error) from None


def _encode(obj):
    return (json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", "backslashreplace")


def _socket_stat(path, uid, *, dir_fd=None):
    info = os.stat(path, follow_symlinks=False, dir_fd=dir_fd)
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != uid:
        raise QueryError("unsafe_socket" if dir_fd is not None else "unauthorized_peer")
    return info


def _socket_location(path):
    if (not path.is_absolute() or path.anchor != "/" or ".." in path.parts
            or not path.name or len(os.fsencode(path)) > 107):
        raise QueryError("invalid_socket_path")


def _remove_socket(parent, name, expected):
    with suppress(FileNotFoundError):
        current = os.stat(name, follow_symlinks=False, dir_fd=parent)
        if (current.st_dev, current.st_ino) == (expected.st_dev, expected.st_ino):
            os.unlink(name, dir_fd=parent)


@contextmanager
def _listener(path, *, shared):
    _socket_location(path)
    with directory(path.parent) as parent, closing(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)) as sock:
        info = os.fstat(parent)
        if (info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != (0o710 if shared else 0o700)):
            raise QueryError("unsafe_socket_directory")
        try:
            # Keep startup, stale removal and shutdown exclusive in this dedicated directory.
            fcntl.flock(parent, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise QueryError("socket_in_use") from None

        target = f"/proc/self/fd/{parent}/{path.name}"
        if len(os.fsencode(target)) > 107:
            raise QueryError("invalid_socket_path")
        try:
            old = _socket_stat(path.name, os.geteuid(), dir_fd=parent)
        except FileNotFoundError:
            pass
        else:
            with closing(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)) as probe:
                probe.settimeout(0.5)
                try:
                    probe.connect(target)
                except OSError as exc:
                    if exc.errno != errno.ECONNREFUSED:
                        raise QueryError("socket_in_use") from None
                else:
                    raise QueryError("socket_in_use")
            _remove_socket(parent, path.name, old)

        # Restrictive from bind onward. Only the configured group can connect in shared mode.
        previous_umask = os.umask(0o177)
        try:
            sock.bind(target)
        finally:
            os.umask(previous_umask)
        bound = _socket_stat(path.name, os.geteuid(), dir_fd=parent)
        try:
            if shared:
                os.chown(path.name, -1, info.st_gid, dir_fd=parent, follow_symlinks=False)
                os.chmod(path.name, 0o660, dir_fd=parent)
            sock.listen(CLIENT_LIMIT)
            sock.setblocking(False)
            yield sock
        finally:
            _remove_socket(parent, path.name, bound)


async def _reply(archive, allowed, reader, writer):
    data = None
    try:
        async with asyncio.timeout(SESSION_SECONDS):
            try:
                uid = check_peer(writer.get_extra_info("socket"), allowed)
                try:
                    frame = await asyncio.wait_for(reader.readline(), REQUEST_SECONDS)
                except (ValueError, TimeoutError):
                    raise QueryError("invalid_request") from None
                if not frame:
                    return
                request = _decode(frame, REQUEST_LIMIT, "invalid_request")
                result, data = await asyncio.wrap_future(archive.submit(request, uid))
            except QueryError as exc:
                result = exc.response()
            except BrokenThreadPool:
                result = {"error": "service_unavailable"}
            frame = _encode(result)
            if len(frame) > RESPONSE_LIMIT:
                frame = _encode({"error": "response_limit"})
                if data is not None:
                    data.close()
                    data = None
            writer.write(frame)
            await writer.drain()
            if data is not None:
                while chunk := data.read(FILE_CHUNK):
                    writer.write(chunk)
                    await writer.drain()
    except (OSError, TimeoutError):
        pass
    finally:
        if data is not None:
            data.close()
        if writer.transport.get_write_buffer_size():
            writer.transport.abort()
        else:
            writer.close()


async def _serve(archive, sock, allowed):
    loop = asyncio.get_running_loop()
    stopped = asyncio.Event()
    loop.add_signal_handler(signal.SIGTERM, stopped.set)
    active = {}

    def accepted(reader, writer):
        if len(active) >= CLIENT_LIMIT:
            writer.close()
            return
        task = asyncio.create_task(_reply(archive, allowed, reader, writer))
        active[task] = writer
        task.add_done_callback(active.pop)

    server = await asyncio.start_unix_server(accepted, sock=sock, limit=REQUEST_LIMIT)
    try:
        await stopped.wait()
    finally:
        server.close()
        pending = tuple(active.items())
        for task, writer in pending:
            writer.transport.abort()
            task.cancel()
        await asyncio.gather(*(task for task, _ in pending), return_exceptions=True)
        await server.wait_closed()
        loop.remove_signal_handler(signal.SIGTERM)


def _output_file(stream, target, reply):
    size, sha = reply.get("transfer_bytes"), reply.get("sha256")
    if (type(size) is not int or not 0 <= size <= FILE_LIMIT
            or not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha)):
        raise QueryError("invalid_response")
    digest = hashlib.sha256()
    temporary = None
    try:
        path = reply.get("path")
        parent = target.parent.resolve(strict=True)
        if path is not None:
            if not isinstance(path, str) or len(Path(path).parents) < 4:
                raise QueryError("invalid_response")
            if parent.is_relative_to(Path(path).parents[3]):
                raise QueryError("output_error")
        with tempfile.NamedTemporaryFile(dir=parent, prefix=".archive-query-", delete=False) as output:
            temporary = Path(output.name)
            remaining = size
            while remaining:
                chunk = stream.read(min(FILE_CHUNK, remaining))
                if not chunk:
                    raise QueryError("invalid_response")
                output.write(chunk)
                digest.update(chunk)
                remaining -= len(chunk)
        if digest.hexdigest() != sha:
            raise QueryError("invalid_response")
        os.link(temporary, parent / target.name)
    except OSError as exc:
        if isinstance(exc, TimeoutError):
            raise QueryError("service_unavailable") from None
        raise QueryError("output_exists" if isinstance(exc, FileExistsError) else "output_error") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _call(path, uid, request, target):
    _socket_location(path)
    try:
        info = _socket_stat(path, uid)
        if stat.S_IMODE(info.st_mode) not in {0o600, 0o660}:
            raise QueryError("unauthorized_peer")
        with closing(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)) as sock:
            sock.settimeout(SESSION_SECONDS + 1)
            sock.connect(str(path))
            check_peer(sock, {uid})
            frame = _encode(request)
            if len(frame) > REQUEST_LIMIT:
                raise QueryError("invalid_request")
            sock.sendall(frame)
            with sock.makefile("rb") as stream:
                reply = _decode(stream.readline(RESPONSE_LIMIT + 1), RESPONSE_LIMIT, "invalid_response")
                if target is not None and reply.get("state") == "available" and "error" not in reply:
                    _output_file(stream, target, reply)
            return reply
    except PermissionError:
        raise QueryError("unauthorized_peer") from None
    except OSError:
        raise QueryError("service_unavailable") from None


def _selector(parser):
    parser.add_argument("--archive-id", help="full 32-character lowercase archive ID")
    parser.add_argument("--group", dest="qq_group_id")
    parser.add_argument("--message", dest="qq_message_id")


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True, help="absolute path to the query socket")
    parser.add_argument("--server-uid", help="expected server UID for clients (default: own effective UID)")
    commands = parser.add_subparsers(dest="op", required=True)
    serve = commands.add_parser("serve", help="listen on the query socket")
    serve.add_argument("--archive-root", type=Path, required=True, help="absolute path to the private archive")
    serve.add_argument("--allow-uid", action="append", default=[], help="additional approved peer UID, repeatable")
    search = commands.add_parser("search", help="search normalized literal text, latest first")
    search.add_argument("query", nargs="?")
    search.add_argument("--group", dest="qq_group_id")
    search.add_argument("--sender", dest="qq_sender_id")
    search.add_argument("--from")
    search.add_argument("--to")
    search.add_argument("--media-kind")
    search.add_argument("--limit", type=int)
    search.add_argument("--cursor")
    get = commands.add_parser("get", help="show one archived message")
    _selector(get)
    file = commands.add_parser("file", help="verify a retained original for the selected message")
    _selector(file)
    file.add_argument("--media-id", required=True)
    file.add_argument("--output", type=Path, help="fetch the verified bytes into a new private file")
    return parser


def main():
    args = vars(_parser().parse_args())
    path, server_uid, op = (args.pop(key) for key in ("socket", "server_uid", "op"))
    try:
        owner = os.geteuid()
        if op == "serve":
            root = args["archive_root"]
            if server_uid is not None:
                raise QueryError("invalid_request")
            _socket_location(path)
            if path.is_relative_to(root):
                raise QueryError("unsafe_socket_directory")
            allowed = {owner} | {id_value(uid, minimum=0, maximum=2**32 - 2) for uid in args["allow_uid"]}
            with Archive(root) as archive, _listener(path, shared=allowed != {owner}) as sock:
                asyncio.run(_serve(archive, sock, allowed))
            return 0

        uid = owner if server_uid is None else id_value(server_uid, minimum=0, maximum=2**32 - 2)
        target = args.pop("output", None)
        request = {"version": 1, "op": op, **{key: value for key, value in args.items() if value is not None}}
        if target is not None:
            request["fetch"] = True
        result = _call(path, uid, request, target)
        print(json.dumps(result, ensure_ascii=False))
        if "error" in result:
            return EXIT_CODES.get(result["error"], 2)
        if op == "file" and result.get("state") != "available":
            return 3
        return 0
    except KeyboardInterrupt:
        return 130
    except (OSError, BrokenThreadPool) as exc:
        code = "readonly_workers_unavailable" if isinstance(exc, BrokenThreadPool) else "service_unavailable"
        print(f"archive query: {code}", file=sys.stderr)
        return 5
    except QueryError as exc:
        print(f"archive query: {exc.code}", file=sys.stderr)
        return 6 if exc.code in {"output_exists", "output_error"} else EXIT_CODES.get(exc.code, 2)


if __name__ == "__main__":
    sys.exit(main())
