"""Bounded, read-only access to the local SQLite archive and retained originals."""
from __future__ import annotations

import base64
import ctypes
import errno
import fcntl
import hashlib
import hmac
import io
import json
import os
import re
import secrets
import sqlite3
import stat
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import qq_content
import qq_media
from archive_relations import CONFIRMED_TG
from storage import _normalize

CLIENT_LIMIT = 4
PAGE_LIMIT = 30
SCAN_LIMIT = 1024
SCAN_BATCH = 32
QUERY_SECONDS = 1.5
FILE_SECONDS = 5
FILE_LIMIT = 64 * 1024**2
FILE_CHUNK = 64 * 1024
SQL_VALUE_LIMIT = 16 * 1024**2
DETAIL_LIMIT = 128
BODY_LIMIT = 8192
PREVIEW_LIMIT = qq_content.ARCHIVE_PREVIEW_LIMIT
SENDER_LIMIT = 120
TEXT_LOOKAHEAD = 3 * 4096
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
UNITS_PER_MS = 10**15
DB_NAME = "archive.sqlite3"
SELECTORS = {"archive_id", "qq_group_id", "qq_message_id"}
FIELDS = {
    "search": {"query", "qq_group_id", "qq_sender_id", "from", "to", "media_kind", "limit", "cursor"},
    "get": SELECTORS,
    "file": SELECTORS | {"media_id", "fetch"},
}
KIND = re.compile(r"[a-z][a-z0-9_-]{0,31}")
CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")
URL_TAIL = r'[^\s<>"\x00]*'
QQ_LOCATOR = re.compile(r"""https?://multimedia\.nt\.qq\.com\.cn(?=[:/?#\s"'<>\]]|$)""" + URL_TAIL,
                        re.IGNORECASE)
MEDIA_LOCATOR = re.compile(r"https?://" + URL_TAIL, re.IGNORECASE)
CQ_MEDIA = re.compile(r"\[CQ:(?:image|file|attachment|video|record|voice|sticker|mface)(?:,[^\[\]]*)?\]",
                      re.IGNORECASE)
LEGACY_STATUS = re.compile(r"\n(?:tg 图片未发送 )?legacy_original_missing(?=\n|\Z)".encode())
ISO_TIME = re.compile(
    r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.([0-9]{1,18}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.ASCII,
)
MESSAGE_FIELDS = f"""
    m.id, m.archive_key, m.group_id, m.qq_message_id, m.sender_id, m.source_at,
    m.received_at, m.time_origin, m.is_backfill,
    substr(m.sender_label, 1, {SENDER_LIMIT + TEXT_LOOKAHEAD}) AS sender_label
"""
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


class QueryError(Exception):
    def __init__(self, code, *, path=False):
        super().__init__(code)
        self.code = code
        self.path = path

    def response(self):
        return {"error": self.code, "path": None} if self.path else {"error": self.code}


@contextmanager
def directory(path: Path):
    """Open through trusted directories, including owner-protected sticky parents."""
    if not path.is_absolute() or ".." in path.parts or path.anchor != "/":
        raise QueryError("unsafe_directory")
    fd = os.open("/", DIR_FLAGS)
    try:
        trusted = {0, os.geteuid(), os.fstat(fd).st_uid}
        for part in path.parts[1:]:
            child = os.open(part, DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
            info = os.fstat(fd)
            if (info.st_uid not in trusted
                    or (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX)):
                raise QueryError("unsafe_directory")
        yield fd
    finally:
        os.close(fd)


def private_read_worker():
    """Disallow filesystem writes from SQLite, including WAL sidecar creation."""
    if os.uname().machine not in {"x86_64", "aarch64", "riscv64"}:
        raise QueryError("readonly_workers_unavailable")
    libc = ctypes.CDLL(None, use_errno=True)
    create_ruleset, restrict_self = 444, 446
    abi = libc.syscall(create_ruleset, None, 0, 1)  # LANDLOCK_CREATE_RULESET_VERSION
    if abi < 1:
        raise QueryError("readonly_workers_unavailable")
    # ABI 1: WRITE_FILE, REMOVE_* and MAKE_*. ABI 2 adds REFER, ABI 3 adds TRUNCATE.
    mask = (1 << 1) | sum(1 << bit for bit in range(4, 13 + min(abi - 1, 2)))
    attr = ctypes.c_uint64(mask)
    fd = libc.syscall(create_ruleset, ctypes.byref(attr), ctypes.sizeof(attr), 0)
    if fd < 0:
        raise QueryError("readonly_workers_unavailable")
    try:
        if libc.prctl(38, 1, 0, 0, 0) or libc.syscall(restrict_self, fd, 0):  # PR_SET_NO_NEW_PRIVS
            raise QueryError("readonly_workers_unavailable")
    finally:
        os.close(fd)


def id_value(value, *, minimum=-(2**63), maximum=2**63 - 1, error="invalid_id"):
    if (not isinstance(value, str) or len(value) > 20
            or not re.fullmatch(r"0|-?[1-9][0-9]*", value)):
        raise QueryError(error)
    number = int(value)
    if not minimum <= number <= maximum:
        raise QueryError(error)
    return number


def time_value(value):
    if not isinstance(value, str) or len(value) > 45 or not (match := ISO_TIME.fullmatch(value)):
        raise QueryError("invalid_time")
    fraction, zone = match.groups()
    try:
        delta = datetime.fromisoformat(value[:19] + ("+00:00" if zone == "Z" else zone)) - EPOCH
        return (delta.days * 86400 + delta.seconds) * 10**18 + int((fraction or "").ljust(18, "0"))
    except (OverflowError, ValueError):
        raise QueryError("invalid_time") from None


def utc(value):
    try:
        return (EPOCH + timedelta(milliseconds=value)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    except OverflowError:
        return None


def visible_text(text, limit, *, has_media=False, redact=None):
    truncated = len(text) > limit
    if redact is not None:
        text = redact(text)
    locator = MEDIA_LOCATOR if has_media or "[图片]" in text or CQ_MEDIA.search(text) else QQ_LOCATOR
    # An input cut at the SQL limit might end partway through a locator.
    if truncated:
        tail = re.search(r"\[CQ:[^\[\]]*$", text, re.IGNORECASE)
        if tail:
            text = text[:tail.start()]
    clean = locator.sub("[图片]", CQ_MEDIA.sub("[媒体]", text))
    return clean[:limit] + ("…" if truncated else "")


def display_message(row, text_limit, redact):
    text = row["body"].decode("utf-8", errors="replace")
    has_media = row["has_media"] or CQ_MEDIA.search(text) is not None
    return {
        "archive_id": row["archive_key"],
        "qq_group_id": str(row["group_id"]),
        "qq_message_id": str(row["qq_message_id"]),
        "qq_sender_id": str(row["sender_id"]),
        "sender_label": visible_text(row["sender_label"], SENDER_LIMIT, has_media=has_media, redact=redact),
        "source_at": utc(row["source_at"]),
        "received_at": utc(row["received_at"]),
        "time_origin": row["time_origin"],
        "is_backfill": bool(row["is_backfill"]),
        "body": visible_text(text, text_limit, has_media=has_media, redact=redact),
        "body_truncated": len(text) > text_limit,
    }


def media_metadata(row, redact=None):
    name = qq_media.checked_name(row)
    return {
        "media_id": str(row["id"]),
        "ordinal": row["ordinal"],
        "kind": row["kind"] if KIND.fullmatch(row["kind"]) else "unknown",
        "source_kind": row["source_kind"] if row["source_kind"] and KIND.fullmatch(row["source_kind"]) else None,
        "state": row["state"],
        "reason": row["reason"] if row["reason"] and CODE.fullmatch(row["reason"]) else None,
        "original_name": name if not (name and redact is not None and redact.hides_name(name)) else None,
        "bytes": row["bytes"],
        "mime": visible_mime(row["mime"]),
        "declared_bytes": row["declared_bytes"] if type(row["declared_bytes"]) is int else None,
        "declared_mime": visible_mime(row["declared_mime"]),
        "mirror_reason": row["mirror_reason"] if row["mirror_reason"] and CODE.fullmatch(row["mirror_reason"]) else None,
    }


def visible_mime(value):
    return value if value and re.fullmatch(r"[a-z0-9.+-]+/[a-z0-9.+-]+", value) else None


MEDIA_FIELDS = """
    id, ordinal, substr(kind, 1, 33) AS kind, state, substr(reason, 1, 65) AS reason,
    substr(original_name, 1, 161) AS original_name, bytes, substr(mime, 1, 101) AS mime
"""


def media_fields(db):
    names = f"{MEDIA_FIELDS}, {qq_media.name_checked_field(db)} AS name_checked"
    if db.execute("PRAGMA user_version").fetchone()[0] >= 3:
        return names + """, substr(source_kind, 1, 33) AS source_kind, declared_bytes,
            substr(declared_mime, 1, 101) AS declared_mime, substr(mirror_reason, 1, 65) AS mirror_reason"""
    return names + ", NULL AS source_kind, NULL AS declared_bytes, NULL AS declared_mime, NULL AS mirror_reason"


def text_fields(limit):
    # BLOB slicing preserves text after an embedded NUL. Keep enough lookahead
    # to recognize a URL prefix that crosses the display limit.
    return f"""
        substr(CAST(m.body AS BLOB), 1, {4 * (limit + TEXT_LOOKAHEAD)}) AS body,
        (EXISTS (SELECT 1 FROM media WHERE message_id = m.id)
            OR instr(m.body, '[图片]') > 0) AS has_media
    """


class Archive:
    def __init__(self, root: Path):
        self.root = root
        self.cursor_key = secrets.token_bytes(32)
        self.slots = threading.BoundedSemaphore(CLIENT_LIMIT)
        self.pool = None

    def __enter__(self):
        self.pool = ThreadPoolExecutor(max_workers=CLIENT_LIMIT, initializer=private_read_worker)
        try:
            self.pool.submit(self._probe).result()
        except BaseException:
            self.pool.shutdown()
            raise
        return self

    def __exit__(self, *exc):
        self.pool.shutdown(cancel_futures=True)

    def submit(self, request, uid):
        if not self.slots.acquire(blocking=False):
            raise QueryError("service_unavailable", path=request.get("op") == "file")
        try:
            task = self.pool.submit(self._run, request, uid)
        except BaseException:
            self.slots.release()
            raise
        task.add_done_callback(lambda _: self.slots.release())
        return task

    def _probe(self):
        try:
            with self._connect(time.monotonic() + QUERY_SECONDS) as db:
                if db.execute("PRAGMA user_version").fetchone()[0] not in (1, 2, 3):
                    raise QueryError("unsupported_archive")
                db.execute("SELECT archive_key FROM messages LIMIT 1").fetchone()
        except OSError:
            raise QueryError("archive_unavailable") from None
        except sqlite3.Error as exc:
            raise self._db_error(exc) from None

    @contextmanager
    def _connect(self, deadline):
        with ExitStack() as stack:
            root = stack.enter_context(directory(self.root))
            info = os.fstat(root)
            if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise QueryError("unsafe_archive")
            state = os.open("state", DIR_FLAGS, dir_fd=root)
            stack.callback(os.close, state)
            info = os.fstat(state)
            if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                raise QueryError("unsafe_archive")

            def state_file(name, *, optional=False):
                try:
                    info = os.stat(name, dir_fd=state, follow_symlinks=False)
                except FileNotFoundError:
                    if optional:
                        return None
                    raise
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
                    raise QueryError("unsafe_archive")
                return info

            state_file(DB_NAME)
            state_file(DB_NAME + "-shm", optional=True)
            wal = state_file(DB_NAME + "-wal", optional=True)
            uri = (Path("/proc/self/fd") / str(state) / DB_NAME).as_uri() + "?mode=ro"
            immutable = False
            if wal is None or not wal.st_size:
                lock_info = state_file("writer.lock")
                lock = os.open("writer.lock", FILE_FLAGS, dir_fd=state)
                stack.callback(os.close, lock)
                opened = os.fstat(lock)
                if (opened.st_dev, opened.st_ino) != (lock_info.st_dev, lock_info.st_ino):
                    raise QueryError("unsafe_archive")
                try:
                    fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass  # Live writer. SQLite can use only sidecars that already exist.
                else:
                    wal = state_file(DB_NAME + "-wal", optional=True)
                    immutable = wal is None or not wal.st_size
            if state_file(DB_NAME + "-journal", optional=True) is not None:
                raise QueryError("sqlite_recovery_required")
            if immutable:
                # The writer lock is held and there is no uncheckpointed WAL or rollback journal.
                uri += "&immutable=1"
            db = stack.enter_context(closing(sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)))
            db.row_factory = sqlite3.Row
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, SQL_VALUE_LIMIT)
            db.set_progress_handler(lambda: time.monotonic() >= deadline, 128)
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("BEGIN")
            yield db

    @staticmethod
    def _db_error(exc, *, path=False):
        code = getattr(exc, "sqlite_errorcode", 0)
        if code == sqlite3.SQLITE_INTERRUPT:
            return QueryError("query_timeout", path=path)
        if (code & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_READONLY):
            return QueryError("archive_busy", path=path)
        return QueryError("archive_unavailable", path=path)

    def _run(self, request, uid):
        op = request.get("op")
        if (type(request.get("version")) is not int or request["version"] != 1 or not isinstance(op, str)
                or op not in FIELDS or request.keys() - FIELDS[op] - {"version", "op"}):
            raise QueryError("invalid_request", path=op == "file")
        deadline = time.monotonic() + QUERY_SECONDS
        try:
            with self._connect(deadline) as db:
                if op == "search":
                    return self._search(db, request, deadline), None
                try:
                    message = self._select_message(db, request, details=op == "get")
                except QueryError as exc:
                    if exc.code == "not_found" and op == "get" and self._has_relations(db):
                        if related := self._select_related(db, request):
                            return {"message": related}, None
                    raise
                if op == "get":
                    return {"message": self._get(db, message)}, None
                media_id = id_value(request.get("media_id"), minimum=1)
                fetch = request.get("fetch", False)
                if type(fetch) is not bool:
                    raise QueryError("invalid_request")
                media = self._media_row(db, media_id, message["id"])
                if media is None:
                    raise QueryError("not_found")
                redact = qq_content.saved_media_redactor(db, message["id"]) if qq_media.checked_name(media) else None
            result, data = self._file(media, fetch, uid, redact)
            if result["state"] != "available":
                return result, None
            # The hash runs outside the read transaction. Detect a concurrent
            # removal/change of the association without holding a WAL snapshot.
            with ExitStack() as pending:
                if data is not None:
                    pending.callback(data.close)
                with self._connect(time.monotonic() + QUERY_SECONDS) as db:
                    if media != self._media_row(db, media_id, message["id"]):
                        return {**media_metadata(media, redact), "state": "unavailable", "reason": "original_changed",
                                "path": None, "transfer_bytes": None}, None
                pending.pop_all()
                return result, data
        except QueryError as exc:
            raise QueryError(exc.code, path=op == "file") from None
        except sqlite3.Error as exc:
            raise self._db_error(exc, path=op == "file") from None
        except OSError:
            raise QueryError("archive_unavailable", path=op == "file") from None

    def _cursor(self, position, filters):
        key = struct.pack("!qq", *position)
        signature = hmac.digest(self.cursor_key, key + filters, "sha256")
        return base64.urlsafe_b64encode(key + signature).decode("ascii")

    def _position(self, cursor, filters):
        if not isinstance(cursor, str) or not re.fullmatch(r"[A-Za-z0-9_-]{64}", cursor):
            raise QueryError("invalid_cursor")
        key, _ = struct.unpack("!16s32s", base64.urlsafe_b64decode(cursor))
        position = struct.unpack("!qq", key)
        if not hmac.compare_digest(self._cursor(position, filters), cursor):
            raise QueryError("invalid_cursor")
        return position

    @staticmethod
    def _fts_available(db):
        # An archive can have a stale FTS table after a writer ran without trigram.
        triggers = db.execute("""
            SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND name IN
                ('messages_fts_insert', 'messages_fts_update', 'messages_fts_delete')
        """).fetchone()[0]
        if triggers != 3:
            return False
        try:
            db.execute("SELECT rowid FROM messages_fts WHERE rowid = 0 AND messages_fts MATCH 'probe'").fetchone()
        except sqlite3.OperationalError as exc:
            if "no such tokenizer" in str(exc) or "no such module" in str(exc):
                return False
            raise
        return True

    def _search(self, db, request, deadline):
        text = request.get("query", "")
        kind = request.get("media_kind")
        limit = request.get("limit", 20)
        if not isinstance(text, str) or len(text) > 256 or re.search(r"[\ud800-\udfff]", text):
            raise QueryError("invalid_query")
        term = _normalize(text).strip()
        if len(term) > 256 or (kind is not None and (not isinstance(kind, str) or not KIND.fullmatch(kind))):
            raise QueryError("invalid_query")
        if type(limit) is not int or not 1 <= limit <= PAGE_LIMIT:
            raise QueryError("invalid_limit")
        group = id_value(request["qq_group_id"], minimum=1) if "qq_group_id" in request else None
        sender = id_value(request["qq_sender_id"], minimum=0) if "qq_sender_id" in request else None
        after = time_value(request["from"]) if "from" in request else None
        before = time_value(request["to"]) if "to" in request else None
        if after is not None and before is not None and after > before:
            raise QueryError("invalid_time_range")
        # At millisecond resolution both comparisons use the ceiling of the requested bound.
        start, stop = [None if bound is None else -(-bound // UNITS_PER_MS) for bound in (after, before)]
        filters = json.dumps([term, group, sender, start, stop, kind], ensure_ascii=False).encode()
        position = self._position(request["cursor"], filters) if "cursor" in request else None

        bounds, args = [], []
        index = "messages_time"
        if group is not None:
            index = "messages_group_time"
            bounds.append("group_id = ?")
            args.append(group)
        elif sender is not None:
            index = "messages_sender_time"
            bounds.append("sender_id = ?")
            args.append(sender)
        if start is not None:
            bounds.append("source_at >= ?")
            args.append(start)
        if stop is not None:
            bounds.append("source_at < ?")
            args.append(stop)

        match, match_args = ["m.id = ?"], []
        if group is not None and sender is not None:
            match.append("m.sender_id = ?")
            match_args.append(sender)
        if kind is not None:
            match.append("EXISTS (SELECT 1 FROM media WHERE kind = ? AND message_id = m.id)")
            match_args.append(kind)
        search_forwards = bool(term) and self._has_relations(db)
        if term:
            if len(term) >= 3 and "\x00" not in term and self._fts_available(db):
                # Probe the index for each bounded candidate. A global MATCH and
                # sort can scan postings beyond the page before yielding any row.
                match.append("""CASE WHEN EXISTS (
                    SELECT 1 FROM messages_fts WHERE rowid = m.id AND messages_fts MATCH ?
                ) OR instr(m.search_text, char(0)) > 0 THEN instr(m.search_text, ?) > 0 ELSE 0 END""")
                match_args.append('"' + term.replace('"', '""') + '"')
            else:
                match.append("instr(m.search_text, ?) > 0")
            match_args.append(term)
            if search_forwards and len(term.splitlines()) > 1:
                # Older parent indexes flattened line breaks in forward summaries.
                match[-1] = "(" + match[-1] + """ OR EXISTS (
                    SELECT 1 FROM qq_forwards AS f JOIN qq_forward_nodes AS n ON n.forward_id = f.id
                    WHERE f.message_id = m.id AND instr(n.search_text, ?) > 0
                ))"""
                match_args.append(term)
        row_sql = (f"SELECT {MESSAGE_FIELDS}, {text_fields(PREVIEW_LIMIT)} FROM messages AS m WHERE "
                   + " AND ".join(match))
        return self._scan(db, bounds, args, index, row_sql, match_args, position, filters, limit, deadline,
                          term, search_forwards)

    def _scan(self, db, bounds, args, index, row_sql, match_args, position, filters, limit, deadline,
              term, search_forwards):
        results, scanned = [], 0
        while True:
            size = min(SCAN_BATCH, SCAN_LIMIT - scanned)
            try:
                if time.monotonic() >= deadline:
                    raise QueryError("query_timeout")
                keys = self._keys(db, index, bounds, args, position, size + 1)
                for key in keys[:size]:
                    if time.monotonic() >= deadline:
                        raise QueryError("query_timeout")
                    row = db.execute(row_sql, (key["id"], *match_args)).fetchone()
                    if row is not None:
                        redact = qq_content.saved_media_redactor(db, row["id"])
                        snippet = self._forward_snippet(db, row["id"], term, redact) if search_forwards else None
                        matches = True
                        if term and snippet is None and redact is not None:
                            text, = db.execute("SELECT search_text FROM messages WHERE id = ?", (row["id"],)).fetchone()
                            matches = term in redact(text)
                        if matches:
                            result = display_message(row, PREVIEW_LIMIT, redact)
                            if snippet is not None:
                                result["snippet"] = snippet
                            results.append(result)
                    position = tuple(key)
                    scanned += 1
                    if len(results) == limit:
                        more = tuple(keys[-1]) != position
                        return self._page(results, scanned, position, filters, more=more)
            except (sqlite3.OperationalError, QueryError) as exc:
                if scanned and (isinstance(exc, QueryError) or exc.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT):
                    return self._page(results, scanned, position, filters, more=True, partial="time_limit")
                raise
            if len(keys) <= size:
                return self._page(results, scanned, position, filters, more=False)
            if scanned == SCAN_LIMIT:
                return self._page(results, scanned, position, filters, more=True, partial="scan_limit")

    @staticmethod
    def _keys(db, index, bounds, args, position, limit):
        def read(extra_bounds, extra_args, count):
            clauses = bounds + extra_bounds
            where = " WHERE " + " AND ".join(clauses) if clauses else ""
            return db.execute(f"""
                SELECT source_at, id FROM messages INDEXED BY {index}
                {where} ORDER BY source_at DESC, id DESC LIMIT ?
            """, (*args, *extra_args, count)).fetchall()

        if position is None:
            return read([], (), limit)
        # Two index seeks implement (source_at, id) < cursor. A row-value
        # predicate alone can reread a large run of equal timestamps.
        tied = read(["source_at = ?", "id < ?"], position, limit)
        if len(tied) == limit:
            return tied
        return tied + read(["source_at < ?"], position[:1], limit - len(tied))

    def _page(self, results, scanned, position, filters, *, more, partial=None):
        return {
            "results": results,
            "scanned": scanned,
            "next_cursor": self._cursor(position, filters) if more else None,
            "partial": partial is not None,
            "partial_reason": partial,
        }

    @staticmethod
    def _select_message(db, request, *, details):
        if "archive_id" in request:
            key = request["archive_id"]
            if (request.keys() & SELECTORS != {"archive_id"} or not isinstance(key, str)
                    or not re.fullmatch(r"[0-9a-f]{32}", key)):
                raise QueryError("invalid_selector")
            where, values = "m.archive_key = ?", (key,)
        else:
            group = id_value(request.get("qq_group_id"), minimum=1, error="invalid_selector")
            message = id_value(request.get("qq_message_id"), error="invalid_selector")
            where, values = "m.group_id = ? AND m.qq_message_id = ?", (group, message)
        fields = (
            f"{MESSAGE_FIELDS}, {text_fields(BODY_LIMIT)}, m.route_id"
            if details else "m.id"
        )
        row = db.execute(f"SELECT {fields} FROM messages AS m WHERE {where}", values).fetchone()
        if row is None:
            raise QueryError("not_found")
        return row

    def _get(self, db, row):
        redact = qq_content.saved_media_redactor(db, row["id"])
        message = display_message(row, BODY_LIMIT, redact)
        media = db.execute(f"""
            SELECT {media_fields(db)} FROM media WHERE message_id = ? ORDER BY ordinal LIMIT ?
        """, (row["id"], DETAIL_LIMIT + 1)).fetchall()
        message["media"] = [media_metadata(item, redact) for item in media[:DETAIL_LIMIT]]
        message["media_truncated"] = len(media) > DETAIL_LIMIT
        message["legacy_original_missing"] = self._legacy_original_missing(db, row)
        message.update(self._telegram(db, row))
        if self._has_relations(db):
            message.update(self._message_relations(db, row, redact))
        return message

    @staticmethod
    def _has_relations(db):
        return db.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'qq_replies'").fetchone() is not None

    @staticmethod
    def _forward_snippet(db, message_id, term, redact):
        rows = db.execute("""
            SELECT n.search_text, EXISTS (SELECT 1 FROM qq_forward_media WHERE node_id = n.id) AS has_media
            FROM qq_forwards AS f JOIN qq_forward_nodes AS n ON n.forward_id = f.id
            WHERE f.message_id = ? AND instr(n.search_text, ?) > 0 ORDER BY f.ordinal, n.id LIMIT 64
        """, (message_id, term))
        for row in rows:
            text = row["search_text"]
            text = visible_text(text, len(text), has_media=bool(row["has_media"]), redact=redact)
            if (start := text.find(term)) >= 0:
                return text[max(start - 24, 0):][:PREVIEW_LIMIT]
        return None

    def _message_relations(self, db, message, redact):
        quote = db.execute("""
            SELECT q.target_qq_id, q.preview, q.reason, original.archive_key
            FROM qq_replies AS q LEFT JOIN messages AS original
                ON original.group_id = ? AND original.qq_message_id = q.target_qq_id
            WHERE q.message_id = ?
        """, (message["group_id"], message["id"])).fetchone()
        reply = None
        if quote is not None:
            key, qq_id = quote["archive_key"], quote["target_qq_id"]
            state = "unsupported" if quote["reason"] else "original_missing" if key is None else "archived"
            reply = {"archive_id": key, "qq_message_id": None if qq_id is None else str(qq_id),
                     "state": state, "reason": quote["reason"],
                     "preview": redact(quote["preview"]) if redact is not None else quote["preview"]}
        recall = db.execute("""
            SELECT * FROM qq_recalls WHERE group_id = ? AND qq_message_id = ?
        """, (message["group_id"], message["qq_message_id"])).fetchone()
        forwards, nodes_left = [], 64
        for row in db.execute("SELECT * FROM qq_forwards WHERE message_id = ? ORDER BY ordinal LIMIT ?",
                              (message["id"], qq_content.MAX_FORWARDS)):
            forward = self._forward(db, row, redact, limit=nodes_left)
            forwards.append(forward)
            nodes_left -= len(forward["nodes"])
        reverse = db.execute("""
            SELECT archive_key FROM qq_reverse_replies WHERE target_archive_key = ? ORDER BY job_id LIMIT ?
        """, (message["archive_key"], DETAIL_LIMIT + 1)).fetchall()
        return {
            "reply": reply,
            "recall": self._recall(db, recall, message["archive_key"]) if recall is not None else None,
            "forwards": forwards,
            "reverse_reply_archive_ids": [row["archive_key"] for row in reverse[:DETAIL_LIMIT]],
            "reverse_replies_truncated": len(reverse) > DETAIL_LIMIT,
        }

    def _select_related(self, db, request):
        if "archive_id" in request:
            selector, key = "archive_key = ?", (request["archive_id"],)
        else:
            selector, key = "group_id = ? AND qq_message_id = ?", (
                id_value(request["qq_group_id"], minimum=1), id_value(request["qq_message_id"]),
            )
        recall = db.execute(f"SELECT * FROM qq_recalls WHERE {selector}", key).fetchone()
        if recall is not None:
            original = db.execute("SELECT archive_key FROM messages WHERE group_id = ? AND qq_message_id = ?",
                                  (recall["group_id"], recall["qq_message_id"])).fetchone()
            original_id = original["archive_key"] if original is not None else None
            return {"kind": "recall", "archive_id": recall["archive_key"], "body": None,
                    "qq_group_id": str(recall["group_id"]), "qq_message_id": str(recall["qq_message_id"]),
                    "original_archive_id": original_id, "recall": self._recall(db, recall, original_id)}
        if "archive_id" in request:
            key = request["archive_id"]
            forward = db.execute("SELECT * FROM qq_forwards WHERE archive_key = ?", (key,)).fetchone()
            if forward is not None:
                message = db.execute("SELECT archive_key FROM messages WHERE id = ?", (forward["message_id"],)).fetchone()
                redact = qq_content.saved_media_redactor(db, forward["message_id"])
                return {"kind": "forward", "message_archive_id": message["archive_key"],
                        **self._forward(db, forward, redact)}
            node = db.execute("""
                SELECT n.*, p.archive_key AS parent_key, f.archive_key AS forward_key,
                       m.archive_key AS message_key, m.id AS message_id
                FROM qq_forward_nodes AS n LEFT JOIN qq_forward_nodes AS p ON p.id = n.parent_id
                JOIN qq_forwards AS f ON f.id = n.forward_id JOIN messages AS m ON m.id = f.message_id
                WHERE n.archive_key = ?
            """, (key,)).fetchone()
            if node is not None:
                redact = qq_content.saved_media_redactor(db, node["message_id"])
                return {"kind": "forward_node", "forward_archive_id": node["forward_key"],
                        "message_archive_id": node["message_key"], **self._forward_node(db, node, redact)}
        return self._reverse_reply(db, request)

    @staticmethod
    def _recall(db, recall, original_id):
        notices = db.execute("""
            SELECT * FROM qq_recall_notices WHERE recall_id = ? ORDER BY id LIMIT ?
        """, (recall["id"], DETAIL_LIMIT + 1)).fetchall()
        reason, annotation = recall["annotation_reason"], None
        state = "waiting" if reason is None else "unavailable"
        if recall["annotation_job"] is not None:
            job = db.execute("""
                SELECT o.state, o.last_error, EXISTS (
                    SELECT 1 FROM tg_egress_events AS e WHERE e.outbox_id = o.id AND e.action = 'unknown'
                ) AS unknown FROM outbox AS o WHERE o.id = ?
            """, (recall["annotation_job"],)).fetchone()
            state, reason = "unknown", "annotation_unverified"
            if job is not None:
                reason = job["last_error"]
                if job["state"] == "done":
                    annotation = db.execute("SELECT mm.* " + CONFIRMED_TG + " AND o.id = ? AND mm.relation = 'recall'",
                                            (recall["annotation_job"],)).fetchone()
                    state, reason = ("confirmed", None) if annotation is not None else ("unknown", "annotation_unverified")
                elif job["state"] == "dead":
                    state = "unknown" if job["unknown"] else "unavailable"
                else:
                    state = "queued"
        return {
            "archive_id": recall["archive_key"], "original_archive_id": original_id,
            "original_state": "missing" if original_id is None else "archived", "notice_count": recall["notice_count"],
            "first_seen_at": utc(recall["first_seen"]), "last_seen_at": utc(recall["last_seen"]),
            "annotation_state": state,
            "annotation_reason": "tg_timeout" if reason == "TimeoutError" else
            reason if reason and CODE.fullmatch(reason) else None,
            "telegram_annotation": Archive._telegram_item(annotation) if annotation is not None else None,
            "notices": [{
                "reason": item["reason"],
                "source_at": utc(item["source_at"]) if item["source_at"] is not None else None,
                "first_seen_at": utc(item["first_seen"]), "last_seen_at": utc(item["last_seen"]), "count": item["count"],
                "qq_sender_id": str(item["sender_id"]) if item["sender_id"] is not None else None,
                "qq_operator_id": str(item["operator_id"]) if item["operator_id"] is not None else None,
            } for item in notices[:DETAIL_LIMIT]],
            "notices_truncated": len(notices) > DETAIL_LIMIT,
        }

    def _forward(self, db, forward, redact, *, limit=64):
        nodes = db.execute("""
            SELECT n.*, p.archive_key AS parent_key FROM qq_forward_nodes AS n
            LEFT JOIN qq_forward_nodes AS p ON p.id = n.parent_id WHERE n.forward_id = ? ORDER BY n.id LIMIT ?
        """, (forward["id"], limit + 1)).fetchall()
        verified_by = forward["verified_by"] if "verified_by" in forward.keys() else None
        return {"archive_id": forward["archive_key"], "ordinal": forward["ordinal"], "state": forward["state"],
                "reason": forward["reason"], "capability": forward["capability"], "attempts": forward["attempts"],
                "verified_by": verified_by if verified_by in ("response", "request") else None,
                "nodes": [self._forward_node(db, node, redact) for node in nodes[:limit]],
                "nodes_truncated": len(nodes) > limit}

    @staticmethod
    def _forward_node(db, node, redact):
        media = db.execute("SELECT media_id FROM qq_forward_media WHERE node_id = ? ORDER BY media_id LIMIT ?",
                           (node["id"], qq_content.MAX_FORWARD_MEDIA)).fetchall()
        raw_sender = node["sender_label"] if "sender_label" in node.keys() else None
        sender_label = None
        if isinstance(raw_sender, str):
            redacted = qq_content.redact_locators(raw_sender[:SENDER_LIMIT + TEXT_LOOKAHEAD], redact).strip()
            if redacted:
                cleaned = visible_text(redacted, SENDER_LIMIT, has_media=bool(media), redact=redact).strip()
                sender_label = cleaned or None
        raw_sender_id = node["sender_id"] if "sender_id" in node.keys() else None
        sender_id = str(raw_sender_id) if type(raw_sender_id) is int and raw_sender_id > 0 else None
        return {"archive_id": node["archive_key"], "parent_archive_id": node["parent_key"],
                "sender_label": sender_label, "sender_id": sender_id,
                "body": visible_text(node["body"], qq_content.MAX_NODE_TEXT, has_media=bool(media), redact=redact),
                "reason": node["reason"],
                "media_ids": [str(row["media_id"]) for row in media]}

    @staticmethod
    def _reverse_reply(db, request):
        if db.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'qq_reverse_jobs'").fetchone() is None:
            return None
        if "archive_id" in request:
            selector, key = "r.archive_key = ?", (request["archive_id"],)
        else:
            selector, key = "j.group_id = ? AND j.qq_message_id = ? AND j.state = 'confirmed'", (
                id_value(request["qq_group_id"], minimum=1), id_value(request["qq_message_id"]),
            )
        row = db.execute(f"""
            SELECT r.archive_key, r.resolution, r.preview, r.target_archive_key, r.target_qq_id,
                   j.body, j.state, j.reason, j.group_id, j.qq_message_id, j.tg_chat_id, j.tg_topic_id, j.tg_message_id
            FROM qq_reverse_replies AS r JOIN qq_reverse_jobs AS j ON j.id = r.job_id WHERE {selector}
        """, key).fetchone()
        if row is None:
            return None
        return {
            "kind": "reverse_reply", "archive_id": row["archive_key"], "state": row["state"], "reason": row["reason"],
            "body": visible_text(row["body"], BODY_LIMIT, has_media=True),
            "qq_group_id": str(row["group_id"]),
            "qq_message_id": str(row["qq_message_id"]) if row["qq_message_id"] is not None else None,
            "reply": {"archive_id": row["target_archive_key"], "resolution": row["resolution"],
                      "preview": row["preview"],
                      "qq_message_id": str(row["target_qq_id"]) if row["target_qq_id"] is not None else None},
            "tg_chat_id": str(row["tg_chat_id"]), "tg_topic_id": str(row["tg_topic_id"]) if row["tg_topic_id"] else None,
            "tg_message_id": str(row["tg_message_id"]),
        }

    @staticmethod
    def _legacy_original_missing(db, row):
        if db.execute("""
            SELECT 1 FROM outbox WHERE message_id = ? AND kind = 'send_media'
                AND state = 'dead' AND last_error = 'legacy_original_missing' LIMIT 1
        """, (row["id"],)).fetchone() is not None:
            return True

        # Writer statuses follow the archive ID at the end of the original
        # search fields. Keep the SQL value limit and inspect only one message.
        delimiter = f"\n{row['group_id']}\n{row['archive_key']}".encode()
        saved = db.execute("""
            SELECT substr(CAST(search_text AS BLOB), instr(CAST(search_text AS BLOB), ?))
            FROM messages WHERE id = ? AND instr(search_text, 'legacy_original_missing') > 0
        """, (delimiter, row["id"])).fetchone()
        if saved is None:
            return False
        status = saved[0]
        start = status.rfind(delimiter)
        return (start >= 0 and status.startswith(b"\n", start + len(delimiter))
                and LEGACY_STATUS.search(status, start + len(delimiter)) is not None)

    @staticmethod
    def _media_row(db, media_id, message_id):
        return db.execute(f"""
            SELECT {media_fields(db)}, substr(CAST(relative_path AS BLOB), 1, 81) AS relative_path,
                   substr(CAST(sha256 AS BLOB), 1, 65) AS sha256
            FROM media WHERE id = ? AND message_id = ?
        """, (media_id, message_id)).fetchone()

    @staticmethod
    def _telegram(db, message):
        version = db.execute("PRAGMA user_version").fetchone()[0]
        route = "o.route_id" if version >= 2 else "?"
        params = () if version >= 2 else (message["route_id"],)
        rows = db.execute(f"""
            SELECT mm.tg_chat_id, mm.tg_message_id, mm.tg_topic_id, mm.relation
            FROM msg_map AS mm
            JOIN outbox AS o ON o.id = mm.outbox_id AND o.state = 'done' AND o.last_error IS NULL
            JOIN routes AS r ON r.id = {route} AND r.group_id = mm.group_id AND r.tg_chat_id = mm.tg_chat_id
            WHERE mm.group_id = ? AND mm.qq_message_id = ? AND o.message_id = ?
                AND (? IS NULL OR r.id = ?)
                AND mm.relation IN ('anchor', 'part', 'media', 'recall')
                AND (o.kind = 'send_' || mm.relation OR (mm.relation = 'media' AND o.kind = 'send_anchor'))
                AND coalesce(mm.tg_topic_id, 0) = CASE WHEN json_valid(r.topic_map) THEN
                    CASE WHEN ? THEN coalesce(json_extract(r.topic_map, '$.history'),
                                              json_extract(r.topic_map, '$.live'), 0)
                         ELSE coalesce(json_extract(r.topic_map, '$.live'), 0) END
                END
            ORDER BY mm.relation, mm.rowid DESC LIMIT ?
        """, (*params, message["group_id"], message["qq_message_id"], message["id"],
              message["route_id"], message["route_id"],
              message["is_backfill"], DETAIL_LIMIT + 1)).fetchall()
        mappings = [Archive._telegram_item(row) for row in rows[:DETAIL_LIMIT]]
        return {
            "telegram_anchor": next((item for item in mappings if item["relation"] == "anchor"), None),
            "telegram_mappings": mappings,
            "telegram_mappings_truncated": len(rows) > DETAIL_LIMIT,
        }

    @staticmethod
    def _telegram_item(row):
        return {
            "tg_chat_id": str(row["tg_chat_id"]), "tg_message_id": str(row["tg_message_id"]),
            "tg_topic_id": None if row["tg_topic_id"] is None else str(row["tg_topic_id"]), "relation": row["relation"],
        }

    @contextmanager
    def _open_object(self, relative):
        with ExitStack() as stack:
            fd = stack.enter_context(directory(self.root))
            root = os.fstat(fd)
            if root.st_uid != os.geteuid() or root.st_mode & 0o077:
                raise QueryError("unsafe_archive")
            for part in relative.parts[:-1]:
                fd = os.open(part, DIR_FLAGS, dir_fd=fd)
                stack.callback(os.close, fd)
                info = os.fstat(fd)
                if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                    raise QueryError("invalid_object_path")
            obj = os.open(relative.name, FILE_FLAGS, dir_fd=fd)
            stack.callback(os.close, obj)
            yield obj

    def _file(self, row, fetch, uid, redact):
        result = {**media_metadata(row, redact), "path": None, "transfer_bytes": None}
        if row["state"] != "stored":
            return result, None
        digest_bytes, size = row["sha256"], row["bytes"]
        if not isinstance(digest_bytes, bytes) or not re.fullmatch(rb"[0-9a-f]{64}", digest_bytes):
            return {**result, "state": "unavailable", "reason": "invalid_object_path"}, None
        digest = digest_bytes.decode("ascii")
        relative = Path("media", "sha256", digest[:2], digest)
        if row["relative_path"] != os.fsencode(relative):
            return {**result, "state": "unavailable", "reason": "invalid_object_path"}, None
        try:
            data = self._verify(relative, digest, size, fetch)
        except OSError as exc:
            reason = "invalid_object_path" if exc.errno in (errno.ELOOP, errno.ENOTDIR) else "original_missing"
            return {**result, "state": "unavailable", "reason": reason}, None
        except QueryError as exc:
            return {**result, "state": "unavailable", "reason": exc.code}, None
        return {
            **result, "state": "available", "reason": None, "sha256": digest,
            "path": str(self.root / relative) if uid == os.geteuid() else None,
            "transfer_bytes": size if fetch else None,
        }, data

    def _verify(self, relative, digest, size, fetch):
        if type(size) is not int or size < 0:
            raise QueryError("original_corrupt")
        if size > FILE_LIMIT:
            raise QueryError("file_limit")
        end = time.monotonic() + FILE_SECONDS
        sha = hashlib.sha256()
        with ExitStack() as pending, self._open_object(relative) as fd:
            data = io.BytesIO() if fetch else None
            if data is not None:
                pending.callback(data.close)
            before = os.fstat(fd)
            if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                    or before.st_nlink != 1 or before.st_size != size):
                raise QueryError("original_corrupt")
            remaining = size
            while remaining:
                if time.monotonic() >= end:
                    raise QueryError("file_timeout")
                chunk = os.read(fd, min(FILE_CHUNK, remaining))
                if not chunk:
                    raise QueryError("original_changed")
                remaining -= len(chunk)
                sha.update(chunk)
                if data is not None:
                    data.write(chunk)
            # Check the name again as well as the descriptor. The writer publishes
            # via rename, so the descriptor alone could refer to an unlinked inode.
            with self._open_object(relative) as current:
                if self._file_stamp(before) != self._file_stamp(os.fstat(current)):
                    raise QueryError("original_changed")
            if time.monotonic() >= end:
                raise QueryError("file_timeout")
            if sha.hexdigest() != digest:
                raise QueryError("original_corrupt")
            if data is not None:
                data.seek(0)
                pending.pop_all()
            return data

    @staticmethod
    def _file_stamp(info):
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink
