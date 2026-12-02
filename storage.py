"""SQLite archive and outbox. Timestamps are UTC Unix milliseconds."""

from __future__ import annotations

import fcntl
import json
import logging
import os
import sqlite3
import stat
import time
import unicodedata
import uuid
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

import qq_media
import qq_media
from archive_relations import ArchiveRelations
from tg_egress import RELATIONS, SEND_KINDS, TelegramEgress, media_ids, valid_int

LOG = logging.getLogger("storage")

MEDIA_DEFAULTS = {
    "max_store_bytes": 20 * 1024**2,
    "max_store_video_bytes": 50 * 1024**2,
    "keep_originals": True,
    "trusted_origins": (),
    "resolve_file_ids": False,
    "export_root": "",
    "download_timeout_seconds": 30,
}

_SCHEMA_V1 = """
CREATE TABLE IF NOT EXISTS routes (
    id INTEGER PRIMARY KEY,
    group_id INTEGER NOT NULL,
    tg_chat_id INTEGER NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('', 'supergroup', 'channel')),
    topic_map TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (group_id, tg_chat_id, target_kind, topic_map)
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    archive_key TEXT NOT NULL UNIQUE,
    route_id INTEGER REFERENCES routes(id),
    group_id INTEGER NOT NULL,
    qq_message_id INTEGER NOT NULL,
    sender_id INTEGER NOT NULL,
    sender_label TEXT NOT NULL,
    source_at INTEGER NOT NULL,
    time_origin TEXT NOT NULL CHECK (time_origin IN ('qq', 'received')),
    received_at INTEGER NOT NULL,
    is_backfill INTEGER NOT NULL DEFAULT 0 CHECK (is_backfill IN (0, 1)),
    raw_json TEXT NOT NULL,
    body TEXT NOT NULL,
    search_text TEXT NOT NULL,
    UNIQUE (group_id, qq_message_id)
);
CREATE INDEX IF NOT EXISTS messages_time ON messages(source_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS messages_group_time ON messages(group_id, source_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS messages_sender_time ON messages(sender_id, source_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS media (
    id INTEGER PRIMARY KEY,
    message_id INTEGER NOT NULL REFERENCES messages(id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    kind TEXT NOT NULL,
    original_name TEXT,
    relative_path TEXT,
    bytes INTEGER CHECK (bytes >= 0),
    sha256 TEXT,
    mime TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending', 'stored', 'skipped_too_large', 'failed')),
    reason TEXT,
    UNIQUE (message_id, ordinal),
    CHECK (state <> 'stored' OR (relative_path IS NOT NULL AND bytes IS NOT NULL AND sha256 IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS media_kind_by_message ON media(kind, message_id);

CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    message_id INTEGER REFERENCES messages(id),
    depends_on INTEGER REFERENCES outbox(id),
    priority INTEGER NOT NULL DEFAULT 0 CHECK (priority IN (0, 1)),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'inflight', 'done', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    owner TEXT,
    created_at INTEGER NOT NULL,
    CHECK ((state = 'inflight') = (owner IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS outbox_ready ON outbox(state, priority, id, next_attempt_at);
CREATE INDEX IF NOT EXISTS outbox_owner ON outbox(owner) WHERE owner IS NOT NULL;

CREATE TABLE IF NOT EXISTS msg_map (
    group_id INTEGER NOT NULL,
    qq_message_id INTEGER NOT NULL,
    tg_chat_id INTEGER NOT NULL,
    tg_message_id INTEGER NOT NULL CHECK (tg_message_id > 0),
    tg_topic_id INTEGER CHECK (tg_topic_id > 0),
    relation TEXT NOT NULL DEFAULT 'anchor'
        CHECK (relation IN ('anchor', 'part', 'media', 'recall', 'reverse')),
    outbox_id INTEGER REFERENCES outbox(id),
    PRIMARY KEY (tg_chat_id, tg_message_id)
);
CREATE INDEX IF NOT EXISTS map_from_qq ON msg_map(group_id, qq_message_id);
CREATE UNIQUE INDEX IF NOT EXISTS map_anchor ON msg_map(group_id, qq_message_id, tg_chat_id)
    WHERE relation = 'anchor';

CREATE TABLE IF NOT EXISTS backfill_state (
    group_id INTEGER PRIMARY KEY,
    oldest_seq INTEGER,
    oldest_time INTEGER,
    archived_count INTEGER NOT NULL DEFAULT 0 CHECK (archived_count >= 0),
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    updated_at INTEGER NOT NULL,
    CHECK ((oldest_seq IS NULL) = (oldest_time IS NULL))
);
"""

_FTS_TRIGGERS = {
    "insert": """
        AFTER INSERT ON messages BEGIN
            INSERT INTO messages_fts(rowid, search_text) VALUES (new.id, new.search_text);
        END
    """,
    "update": """
        AFTER UPDATE OF search_text ON messages BEGIN
            INSERT INTO messages_fts(messages_fts, rowid, search_text)
            VALUES ('delete', old.id, old.search_text);
            INSERT INTO messages_fts(rowid, search_text) VALUES (new.id, new.search_text);
        END
    """,
    "delete": """
        AFTER DELETE ON messages BEGIN
            INSERT INTO messages_fts(messages_fts, rowid, search_text)
            VALUES ('delete', old.id, old.search_text);
        END
    """,
}


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def json_object(value: str) -> dict[str, Any] | None:
    try:
        obj = json.loads(value)
    except (ValueError, TypeError, RecursionError):
        return None
    return obj if isinstance(obj, dict) else None


def _normalize(value: str) -> str:
    return unicodedata.normalize("NFKC", value).casefold()


def _setting(cfg: Any, key: str, default: Any = None) -> Any:
    return cfg.get(key, default) if isinstance(cfg, Mapping) else getattr(cfg, key, default)


def should_store(size: int, mime: str | None, cfg: Any) -> tuple[str, str]:
    """Accept a MIME type or a OneBot segment type such as 'video'."""
    media = _setting(cfg, "media", cfg)
    media_type = (mime or "").strip().lower()
    key = "max_store_video_bytes" if media_type == "video" or media_type.startswith("video/") else "max_store_bytes"
    limit = _setting(media, key, MEDIA_DEFAULTS[key])
    if size > limit:
        return "skip_too_large", f"{size} bytes exceeds {key} ({limit} bytes)"
    return "store", ""


def _has_trigram(db: sqlite3.Connection) -> bool:
    try:
        db.execute("CREATE VIRTUAL TABLE temp.trigram_check USING fts5(text, tokenize='trigram case_sensitive 1')")
    except sqlite3.OperationalError as exc:
        if "no such module: fts5" in str(exc) or "no such tokenizer: trigram" in str(exc):
            return False
        raise
    db.execute("DROP TABLE temp.trigram_check")
    return True


def restore_hold(db):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='archive_restore_events'").fetchone():
        event = db.execute("SELECT snapshot_id, action FROM archive_restore_events ORDER BY id DESC LIMIT 1").fetchone()
        if event and event[1] == "restored":
            return event[0]
    return None


class Storage:
    """Owns the single writable connection and the archive's process lock."""

    def __init__(self, db: sqlite3.Connection, lock, *, root: Path | None = None) -> None:
        self.db = db
        self._lock = lock
        self.root = root
        self.restore_held = restore_hold(db) is not None
        # A held collector can process new archival work using its current
        # policy. Leave work from earlier runs for the approved restart.
        self.held_outbox_end = db.execute("SELECT max(id) FROM outbox").fetchone()[0] if self.restore_held else None
        self.search_mode = "like"
        self.route_ids: dict[int, int] = {}
        self.egress = TelegramEgress(self)
        self.relations = ArchiveRelations(self)

    @classmethod
    def open(cls, root: str | Path, config: Any = None) -> Storage:
        root = Path(root).expanduser().resolve()
        state = root / "state"
        for directory in (root, state, root / "media"):
            directory.mkdir(mode=0o700, parents=(directory == root), exist_ok=True)
            info = directory.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                    or (directory == root and info.st_mode & 0o077)):
                raise ValueError("归档根目录必须属于运行用户且为 0700；state 和 media 不能是符号链接")
        for name in ("writer.lock", "archive.sqlite3", "archive.sqlite3-wal", "archive.sqlite3-shm"):
            try:
                info = (state / name).lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
                raise ValueError("归档状态文件必须是运行用户私有目录中的普通文件")
        lock = (state / "writer.lock").open("a")
        db = None
        try:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(f"归档已有写入进程：{state}") from exc
            db = sqlite3.connect(state / "archive.sqlite3", isolation_level=None)
            db.row_factory = sqlite3.Row
            if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
                raise RuntimeError("归档数据库无法开启 WAL")
            db.execute("PRAGMA synchronous = FULL")
            db.execute("PRAGMA foreign_keys = ON")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                db.executescript("BEGIN IMMEDIATE;\n" + _SCHEMA_V1 + "PRAGMA user_version = 1;\nCOMMIT;")
                version = 1
            store = cls(db, lock, root=root)
            if version == 1:
                store._migrate_outbox_routes()
                version = 2
            if version == 2:
                with store.transaction():
                    db.execute("ALTER TABLE media ADD COLUMN source_kind TEXT")
                    db.execute("ALTER TABLE media ADD COLUMN declared_bytes INTEGER CHECK (declared_bytes >= 0)")
                    db.execute("ALTER TABLE media ADD COLUMN declared_mime TEXT")
                    db.execute("ALTER TABLE media ADD COLUMN mirror_reason TEXT")
                    db.execute("PRAGMA user_version = 3")
            elif version != 3:
                raise RuntimeError(f"不支持的归档数据库版本：{version}")

            if qq_media.name_checked_field(db) == "0":
                db.execute("ALTER TABLE media ADD COLUMN name_checked INTEGER NOT NULL DEFAULT 0"
                           " CHECK (name_checked IN (0, 1))")
            store._setup_search()
            db.execute("CREATE INDEX IF NOT EXISTS media_stored_path ON media(relative_path, bytes) WHERE state = 'stored'")
            db.execute("CREATE INDEX IF NOT EXISTS outbox_media_message ON outbox(message_id, state)"
                       " WHERE kind IN ('fetch_qq_image', 'send_media')")
            store.egress.setup()
            store.relations.setup()
            store.requeue_inflight(restart=True)
            if store.restore_held:
                LOG.warning("archive_restore_held")
            else:
                store._retire_legacy_media()
            if config is not None:
                store.configure_routes(config)
            return store
        except BaseException:
            with closing(lock):
                if db is not None:
                    db.close()
            raise

    def close(self) -> None:
        with closing(self._lock):
            self.db.close()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Group message, media, and outbox writes without awaiting network I/O."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _migrate_outbox_routes(self) -> None:
        with self.transaction():
            self.db.execute("ALTER TABLE outbox ADD COLUMN route_id INTEGER REFERENCES routes(id)")
            self.db.execute("""
                UPDATE outbox SET route_id = (SELECT route_id FROM messages WHERE id = outbox.message_id)
                WHERE message_id IS NOT NULL
            """)
            # A v1 store opened without config could record the destination only in the job payload.
            jobs = self.db.execute("""
                SELECT job.id, job.payload_json, message.group_id
                FROM outbox AS job JOIN messages AS message ON message.id = job.message_id
                WHERE job.route_id IS NULL AND job.state IN ('pending', 'inflight')
                    AND job.kind IN ('send_anchor', 'send_part', 'send_media')
            """).fetchall()
            for job in jobs:
                payload = json_object(job["payload_json"])
                chat_id = payload.get("chat_id") if payload is not None else None
                if type(chat_id) is int and chat_id:
                    route_id = self.set_route(job["group_id"], chat_id)
                    self.db.execute("UPDATE outbox SET route_id = ? WHERE id = ?", (route_id, job["id"]))
            self.db.execute("CREATE INDEX outbox_route_ready ON outbox(route_id, state, priority, id, next_attempt_at)")
            self.db.execute("PRAGMA user_version = 2")

    def _setup_search(self) -> None:
        trigram = _has_trigram(self.db)
        with self.transaction():
            if trigram:
                self.db.execute("""
                    CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
                        search_text, content='messages', content_rowid='id',
                        tokenize='trigram case_sensitive 1'
                    )
                """)
                # The triggers are absent after a fallback run. Rebuild to catch up.
                triggers = self.db.execute("""
                    SELECT count(*) FROM sqlite_master
                    WHERE type = 'trigger' AND name IN (
                        'messages_fts_insert', 'messages_fts_update', 'messages_fts_delete'
                    )
                """).fetchone()[0]
                if triggers != len(_FTS_TRIGGERS):
                    self.db.execute("INSERT INTO messages_fts(messages_fts) VALUES ('rebuild')")
                for name, sql in _FTS_TRIGGERS.items():
                    self.db.execute(f"CREATE TRIGGER IF NOT EXISTS messages_fts_{name} {sql}")
                self.search_mode = "trigram"
            else:
                for name in _FTS_TRIGGERS:
                    self.db.execute(f"DROP TRIGGER IF EXISTS messages_fts_{name}")
        LOG.info("归档搜索模式：%s", "FTS5 trigram" if trigram else "LIKE（FTS5 trigram 不可用）")

    def configure_routes(self, config: Any) -> None:
        archive = _setting(config, "archive", {})
        target_kind = _setting(archive, "target_kind", "")
        routes = _setting(config, "routes")
        if routes is None:
            group, chat = _setting(config, "qq_group_id"), _setting(config, "tg_chat_id")
            self.route_ids = {}
            if group and chat:
                self.route_ids[group] = self.set_route(group, chat, target_kind, _setting(archive, "topic_map"))
            return
        route_ids = {}
        mirror_groups = []
        route_by_group = {}
        with self.transaction():
            for route in routes:
                if not route.enabled:
                    continue
                topics = {key: topic for key, topic in (
                    ("live", route.tg_topic_live), ("history", route.tg_topic_history),
                ) if topic}
                route_ids[route.qq_group_id] = self.set_route(route.qq_group_id, route.tg_chat_id, target_kind, topics)
                route_by_group[route.qq_group_id] = route
                if route.allows_qq_to_tg:
                    mirror_groups.append(route.qq_group_id)
            if not self.restore_held:
                bot_id = _setting(config, "tg_bot_id", 0)
                if mirror_groups and _setting(config, "dry_run", True) is False and valid_int(bot_id):
                    if not self.egress.bind(bot_id, bot_id):
                        LOG.warning("TG 配置的机器人 ID 与归档绑定不符，投递等待配置恢复")
                # Re-enabling a route must not publish work for which egress was revoked.
                revoked = "route_id IN (SELECT id FROM routes WHERE group_id NOT IN (SELECT value FROM json_each(?)))"
                groups = _json(mirror_groups)
                self.db.execute(f"""
                    UPDATE outbox SET state = 'dead', owner = NULL, last_error = 'mirror_disabled'
                    WHERE state = 'pending' AND kind IN {SEND_KINDS} AND {revoked}
                """, (groups,))
                # 撤回镜像权时为延迟锚点记一条 mirror_disabled 墓碑，防止后续重开或启动补偿误复活
                revoked_deferred = self.db.execute(f"""
                    SELECT DISTINCT job.message_id, job.priority, job.route_id
                    FROM outbox AS job
                    WHERE job.state IN ('pending', 'done', 'dead')
                    AND job.kind IN ('fetch_qq_image', 'expand_qq_forward')
                    AND {revoked}
                    AND CASE WHEN json_valid(job.payload_json)
                        THEN json_type(job.payload_json, '$.defer_anchor') = 'true' END
                    AND NOT EXISTS (
                        SELECT 1 FROM outbox AS a WHERE a.message_id = job.message_id AND a.kind = 'send_anchor'
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM msg_map AS mm JOIN messages AS m ON m.id = job.message_id
                        WHERE mm.group_id = m.group_id AND mm.qq_message_id = m.qq_message_id
                          AND mm.relation = 'anchor'
                    )
                """, (groups,)).fetchall()
                for row in revoked_deferred:
                    self.db.execute("""
                        INSERT INTO outbox(kind, payload_json, message_id, priority, state, last_error,
                                           created_at, route_id)
                        VALUES ('send_anchor', '{}', ?, ?, 'dead', 'mirror_disabled', ?, ?)
                    """, (row["message_id"], row["priority"], now_ms(), row["route_id"]))
                self.db.execute(f"""
                    UPDATE outbox SET payload_json = json_remove(payload_json, '$.send_after', '$.defer_anchor')
                    WHERE state = 'pending' AND kind IN ('fetch_qq_image', 'expand_qq_forward') AND {revoked}
                    AND CASE WHEN json_valid(payload_json) THEN
                        json_extract(payload_json, '$.send_after') IS NOT NULL
                        OR json_extract(payload_json, '$.defer_anchor') IS NOT NULL END
                """, (groups,))
                disabled_deferred = self.relations.configure_forwards(
                    route_ids, _setting(archive, "expand_forwards", False),
                )
                if disabled_deferred:
                    self._enqueue_deferred_fallback_anchors(disabled_deferred, mirror_groups, route_by_group, config)
        self.route_ids = route_ids

    def _enqueue_deferred_fallback_anchors(self, deferred_rows, mirror_groups, route_by_group, config) -> None:
        from bridge import _archive_parts
        import qq_content

        mirror_set = set(mirror_groups)
        for row in deferred_rows:
            group_id = row["group_id"]
            message_id = row["message_id"]
            if group_id not in mirror_set:
                continue
            if self.db.execute(
                "SELECT 1 FROM outbox WHERE message_id = ? AND kind = 'send_anchor' LIMIT 1", (message_id,)
            ).fetchone():
                continue
            message = self.get_message(message_id)
            route = route_by_group.get(group_id)
            if message is None or route is None:
                continue
            raw_event = json_object(message["raw_json"]) or {}
            redact = qq_content.saved_media_redactor(self.db, message_id)
            parts = _archive_parts(
                message, route.show_sender, _setting(config, "max_text", 3500),
                group_label=(raw_event.get("group_name") or None),
                tz_name=_setting(config, "display_timezone", "Asia/Shanghai"),
                hashtag_sender=_setting(config, "hashtag_sender", False),
                hashtag_group=_setting(config, "hashtag_group", False),
                id_prefix=_setting(config, "id_prefix", "#"),
                redact=redact,
            )
            simulation = {"simulation_only": True} if row["simulation_only"] else {}
            parent = None
            for index, text in enumerate(parts):
                parent = self.enqueue(
                    "send_part" if index else "send_anchor",
                    {"text": text, "_text_projected": True, **simulation},
                    priority=row["priority"], message_id=message_id, depends_on=parent,
                )

    def set_route(self, group_id: int, tg_chat_id: int, target_kind: str = "",
                  topic_map: Mapping[str, int] | None = None) -> int:
        topic_json = _json(dict(sorted((topic_map or {}).items())))
        key = (group_id, tg_chat_id, target_kind, topic_json)
        self.db.execute("""
            INSERT INTO routes(group_id, tg_chat_id, target_kind, topic_map, created_at)
            VALUES (?, ?, ?, ?, ?) ON CONFLICT(group_id, tg_chat_id, target_kind, topic_map) DO NOTHING
        """, (*key, now_ms()))
        return self.db.execute("""
            SELECT id FROM routes WHERE group_id = ? AND tg_chat_id = ? AND target_kind = ? AND topic_map = ?
        """, key).fetchone()["id"]

    def get_route(self, route_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM routes WHERE id = ?", (route_id,)).fetchone()

    def insert_message(self, group_id: int, qq_message_id: int, *, raw_json: Any = None,
                       body: str = "", sender_id: int = 0, sender_label: str = "",
                       source_at: int | None = None, received_at: int | None = None,
                       is_backfill: bool = False, route_id: int | None = None) -> tuple[int, bool]:
        received_at = now_ms() if received_at is None else received_at
        archive_key = uuid.uuid4().hex
        search_text = _normalize("\n".join((body, sender_label, str(group_id), archive_key)))
        if isinstance(raw_json, str):
            raw_json = json.loads(raw_json)
        cursor = self.db.execute("""
            INSERT INTO messages(archive_key, route_id, group_id, qq_message_id, sender_id, sender_label,
                                 source_at, time_origin, received_at, is_backfill, raw_json, body, search_text)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(group_id, qq_message_id) DO NOTHING
        """, (archive_key, route_id, group_id, qq_message_id, sender_id, sender_label,
              received_at if source_at is None else source_at, "received" if source_at is None else "qq",
              received_at, is_backfill, _json(raw_json), body, search_text))
        if cursor.rowcount:
            return cursor.lastrowid, True
        return self.message_by_qq(group_id, qq_message_id)["id"], False

    def get_message(self, row_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM messages WHERE id = ?", (row_id,)).fetchone()

    def message_by_qq(self, group_id: int, qq_message_id: int) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM messages WHERE group_id = ? AND qq_message_id = ?", (group_id, qq_message_id),
        ).fetchone()

    def attach_media(self, message_row_id: int, *, kind: str, ordinal: int | None = None,
                     relative_path: str | None = None, bytes: int | None = None, sha256: str | None = None,
                     mime: str | None = None, state: str = "pending", original_name: str | None = None,
                     reason: str | None = None, source_kind: str | None = None,
                     declared_bytes: int | None = None, declared_mime: str | None = None,
                     name_checked: bool = False) -> int:
        if relative_path is not None:
            path = Path(relative_path)
            if not path.parts or path.is_absolute() or ".." in path.parts:
                raise ValueError("媒体路径必须是归档内的相对路径")
        cursor = self.db.execute("""
            INSERT INTO media(message_id, ordinal, kind, relative_path, bytes, sha256, mime, state,
                              original_name, reason, source_kind, declared_bytes, declared_mime, name_checked)
            VALUES (?, coalesce(?, (SELECT coalesce(max(ordinal) + 1, 0) FROM media WHERE message_id = ?)),
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (message_row_id, ordinal, message_row_id, kind, relative_path, bytes, sha256, mime,
              state, original_name, reason, source_kind, declared_bytes, declared_mime, name_checked))
        return cursor.lastrowid

    def get_media(self, media_id: int, message_id: int) -> sqlite3.Row | None:
        return self.db.execute("""
            SELECT * FROM media WHERE id = ? AND message_id = ?
        """, (media_id, message_id)).fetchone()

    def update_media(self, media_id: int, *, state: str, reason: str | None = None,
                     relative_path: str | None = None, bytes: int | None = None,
                     sha256: str | None = None, mime: str | None = None) -> None:
        self.db.execute("""
            UPDATE media SET state = ?, reason = ?, relative_path = ?, bytes = ?, sha256 = ?, mime = ?
            WHERE id = ?
        """, (state, reason, relative_path, bytes, sha256, mime, media_id))

    def update_image(self, media_id: int, **metadata) -> None:
        self.update_media(media_id, **metadata)

    def append_search_text(self, message_id: int, status: str) -> None:
        self.db.execute("UPDATE messages SET search_text = search_text || ? WHERE id = ?",
                        ("\n" + _normalize(status), message_id))

    add_image_status = append_search_text

    def original_bytes(self) -> int:
        return self.db.execute("""
            SELECT coalesce(sum(size), 0) FROM (
                SELECT max(bytes) AS size FROM media WHERE state = 'stored' GROUP BY relative_path
            )
        """).fetchone()[0]

    def has_original(self, relative_path: str) -> bool:
        return self.db.execute("""
            SELECT 1 FROM media WHERE state = 'stored' AND relative_path = ? LIMIT 1
        """, (relative_path,)).fetchone() is not None

    def staged_names(self) -> set[str]:
        return {row[0] for row in self.db.execute("""
            SELECT CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.staged.name') END
            FROM outbox WHERE kind = 'fetch_qq_image' AND state IN ('pending', 'inflight')
        """) if isinstance(row[0], str)}

    def original_fits(self, relative_path: str, size: int, budget: int) -> bool:
        total, known = self.db.execute("""
            WITH stages AS (
                SELECT CASE WHEN json_valid(payload_json) THEN payload_json END AS payload
                FROM outbox WHERE kind = 'fetch_qq_image' AND state IN ('pending', 'inflight')
            ), objects AS (
                SELECT relative_path AS path, bytes AS size FROM media WHERE state = 'stored'
                UNION ALL
                SELECT json_extract(payload, '$.staged.metadata.relative_path'),
                       json_extract(payload, '$.staged.metadata.bytes') FROM stages
                WHERE json_type(payload, '$.staged.metadata.bytes') = 'integer'
            ), unique_objects AS (
                SELECT path, max(size) AS size FROM objects GROUP BY path
            )
            SELECT coalesce(sum(size), 0), coalesce(max(path = ?), 0) FROM unique_objects
        """, (relative_path,)).fetchone()
        return bool(known) or size <= budget - total

    def original_referenced(self, relative_path: str) -> bool:
        return self.has_original(relative_path) or self.db.execute("""
            SELECT 1 FROM outbox WHERE kind = 'fetch_qq_image' AND state IN ('pending', 'inflight')
            AND CASE WHEN json_valid(payload_json)
                THEN json_extract(payload_json, '$.staged.metadata.relative_path') = ? END LIMIT 1
        """, (relative_path,)).fetchone() is not None

    def media_for_mirror(self, message_id: int, *, forward_id: int | None = None):
        return self.db.execute("""
            SELECT media.* FROM media LEFT JOIN qq_forward_media AS fm ON fm.media_id = media.id
            WHERE message_id = ? AND fm.forward_id IS ? AND media.id NOT IN (
                SELECT item.value FROM outbox AS job, json_each(
                    CASE WHEN json_valid(job.payload_json) THEN
                        CASE WHEN json_type(job.payload_json, '$.media_ids') = 'array'
                            THEN json_extract(job.payload_json, '$.media_ids')
                            ELSE json_array(json_extract(job.payload_json, '$.media_id')) END END
                ) AS item WHERE job.kind IN ('send_media', 'send_anchor') AND job.message_id = ? AND item.type = 'integer'
            ) ORDER BY ordinal
        """, (message_id, forward_id, message_id))

    def note_media_mirror(self, media, reason: str) -> None:
        if self.db.execute("UPDATE media SET mirror_reason = ? WHERE id = ? AND mirror_reason IS NULL",
                           (reason, media["id"])).rowcount:
            label = "图片" if media["kind"] == "image" else (qq_media.checked_name(media) or media["kind"])
            self.add_image_status(media["message_id"], f"TG {label}未发送 {reason}")

    def enqueue(self, kind: str, payload: Any, priority: int = 0, *,
                message_id: int | None = None, depends_on: int | None = None, next_attempt_at: int = 0) -> int:
        cursor = self.db.execute("""
            INSERT INTO outbox(kind, payload_json, message_id, depends_on, priority, next_attempt_at,
                               created_at, route_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, (SELECT route_id FROM messages WHERE id = ?))
        """, (kind, _json(payload), message_id, depends_on, priority, next_attempt_at, now_ms(), message_id))
        return cursor.lastrowid

    def claim(self, now: int, limit: int, *, kinds: tuple[str, ...] | None = None,
              group_ids: tuple[int, ...] | None = None, simulation_only: bool = False,
              after_id: int | None = None) -> list[sqlite3.Row]:
        if limit <= 0 or kinds == () or group_ids == ():
            return []
        owner = uuid.uuid4().hex
        kind_filter = f"AND job.kind IN ({','.join('?' for _ in kinds)})" if kinds else ""
        mode_filter = ("AND CASE WHEN json_valid(job.payload_json) "
                       "THEN json_type(job.payload_json, '$.simulation_only') = 'true' END") if simulation_only else ""
        group_filter = ""
        if group_ids:
            placeholders = ",".join("?" for _ in group_ids)
            group_filter = f"AND job.route_id IN (SELECT id FROM routes WHERE group_id IN ({placeholders}))"
        with self.transaction():
            self.db.execute(f"""
                UPDATE outbox SET state = 'inflight', owner = ?, attempts = attempts + 1
                WHERE id IN (
                    SELECT job.id FROM outbox AS job LEFT JOIN outbox AS parent ON parent.id = job.depends_on
                    WHERE job.state = 'pending' AND job.next_attempt_at <= ?
                    AND (? IS NULL OR job.id > ?)
                    AND (job.depends_on IS NULL OR parent.state IN ('done', 'dead'))
                    {kind_filter}
                    {mode_filter}
                    {group_filter}
                    ORDER BY job.priority, job.id LIMIT ?
                )
            """, (owner, now, after_id, after_id, *(kinds or ()), *(group_ids or ()), limit))
            return self.db.execute("""
                SELECT job.*, parent.state AS dependency_state
                FROM outbox AS job LEFT JOIN outbox AS parent ON parent.id = job.depends_on
                WHERE job.owner = ? ORDER BY job.priority, job.id
            """, (owner,)).fetchall()

    def _finish(self, outbox_id: int, state: str, error: str | None, owner: str | None,
                next_attempt_at: int = 0) -> bool:
        return bool(self.db.execute("""
            UPDATE outbox SET state = ?, last_error = ?, owner = NULL, next_attempt_at = ?
            WHERE id = ? AND state = 'inflight' AND (? IS NULL OR owner = ?)
        """, (state, error, next_attempt_at, outbox_id, owner, owner)).rowcount)

    def ack(self, outbox_id: int, *, owner: str | None = None, simulated: bool = False) -> bool:
        return self._finish(outbox_id, "done", "dry_run" if simulated else None, owner)

    def retry(self, outbox_id: int, error: str, now: int, max_retry: int, *,
              owner: str | None = None) -> bool:
        row = self.db.execute(
            "SELECT attempts, owner FROM outbox WHERE id = ? AND state = 'inflight'", (outbox_id,),
        ).fetchone()
        if row is None or (owner is not None and row["owner"] != owner):
            return False
        attempts = row["attempts"]
        if attempts > max_retry:
            return self.dead(outbox_id, error, owner=row["owner"])
        delay_ms = min(2 ** min(attempts - 1, 9), 300) * 1000
        return self._finish(outbox_id, "pending", error, row["owner"], now + delay_ms)

    def dead(self, outbox_id: int, error: str, *, owner: str | None = None) -> bool:
        return self._finish(outbox_id, "dead", error, owner)

    def set_outbox_payload(self, outbox_id: int, payload: Any) -> None:
        self.db.execute("UPDATE outbox SET payload_json = ? WHERE id = ?", (_json(payload), outbox_id))

    def requeue_inflight(self, *, group_id: int | None = None, kinds: tuple[str, ...] | None = None,
                         restart: bool = False) -> None:
        """Release claims after taking the writer lock or stopping the sender."""
        if kinds is None or any(kind in RELATIONS for kind in kinds):
            self.egress.recover(now_ms(), group=group_id, kinds=kinds, restart=restart)
        kind_filter = f"AND kind IN ({','.join('?' for _ in kinds)})" if kinds is not None else ""
        self.db.execute(f"""
            UPDATE outbox SET state = 'pending', owner = NULL,
                attempts = CASE WHEN kind = 'fetch_qq_image' THEN max(0, attempts - 1) ELSE attempts END
            WHERE state = 'inflight'
            AND (? IS NULL OR route_id IN (SELECT id FROM routes WHERE group_id = ?))
            {kind_filter}
        """, (group_id, group_id, *(kinds or ())))

    def _retire_legacy_media(self) -> None:
        with self.transaction():
            jobs = self.db.execute("""
                SELECT id, message_id, payload_json FROM outbox WHERE kind = 'send_media' AND state = 'pending'
            """).fetchall()
            for job in jobs:
                payload = json_object(job["payload_json"])
                if media_ids(payload):
                    continue
                self.db.execute("""
                    UPDATE outbox SET state = 'dead', last_error = 'legacy_original_missing', payload_json = '{}'
                    WHERE id = ?
                """, (job["id"],))
                self.add_image_status(job["message_id"], "legacy_original_missing")

    def backlog_count(self, priority: int | None = None, *, group_id: int | None = None) -> int:
        return self.db.execute("""
            SELECT count(*) FROM outbox
            WHERE state IN ('pending', 'inflight') AND (? IS NULL OR priority = ?)
            AND (? IS NULL OR route_id IN (SELECT id FROM routes WHERE group_id = ?))
        """, (priority, priority, group_id, group_id)).fetchone()[0]

    def backlog_at_least(self, priority: int, limit: int, *, group_ids: tuple[int, ...]) -> bool:
        return self.db.execute("""
            SELECT 1 FROM outbox WHERE state IN ('pending', 'inflight') AND priority = ?
            AND route_id IN (SELECT id FROM routes WHERE group_id IN (SELECT value FROM json_each(?)))
            LIMIT 1 OFFSET ?
        """, (priority, _json(group_ids), limit - 1)).fetchone() is not None

    def set_msg_map(self, group_id: int, qq_message_id: int, tg_chat_id: int, tg_message_id: int,
                    tg_topic_id: int | None = None, *, relation: str = "anchor",
                    outbox_id: int | None = None) -> None:
        cursor = self.db.execute("""
            INSERT INTO msg_map(group_id, qq_message_id, tg_chat_id, tg_message_id, tg_topic_id,
                                relation, outbox_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (group_id, qq_message_id, tg_chat_id, tg_message_id, tg_topic_id, relation, outbox_id))
        if cursor.rowcount != 1:
            raise sqlite3.IntegrityError("Telegram mapping was not inserted")

    def get_msg_map(self, group_id: int, qq_message_id: int, *,
                    tg_chat_id: int | None = None) -> sqlite3.Row | None:
        return self.db.execute("""
            SELECT * FROM msg_map WHERE group_id = ? AND qq_message_id = ? AND relation = 'anchor'
            AND (? IS NULL OR tg_chat_id = ?) ORDER BY rowid DESC LIMIT 1
        """, (group_id, qq_message_id, tg_chat_id, tg_chat_id)).fetchone()

    def msg_map_by_tg(self, tg_chat_id: int, tg_message_id: int) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM msg_map WHERE tg_chat_id = ? AND tg_message_id = ?", (tg_chat_id, tg_message_id),
        ).fetchone()

    def reverse_mapped_qq(self, group_id: int, qq_message_id: int) -> bool:
        return self.db.execute("""
            SELECT 1 FROM msg_map WHERE group_id = ? AND qq_message_id = ? AND relation = 'reverse'
        """, (group_id, qq_message_id)).fetchone() is not None

    def set_backfill_state(self, group_id: int, oldest_seq: int | None = None, oldest_time: int | None = None,
                           archived_count: int = 0, paused: bool = False, updated_at: int | None = None) -> None:
        self.db.execute("""
            INSERT INTO backfill_state(group_id, oldest_seq, oldest_time, archived_count, paused, updated_at)
            VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(group_id) DO UPDATE SET oldest_seq = excluded.oldest_seq,
                oldest_time = excluded.oldest_time, archived_count = excluded.archived_count,
                paused = excluded.paused, updated_at = excluded.updated_at
        """, (group_id, oldest_seq, oldest_time, archived_count, paused,
              now_ms() if updated_at is None else updated_at))

    def get_backfill_state(self, group_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM backfill_state WHERE group_id = ?", (group_id,)).fetchone()

    def search(self, keywords: str | None = None, since: int | None = None, until: int | None = None,
               group_id: int | None = None, sender_id: int | None = None, kind: str | None = None,
               limit: int = 50) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        term = _normalize(keywords or "").strip()
        filters, params = [], []
        for sql, value in (
            ("m.source_at >= ?", since), ("m.source_at < ?", until),
            ("m.group_id = ?", group_id), ("m.sender_id = ?", sender_id),
            ("EXISTS (SELECT 1 FROM media WHERE message_id = m.id AND kind = ?)", kind),
        ):
            if value is not None:
                filters.append(sql)
                params.append(value)
        if self.search_mode == "trigram" and len(term) >= 3 and "\x00" not in term:
            filters.append("m.id IN (SELECT rowid FROM messages_fts WHERE messages_fts MATCH ?)")
            params.append('"' + term.replace('"', '""') + '"')
        elif term:
            # LIKE fallback escapes literal wildcard characters. Use instr for NUL,
            # which SQLite's LIKE and FTS tokenizers treat as an end of string.
            if "\x00" in term or self.search_mode == "trigram":
                filters.append("instr(m.search_text, ?) > 0")
                params.append(term)
            else:
                filters.append("m.search_text LIKE ? ESCAPE '\\'")
                escaped = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                params.append(f"%{escaped}%")
        where = " WHERE " + " AND ".join(filters) if filters else ""
        rows = self.db.execute("""
            SELECT m.id, m.archive_key, m.group_id, m.qq_message_id, m.sender_id, m.sender_label,
                   m.source_at, m.time_origin, m.received_at, m.is_backfill, m.body, m.search_text
            FROM messages AS m
        """ + where + " ORDER BY m.source_at DESC, m.id DESC LIMIT ?", (*params, limit))
        results = []
        for row in rows:
            item = dict(row)
            indexed = item.pop("search_text")
            if term:
                start = indexed.find(term)
                left, right = max(0, start - 32), start + len(term) + 32
                item["snippet"] = ("…" if left else "") + indexed[left:right] + ("…" if right < len(indexed) else "")
            else:
                item["snippet"] = row["body"][:80]
            results.append(item)
        return results
