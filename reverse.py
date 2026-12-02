"""Collector-owned Telegram intake cursor and QQ outbox for split mode."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
import unicodedata
from collections import Counter
from urllib.parse import urlsplit

import aiohttp

from archive_relations import REVERSE_REPLY_WAIT_MS, TELEGRAM_PROXY_FIELDS, qq_reply_fallback
from archive_relations import telegram_group_target as _target
from archive_relations import telegram_reply_context
from bridge import Bridge, Config, OneBot, OneBotUnavailable, Route
from storage import json_object
from tg_egress import MAX_INT, retry_delay, valid_int

BATCH_LIMIT = 16
QUEUE_LIMIT = 1000
FRESH_MS = 24 * 60 * 60 * 1000
# Telegram keeps updates for up to 24 hours and can reset IDs after a week.
OFFSET_TTL_MS = 2 * FRESH_MS
STATUS_LIMIT = 16
LOG = logging.getLogger("reverse")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tg_reverse_poll (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    bot_id INTEGER NOT NULL,
    stream TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 1,
    pending_offset INTEGER NOT NULL DEFAULT 0,
    acknowledged_offset INTEGER NOT NULL DEFAULT 0,
    observed_at INTEGER NOT NULL DEFAULT 0,
    fresh_after INTEGER NOT NULL DEFAULT 0,
    CHECK (pending_offset >= acknowledged_offset AND acknowledged_offset >= 0)
);
CREATE TABLE IF NOT EXISTS tg_reverse_routes (
    group_id INTEGER PRIMARY KEY,
    policy TEXT NOT NULL,
    generation TEXT NOT NULL,
    activated_after INTEGER
);
CREATE TABLE IF NOT EXISTS qq_reverse_groups (
    group_id INTEGER PRIMARY KEY,
    ready_at INTEGER NOT NULL DEFAULT 0,
    paused_reason TEXT,
    revision INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS qq_reverse_jobs (
    id INTEGER PRIMARY KEY,
    group_id INTEGER NOT NULL REFERENCES qq_reverse_groups(group_id),
    bot_id INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    update_id INTEGER NOT NULL,
    tg_chat_id INTEGER NOT NULL,
    tg_topic_id INTEGER NOT NULL,
    tg_message_id INTEGER NOT NULL,
    tg_sender_id INTEGER NOT NULL,
    source_date INTEGER NOT NULL,
    policy_generation TEXT NOT NULL,
    body TEXT NOT NULL CHECK (length(body) BETWEEN 1 AND 4096),
    metadata_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN (
        'pending', 'sending', 'confirmed', 'rejected', 'uncertain', 'cancelled', 'closed'
    )),
    reason TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    throttle_count INTEGER NOT NULL DEFAULT 0,
    manual_retry INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 0,
    qq_message_id INTEGER,
    UNIQUE (tg_chat_id, tg_message_id),
    -- LLBot 对群消息会返回负的 message_id（QQ 内部 int64），这种 id 无法存进来，
    -- 所以 confirmed 允许没有 qq_message_id；其他状态一律不带 id。
    CHECK (state = 'confirmed' OR qq_message_id IS NULL),
    CHECK (qq_message_id IS NULL OR qq_message_id > 0)
);
CREATE INDEX IF NOT EXISTS qq_reverse_ready ON qq_reverse_jobs(group_id, state, id);
CREATE INDEX IF NOT EXISTS qq_reverse_active ON qq_reverse_jobs(state) WHERE state IN ('pending', 'sending');
CREATE INDEX IF NOT EXISTS qq_reverse_confirmed_qq ON qq_reverse_jobs(group_id, qq_message_id)
    WHERE state = 'confirmed';
CREATE UNIQUE INDEX IF NOT EXISTS qq_reverse_one_inflight ON qq_reverse_jobs(group_id) WHERE state = 'sending';
"""

class ReverseError(ValueError):
    """A fixed error code safe for the private protocol."""

# 旧版 qq_reverse_jobs 的 CHECK，用于在 _setup() 里识别需要重建的表（空白已归一）。
_LEGACY_JOBS_CHECK = "CHECK ((state = 'confirmed') = (qq_message_id IS NOT NULL))"


def settings_problem(cfg: Config) -> str | None:
    if type(cfg.split_tg_to_qq) is not bool:
        return "split_tg_to_qq 必须是布尔值"
    if not cfg.tg_routes:
        return None
    if not cfg.split_tg_to_qq:
        return "拆分回传路由需要 split_tg_to_qq = true"
    for route in cfg.tg_routes.values():
        if route.tg_chat_id >= 0 or not route.has_tg_senders:
            return "拆分回传路由需要群聊目标和非空的 tg_allowed_user_ids（或 tg_allow_all_users）"
    for route in cfg.qq_routes.values():
        reverse = cfg.tg_routes.get(route.history_target)
        if route.allows_qq_to_tg and route.backfill and reverse is not None and reverse != route:
            return "拆分回传目标与另一条路由的历史镜像目标冲突"
    rate = cfg.ratelimit["qq_per_group_per_min"]
    if type(rate) is not int or not 1 <= rate <= 60_000:
        return "ratelimit.qq_per_group_per_min 必须是 1 到 60000 的整数"
    if type(cfg.tg_poll_timeout) is not int or not 0 <= cfg.tg_poll_timeout <= 50:
        return "tg_poll_timeout 必须是 0 到 50 的整数"
    return None


def enabled_routes(cfg: Config) -> dict[tuple[int, int], Route]:
    return cfg.tg_routes if cfg.dry_run is False and settings_problem(cfg) is None else {}


def _digest(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def _route_policies(cfg):
    stream = _digest(cfg.tg_api_base.rstrip("/"))
    return {route.qq_group_id: _digest((stream, route.live_target, route.tg_allowed_user_ids,
                                        route.tg_allow_all_users))
            for route in cfg.tg_routes.values()}


def policy_id(cfg: Config) -> str:
    return _digest(sorted(_route_policies(cfg).items()))


def validate_batch(updates):
    if not isinstance(updates, list) or len(updates) > BATCH_LIMIT:
        raise ReverseError("invalid_batch")
    if any(not isinstance(update, dict) or not valid_int(update.get("update_id"))
           or update["update_id"] == MAX_INT for update in updates):
        raise ReverseError("invalid_update_id")


def _clean(value, limit):
    if not isinstance(value, str):
        return ""
    return "".join(char for char in value[:limit] if char in "\n\t\u200c\u200d"
                   or unicodedata.category(char) not in ("Cc", "Cf", "Cs")).strip()


def _links(message):
    entities = message.get("entities")
    if not isinstance(entities, list):
        return []
    raw = message["text"][:4096].encode("utf-16-le", errors="surrogatepass")
    links = []
    for entity in entities[:64]:
        if not isinstance(entity, dict):
            continue
        start, length = entity.get("offset"), entity.get("length")
        if (not valid_int(start, minimum=0) or not valid_int(length) or start + length > len(raw) // 2):
            continue
        if entity.get("type") == "text_link":
            link = entity.get("url")
        elif entity.get("type") == "url":
            link = raw[2 * start:2 * (start + length)].decode("utf-16-le", errors="replace")
        else:
            continue
        if (not isinstance(link, str) or not 0 < len(link) <= 512 or "\\" in link
                or any(char.isspace() or unicodedata.category(char).startswith("C") for char in link)):
            continue
        try:
            url = urlsplit(link)
            _ = url.port
            if url.scheme in ("http", "https") and url.hostname and url.username is None and link not in links:
                links.append(link)
        except ValueError:
            continue
        if len(links) == 8:
            break
    return links


def _brief(value, limit=80):
    """日志用：repr 后截断，对端回显里的换行不会变成伪造的 journald 行。"""
    return repr(value)[:limit]


def _qq_result(reply, group):
    if isinstance(reply, dict) and type(reply.get("retcode")) is int:
        status, code = reply.get("status"), reply["retcode"]
        data = reply.get("data")
        if isinstance(data, dict):
            returned_group = data.get("group_id", group)
            if not valid_int(returned_group) or returned_group != group or data.get("message_type", "group") != "group":
                return "uncertain", "qq_unverified_response", None
        if status == "ok" and code == 0 and isinstance(data, dict):
            message_id = data.get("message_id")
            # LLBot 的群消息 id 是 QQ 内部 int64（实测 -911480163、251690366 两种符号都有）：
            # 负 id 记为已确认但不落库（qq_message_id 只收正数），超出 int64 的值直接当不可信，
            # 否则绑参时会抛 OverflowError，绕过所有 sqlite 异常处理把整组投递打死。
            if type(message_id) is int and message_id != 0 and -(MAX_INT + 1) <= message_id <= MAX_INT:
                return "confirmed", None, message_id if message_id > 0 else None
        if status == "failed" and (data is None or isinstance(data, dict) and "message_id" not in data):
            if code == 429:
                return "pending", "qq_throttled", None
            if code in (102, 103, 104, 1400, 1401, 1403, 1404):
                return "rejected", "qq_rejected", None
        if status == "async" and code == 1:
            return "uncertain", "qq_async", None
    return "uncertain", "qq_unverified_response", None


class ReverseDelivery:
    def __init__(self, bridge: Bridge, onebot: OneBot):
        self.store = bridge.storage
        assert self.store is not None
        self.db = self.store.db
        self.cfg = bridge.cfg
        self.clock = bridge.clock
        self.onebot = onebot
        self.routes = enabled_routes(self.cfg)
        self.groups = {route.qq_group_id: route for route in self.routes.values()}
        self.stream = _digest(self.cfg.tg_api_base.rstrip("/"))
        self.policies = _route_policies(self.cfg) if settings_problem(self.cfg) is None else {}
        self.policy = _digest(sorted(self.policies.items()))
        self._setup()

    def _setup(self):
        now = self.clock()
        rebuilt = False
        with self.store.transaction():
            rebuilt = self._upgrade_jobs_check()
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    self.db.execute(statement)
            if not self.store.restore_held:
                self._reconcile_policies(now)
            for job in self.db.execute("SELECT * FROM qq_reverse_jobs WHERE state = 'sending'").fetchall():
                self._record(job, "uncertain", "collector_restart", now)
        if rebuilt:
            LOG.warning("qq_reverse_jobs 已重建：confirmed 允许没有 qq_message_id")

    def _upgrade_jobs_check(self):
        """把旧版 qq_reverse_jobs 的「confirmed 必须有 id」约束换成允许空 id。

        LLBot 会给群消息返回负的 message_id（QQ 内部 int64），旧约束让这类发送
        只能落成 uncertain，进而暂停整个群的回传。SQLite 改不了 CHECK，只能重建表。
        """
        row = self.db.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'qq_reverse_jobs'").fetchone()
        legacy = " ".join((row["sql"] or "").split()) if row is not None else ""
        if _LEGACY_JOBS_CHECK not in legacy:
            return False
        columns = [info[1] for info in self.db.execute("PRAGMA table_info(qq_reverse_jobs)")]
        ddl = next(statement for statement in _SCHEMA.split(";")
                   if "CREATE TABLE IF NOT EXISTS qq_reverse_jobs" in statement)
        self.db.execute(ddl.replace("CREATE TABLE IF NOT EXISTS qq_reverse_jobs",
                                    "CREATE TABLE qq_reverse_jobs_rebuilt"))
        listed = ", ".join(columns)
        self.db.execute(f"INSERT INTO qq_reverse_jobs_rebuilt ({listed}) SELECT {listed} FROM qq_reverse_jobs")
        self.db.execute("DROP TABLE qq_reverse_jobs")
        self.db.execute("ALTER TABLE qq_reverse_jobs_rebuilt RENAME TO qq_reverse_jobs")
        return True

    def _reconcile_policies(self, now):
        saved = dict(self.db.execute("SELECT group_id, policy FROM tg_reverse_routes"))
        for group, policy in saved.items():
            if self.policies.get(group) == policy:
                continue
            self.db.execute("""
                UPDATE qq_reverse_jobs SET state = 'cancelled', reason = 'policy_revoked',
                    updated_at = ?, revision = revision + 1
                WHERE group_id = ? AND state = 'pending'
            """, (now, group))
            self._write_one("DELETE FROM tg_reverse_routes WHERE group_id = ?", (group,))
        for group, policy in self.policies.items():
            if saved.get(group) != policy:
                self._write_one("""
                    INSERT INTO tg_reverse_routes(group_id, policy, generation)
                    VALUES (?, ?, lower(hex(randomblob(16))))
                """, (group, policy))
            self.db.execute("INSERT OR IGNORE INTO qq_reverse_groups(group_id) VALUES (?)", (group,))

    def _write_one(self, sql, params):
        cursor = self.db.execute(sql, params)
        if cursor.rowcount != 1:
            raise sqlite3.IntegrityError("reverse row not written")
        return cursor.lastrowid

    def bind(self, bot):
        if self.store.restore_held or not self.routes or not valid_int(bot):
            return False
        with self.store.transaction():
            row = self.db.execute("SELECT bot_id FROM tg_reverse_poll").fetchone()
            if row is not None and row["bot_id"] != bot:
                return False
            if not self.store.egress.bind(bot, self.cfg.tg_bot_id):
                return False
            if row is None:
                self._write_one("INSERT INTO tg_reverse_poll(singleton, bot_id, stream) VALUES (1, ?, ?)",
                                (bot, self.stream))
        return True

    def _poll(self, bot):
        if self.store.restore_held:
            raise ReverseError("restore_held")
        row = self.db.execute("SELECT * FROM tg_reverse_poll WHERE bot_id = ?", (bot,)).fetchone()
        if not self.routes or row is None or self.cfg.tg_bot_id not in (0, bot) or self.store.egress.bot() != bot:
            raise ReverseError("inactive_policy")
        return row

    def cursor(self, bot):
        now = self.clock()
        with self.store.transaction():
            row = self._poll(bot)
            self.db.execute("UPDATE tg_reverse_routes SET activated_after = ? WHERE activated_after IS NULL", (now,))
            active = self.db.execute("SELECT count(*) FROM tg_reverse_routes WHERE activated_after IS NOT NULL").fetchone()[0]
            if active != len(self.groups):
                raise sqlite3.IntegrityError("reverse activation was not written")
            epoch, offset = row["epoch"], row["pending_offset"]
            age = now - row["observed_at"]
            if row["stream"] != self.stream or offset and (age < 0 or age >= OFFSET_TTL_MS):
                epoch, offset = epoch + 1, 0
                self._write_one("""
                    UPDATE tg_reverse_poll SET stream = ?, epoch = ?, pending_offset = 0,
                        acknowledged_offset = 0, observed_at = 0, fresh_after = max(fresh_after, ?)
                    WHERE singleton = 1
                """, (self.stream, epoch, now - FRESH_MS))
        return {"epoch": epoch, "offset": offset}

    def ingest(self, bot, cursor, updates):
        validate_batch(updates)
        now = self.clock()
        counts = Counter()
        with self.store.transaction():
            row = self._poll(bot)
            epoch, offset = row["epoch"], row["pending_offset"]
            if cursor != {"epoch": epoch, "offset": offset} or row["stream"] != self.stream:
                raise ReverseError("stale_cursor")
            fresh_after = max(row["fresh_after"], now - FRESH_MS)
            capacity = QUEUE_LIMIT - self.db.execute("""
                SELECT count(*) FROM qq_reverse_jobs WHERE state IN ('pending', 'sending')
            """).fetchone()[0]
            pending = offset
            # The cursor deduplicates every update in this epoch. The unique
            # source message key also survives an update ID reset.
            for item in sorted(updates, key=lambda update: update["update_id"]):
                if item["update_id"] < pending:
                    counts["duplicate"] += 1
                    continue
                pending = item["update_id"] + 1
                reason = self._ingest_update(bot, epoch, item, now, fresh_after, capacity - counts["queued"])
                counts[reason] += 1
            if pending != offset or row["acknowledged_offset"] != offset:
                self._write_one("""
                    UPDATE tg_reverse_poll SET pending_offset = ?, acknowledged_offset = ?, observed_at = ?,
                        fresh_after = ? WHERE singleton = 1
                """, (pending, offset, now if pending != offset else row["observed_at"], fresh_after))
        return {"queued": counts.pop("queued", 0), "duplicates": counts.pop("duplicate", 0),
                "filtered": dict(counts), "pending_offset": pending, "acknowledged_offset": offset}

    def _ingest_update(self, bot, epoch, item, now, fresh_after, capacity):
        message = item.get("message")
        if item.keys() != {"update_id", "message"} or not isinstance(message, dict):
            return "not_message"
        route = self.routes.get(_target(message))
        if route is None:
            return "other_target"
        if not TELEGRAM_PROXY_FIELDS.isdisjoint(message):
            return "forward_or_proxy"
        sender = message.get("from")
        if (not isinstance(sender, dict) or sender.get("is_bot") is not False or not valid_int(sender.get("id"))
                or sender["id"] == bot or not route.allows_tg_user(sender["id"])):
            return "unauthorized_sender"
        group = route.qq_group_id
        chat, topic = route.live_target
        policy = self.db.execute("SELECT policy, generation, activated_after FROM tg_reverse_routes WHERE group_id = ?",
                                 (group,)).fetchone()
        if policy is None or policy["activated_after"] is None or policy["policy"] != self.policies[group]:
            raise ReverseError("inactive_policy")
        activation = policy["activated_after"]
        date, message_id = message.get("date"), message.get("message_id")
        if not valid_int(date) or not max(activation, fresh_after) < date * 1000 <= now:
            return "outside_freshness"
        if not valid_int(message_id):
            return "invalid_message_id"
        if self.store.msg_map_by_tg(chat, message_id) is not None:
            return "mapped_source"
        if self.db.execute("SELECT 1 FROM qq_reverse_jobs WHERE tg_chat_id = ? AND tg_message_id = ?",
                           (chat, message_id)).fetchone() is not None:
            return "duplicate"
        body = _clean(message.get("text"), self.cfg.max_text)
        if not body:
            return "unsupported_content"
        if body.lstrip("\u200c\u200d").startswith("/"):
            return "command"
        if capacity <= 0:
            raise ReverseError("queue_full")
        if route.show_sender:
            label = _clean(sender.get("first_name"), 64) or _clean(sender.get("username"), 64) or str(sender["id"])
            body = (" ".join(label.split()) + ": " + body)[:self.cfg.max_text]
        metadata = self._metadata(message, route, bot)
        job_id = self._write_one("""
            INSERT INTO qq_reverse_jobs(group_id, bot_id, epoch, update_id, tg_chat_id, tg_topic_id, tg_message_id,
                tg_sender_id, source_date, policy_generation, body, metadata_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (group, bot, epoch, item["update_id"], chat, topic, message_id, sender["id"], date, policy["generation"], body,
              json.dumps(metadata, ensure_ascii=False, separators=(",", ":")), now, now))
        if "reply" in metadata:
            self.store.relations.add_reverse_reply(job_id, metadata["reply"])
        return "queued"

    def _metadata(self, message, route, bot):
        result = {"links": _links(message)}
        if context := telegram_reply_context(message, route.live_target):
            if mapped := self.store.relations.qq_reply(route.qq_group_id, route.live_target, bot, context):
                context["qq_message_id"] = mapped["qq_message_id"]
            result["reply"] = context
        return result

    async def run(self, group):
        while True:
            if not await self.step(group):
                await asyncio.sleep(1)

    def _authorized(self, job):
        route = self.groups.get(job["group_id"])
        if (route is None or route.live_target != (job["tg_chat_id"], job["tg_topic_id"])
                or not route.allows_tg_user(job["tg_sender_id"])):
            return False
        policy = self.db.execute("""
            SELECT generation, policy FROM tg_reverse_routes WHERE group_id = ? AND activated_after IS NOT NULL
        """, (job["group_id"],)).fetchone()
        return (policy is not None and policy["generation"] == job["policy_generation"]
                and policy["policy"] == self.policies[route.qq_group_id])

    def _start(self, group):
        if self.store.restore_held:
            return None
        now = self.clock()
        with self.store.transaction():
            gate = self.db.execute("SELECT * FROM qq_reverse_groups WHERE group_id = ?", (group,)).fetchone()
            if gate is None or gate["paused_reason"] is not None or gate["ready_at"] > now:
                return None
            job = self.db.execute("""
                SELECT * FROM qq_reverse_jobs WHERE group_id = ? AND state IN ('pending', 'sending') ORDER BY id LIMIT 1
            """, (group,)).fetchone()
            if (job is None or job["state"] != "pending" or job["bot_id"] != self.store.egress.bot()
                    or self.cfg.tg_bot_id not in (0, job["bot_id"])):
                return None
            reason = None
            if not self._authorized(job):
                reason = "policy_revoked"
            elif self.store.msg_map_by_tg(job["tg_chat_id"], job["tg_message_id"]) is not None:
                reason = "mapped_source"
            if reason:
                self._write_one("""
                    UPDATE qq_reverse_jobs SET state = 'cancelled', reason = ?, updated_at = ?,
                        revision = revision + 1 WHERE id = ?
                """, (reason, now, job["id"]))
                return None
            metadata = json_object(job["metadata_json"]) or {}
            reply = metadata.get("reply")
            mapped = None
            if isinstance(reply, dict):
                route = self.groups[group]
                mapped = self.store.relations.qq_reply(group, route.live_target, job["bot_id"], reply)
                actor = reply.get("sender_id")
                eligible = (reply.get("is_bot") is True and actor == job["bot_id"]
                            or reply.get("is_bot") is False and isinstance(actor, int)
                            and route.allows_tg_user(actor))
                if mapped is None and eligible and now < job["created_at"] + REVERSE_REPLY_WAIT_MS:
                    return None
                self.store.relations.resolve_reverse_reply(job["id"], mapped)
            else:
                reply = None
            rate = self.cfg.ratelimit["qq_per_group_per_min"]
            self._write_one("UPDATE qq_reverse_groups SET ready_at = ? WHERE group_id = ?",
                            (now + (60_000 + rate - 1) // rate, group))
            self._write_one("""
                UPDATE qq_reverse_jobs SET state = 'sending', reason = NULL, attempts = attempts + 1,
                    revision = revision + 1, updated_at = ? WHERE id = ?
            """, (now, job["id"]))
            return self.db.execute("SELECT * FROM qq_reverse_jobs WHERE id = ?", (job["id"],)).fetchone(), reply, mapped

    async def step(self, group):
        if group not in self.groups or not self.onebot.send_available:
            return False
        started = self._start(group)
        if started is None:
            return False
        job, context, mapped = started
        segments = []
        body = job["body"]
        if mapped is not None:
            segments.append({"type": "reply", "data": {"id": str(mapped["qq_message_id"])}})
        elif context is not None:
            body = qq_reply_fallback(body, context, self.cfg.max_text)
        segments.append({"type": "text", "data": {"text": body}})
        params = {"group_id": group, "message": segments}
        try:
            reply = await self.onebot.call("send_group_msg", params)
        except asyncio.CancelledError:
            self._finish(job, "uncertain", "collector_shutdown")
            raise
        except OneBotUnavailable:
            self._finish(job, "pending", "qq_offline")
        except TimeoutError:
            self._finish(job, "uncertain", "qq_timeout")
        except (OSError, aiohttp.ClientError, RuntimeError):
            self._finish(job, "uncertain", "qq_transport")
        else:
            if isinstance(reply, dict):
                raw = reply.get("data")
                data = raw if isinstance(raw, dict) else {}
                LOG.info("send_group_msg 返回 job=%s group=%s status=%s retcode=%s message_id=%s data=%s",
                         job["id"], group, _brief(reply.get("status")), _brief(reply.get("retcode")),
                         _brief(data.get("message_id")), type(raw).__name__)
                if LOG.isEnabledFor(logging.DEBUG):
                    LOG.debug("send_group_msg 原文 job=%s group=%s %s", job["id"], group,
                              json.dumps(reply, ensure_ascii=False)[:1200])
            else:
                LOG.warning("send_group_msg 返回非对象 job=%s group=%s %s", job["id"], group, _brief(reply, 400))
            state, reason, message_id = _qq_result(reply, group)
            try:
                self._finish(job, state, reason, message_id)
            except sqlite3.IntegrityError as exc:
                # 单写者模型下这属于不变量被破坏（revision 被改、触发器拒绝等）：宁可让进程
                # 由 systemd 重启，也不要吞掉之后把状态记错；job 停在 sending 会继续占住该组。
                LOG.error("落库失败 job=%s group=%s：%s", job["id"], group, exc)
                raise
        return True

    def _finish(self, job, state, reason, message_id=None):
        now = self.clock()
        with self.store.transaction():
            if state == "confirmed" and message_id is not None:
                if self.db.execute("SELECT 1 FROM msg_map WHERE group_id = ? AND qq_message_id = ?",
                                   (job["group_id"], message_id)).fetchone() is not None:
                    # LLBot 连续发送时偶尔把上一条的 message_id 再回一次（实测 06:17 两条连发，
                    # 第二条返回了第一条的 id）。发送本身 retcode 0、消息也确实进了群，
                    # 只是拿不到它自己的 id：按「已确认但无映射」落库，不暂停整组。
                    LOG.warning("message_id %s 已属于既有 scene，job=%s group=%s 记为 confirmed（无映射）",
                                message_id, job["id"], job["group_id"])
                    reason, message_id = "mapping_conflict", None
                else:
                    self.store.set_msg_map(job["group_id"], message_id, job["tg_chat_id"], job["tg_message_id"],
                                           job["tg_topic_id"] or None, relation="reverse")
            self._record(job, state, reason, now, message_id)
            if reason == "mapping_conflict":
                recent = self.db.execute("""
                    SELECT state, reason FROM qq_reverse_jobs WHERE group_id = ? ORDER BY id DESC LIMIT 3
                """, (job["group_id"],)).fetchall()
                if len(recent) == 3 and all(
                        (row["state"], row["reason"]) == ("confirmed", "mapping_conflict") for row in recent):
                    LOG.error("连续 3 条 mapping_conflict（group=%s）：LLBot 可能在复用旧 message_id，"
                              "这几条可能并未真正进群，请核对最近三条", job["group_id"])

    def _record(self, job, state, reason, now, message_id=None):
        attempts, throttles = job["attempts"], job["throttle_count"]
        group = job["group_id"]
        if reason == "qq_offline":
            attempts -= 1
        if reason == "qq_throttled":
            throttles += 1
            self._write_one("UPDATE qq_reverse_groups SET ready_at = max(ready_at, ?) WHERE group_id = ?",
                            (now + retry_delay(throttles), group))
            if throttles > self.cfg.outbox["max_retry"]:
                state, reason = "rejected", "qq_retry_exhausted"
        if state == "uncertain":
            self._write_one("""
                UPDATE qq_reverse_groups SET paused_reason = ?, revision = revision + 1 WHERE group_id = ?
            """, (reason, group))
        self._write_one("""
            UPDATE qq_reverse_jobs SET state = ?, reason = ?, updated_at = ?, qq_message_id = ?, attempts = ?,
                throttle_count = ?, revision = revision + 1
            WHERE id = ? AND state = 'sending' AND revision = ?
        """, (state, reason, now, message_id, attempts, throttles, job["id"], job["revision"]))

    def request(self, request):
        op = request.get("op")
        if op == "reverse-status":
            if request.keys() == {"op", "job"} and valid_int(request["job"]):
                return {"job": self._status_job(request["job"])}
            if request.keys() == {"op"} or request.keys() == {"op", "group"} and valid_int(request["group"]):
                return self._status(request.get("group"))
        scope = {"op", "group", "bot_id", "revision"}
        if (op in ("reverse-pause", "reverse-resume", "reverse-retry", "reverse-close")
                and request.keys() == (scope if op in ("reverse-pause", "reverse-resume") else scope | {"job"})
                and valid_int(request["group"]) and valid_int(request["bot_id"])
                and valid_int(request["revision"], minimum=0) and valid_int(request.get("job", 1))):
            return self._operate(op, request)
        raise ReverseError("invalid_reverse_request")

    def _status_job(self, job):
        result = self.db.execute("""
            SELECT j.id, j.group_id, j.bot_id, j.epoch, j.update_id, j.tg_chat_id, j.tg_topic_id, j.tg_message_id,
                j.state, j.reason, j.attempts, j.manual_retry, j.revision, j.qq_message_id, j.created_at, j.updated_at,
                r.archive_key AS archive_id
            FROM qq_reverse_jobs AS j LEFT JOIN qq_reverse_replies AS r ON r.job_id = j.id WHERE j.id = ?
        """, (job,)).fetchone()
        if result is None:
            raise ReverseError("reverse_job_not_found")
        return dict(result)

    def _status(self, group):
        poll = self.db.execute("""
            SELECT bot_id, epoch, pending_offset, acknowledged_offset, observed_at, fresh_after FROM tg_reverse_poll
        """).fetchone()
        gate = self.db.execute("""
            SELECT gate.*, route.activated_after FROM qq_reverse_groups AS gate
            LEFT JOIN tg_reverse_routes AS route USING (group_id) WHERE group_id = ?
        """, (group,)).fetchone()
        counts = self.db.execute("""
            SELECT state, count(*) AS total FROM qq_reverse_jobs WHERE (? IS NULL OR group_id = ?) GROUP BY state
        """, (group, group)).fetchall()
        jobs = self.db.execute("""
            SELECT id FROM qq_reverse_jobs WHERE (? IS NULL OR group_id = ?) ORDER BY id DESC LIMIT ?
        """, (group, group, STATUS_LIMIT)).fetchall()
        unmapped = self.db.execute("""
            SELECT count(*) FROM qq_reverse_jobs
            WHERE state = 'confirmed' AND reason = 'mapping_conflict' AND (? IS NULL OR group_id = ?)
        """, (group, group)).fetchone()[0]
        streak = 0
        for row in self.db.execute("""
                SELECT state, reason FROM qq_reverse_jobs WHERE (? IS NULL OR group_id = ?)
                ORDER BY id DESC LIMIT ?
        """, (group, group, 3)).fetchall():
            if (row["state"], row["reason"]) != ("confirmed", "mapping_conflict"):
                break
            streak += 1
        return {"active": bool(self.groups) if group is None else group in self.groups,
                "bot_id": self.store.egress.bot(), "configured_bot_id": self.cfg.tg_bot_id,
                "qq_available": self.onebot.send_available if self.groups else None,
                "poll": dict(poll) if poll is not None else None, "gate": dict(gate) if gate is not None else None,
                "counts": {row["state"]: row["total"] for row in counts},
                "unmapped": {"total": unmapped, "consecutive": streak},
                "recent": [self._status_job(row["id"]) for row in jobs]}

    def _operate(self, op, request):
        group, bot, revision = request["group"], request["bot_id"], request["revision"]
        if bot != self.store.egress.bot():
            raise ReverseError("reverse_account_mismatch")
        if op != "reverse-close" and (group not in self.groups or self.cfg.tg_bot_id not in (0, bot)):
            raise ReverseError("inactive_policy")
        with self.store.transaction():
            if op in ("reverse-pause", "reverse-resume"):
                gate = self.db.execute("SELECT * FROM qq_reverse_groups WHERE group_id = ?", (group,)).fetchone()
                pause = op == "reverse-pause"
                if gate is None or gate["revision"] != revision or pause != (gate["paused_reason"] is None):
                    raise ReverseError("reverse_gate_changed")
                self._write_one("""
                    UPDATE qq_reverse_groups SET paused_reason = ?, revision = revision + 1 WHERE group_id = ?
                """, ("operator_pause" if pause else None, group))
                return {"group_id": group, "revision": revision + 1, "paused": pause}
            job = self.db.execute("SELECT * FROM qq_reverse_jobs WHERE id = ?", (request["job"],)).fetchone()
            if job is None or (job["group_id"], job["bot_id"], job["revision"]) != (group, bot, revision):
                raise ReverseError("reverse_job_changed")
            if op == "reverse-close" and job["state"] == "uncertain":
                self._write_one("""
                    UPDATE qq_reverse_jobs SET state = 'closed', updated_at = ?, revision = revision + 1 WHERE id = ?
                """, (self.clock(), job["id"]))
            elif op == "reverse-retry" and self._can_retry(job):
                self._write_one("""
                    UPDATE qq_reverse_jobs SET state = 'pending', reason = 'operator_retry', throttle_count = 0,
                        manual_retry = 1, updated_at = ?, revision = revision + 1 WHERE id = ?
                """, (self.clock(), job["id"]))
            else:
                raise ReverseError("reverse_recovery_blocked")
            return {"job": self._status_job(job["id"])}

    def _can_retry(self, job):
        if (job["state"] != "rejected" or job["reason"] != "qq_retry_exhausted" or job["manual_retry"]
                or not self._authorized(job)
                or self.store.msg_map_by_tg(job["tg_chat_id"], job["tg_message_id"]) is not None):
            return False
        if self.db.execute("SELECT count(*) FROM qq_reverse_jobs WHERE state IN ('pending', 'sending')"
                           ).fetchone()[0] >= QUEUE_LIMIT:
            raise ReverseError("queue_full")
        return True
