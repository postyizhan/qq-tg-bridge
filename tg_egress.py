"""Collector-owned Telegram leases, rate budgets, and delivery audit."""
from __future__ import annotations

import json
import logging
import math
import random
import sqlite3
import uuid
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from storage import Storage

LOG = logging.getLogger("tg_egress")
MAX_INT = 2**63 - 1
RELATIONS = {"send_anchor": "anchor", "send_part": "part", "send_media": "media", "send_recall": "recall"}
SEND_KINDS = str(tuple(RELATIONS))
LOCAL_ERRORS = {"mirror_unsupported", "original_missing", "original_corrupt", "tg_payload_limit"}
SAVED_ERRORS = {"invalid_outbox_payload", "invalid_saved_route", "dependency_failed",
                "legacy_original_missing", "anchor_missing", "recall_deadline"}
UNKNOWN_ERRORS = {"delivery_unconfirmed", "invalid_tg_response", "tg_transport_error",
                  "tg_mapping_conflict", "TimeoutError"}
RETRY_ERRORS = {"tg_connect_error", "tg_redirect", "tg_preflight_timeout"}
CHAT_PAUSES = {"telegram_http_403", "permissions_disabled", "migration_required"}
SENDER_ERRORS = LOCAL_ERRORS | CHAT_PAUSES | {
    "tg_connect_error", "tg_redirect", "tg_transport_error", "invalid_tg_response", "TimeoutError",
}
RETRY_ACTIONS = {"retry", "unknown", "throttle"}
MIRROR_WORK = f"""(kind IN {SEND_KINDS} OR
    (kind = 'fetch_qq_image' AND CASE WHEN json_valid(payload_json)
        THEN json_type(payload_json, '$.send_after') = 'integer'
          OR json_type(payload_json, '$.defer_anchor') = 'true' END) OR
    (kind = 'expand_qq_forward' AND CASE WHEN json_valid(payload_json)
        THEN json_type(payload_json, '$.defer_anchor') = 'true' END))"""

_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS tg_egress_account (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        bot_id INTEGER NOT NULL CHECK (bot_id > 0)
    )""",
    """CREATE TABLE IF NOT EXISTS tg_egress_leases (
        outbox_id INTEGER PRIMARY KEY REFERENCES outbox(id),
        owner TEXT NOT NULL UNIQUE,
        bot_id INTEGER CHECK (bot_id > 0),
        chat_id INTEGER NOT NULL,
        priority INTEGER NOT NULL CHECK (priority IN (0, 1)),
        units INTEGER NOT NULL CHECK (units > 0),
        expires_at INTEGER NOT NULL,
        started_at INTEGER,
        max_retry INTEGER NOT NULL CHECK (max_retry >= 0),
        CHECK (started_at IS NULL OR (bot_id IS NOT NULL AND chat_id <> 0))
    )""",
    """CREATE TABLE IF NOT EXISTS tg_egress_spend (
        id INTEGER PRIMARY KEY,
        bot_id INTEGER NOT NULL CHECK (bot_id > 0),
        chat_id INTEGER NOT NULL CHECK (chat_id <> 0),
        priority INTEGER NOT NULL CHECK (priority IN (0, 1)),
        units INTEGER NOT NULL CHECK (units > 0),
        started_at INTEGER NOT NULL
    )""",
    """CREATE INDEX IF NOT EXISTS tg_egress_spend_time ON tg_egress_spend(started_at)""",
    """CREATE TABLE IF NOT EXISTS tg_egress_events (
        id INTEGER PRIMARY KEY,
        outbox_id INTEGER REFERENCES outbox(id),
        bot_id INTEGER,
        chat_id INTEGER NOT NULL,
        occurred_at INTEGER NOT NULL,
        action TEXT NOT NULL CHECK (action IN ('unknown', 'retry', 'throttle', 'pause', 'failed',
                                               'fallback', 'resume', 'expedite', 'requeue')),
        reason TEXT NOT NULL,
        attempt INTEGER,
        not_before INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE INDEX IF NOT EXISTS tg_egress_job_events ON tg_egress_events(outbox_id, id)""",
    """CREATE INDEX IF NOT EXISTS tg_egress_unknown ON tg_egress_events(chat_id, id) WHERE action = 'unknown'""",
    """CREATE TABLE IF NOT EXISTS tg_egress_gates (
        bot_id INTEGER NOT NULL CHECK (bot_id > 0),
        chat_id INTEGER NOT NULL,
        cooldown_until INTEGER NOT NULL DEFAULT 0 CHECK (cooldown_until >= 0),
        pause_event INTEGER REFERENCES tg_egress_events(id),
        PRIMARY KEY (bot_id, chat_id)
    )""",
    """CREATE TABLE IF NOT EXISTS tg_egress_warnings (
        kind TEXT PRIMARY KEY,
        active INTEGER NOT NULL CHECK (active IN (0, 1)),
        changed_at INTEGER NOT NULL
    )""",
)

_READY = f"""
WITH usage AS (
    SELECT chat_id, priority, units, started_at FROM tg_egress_spend
    WHERE bot_id = :bot AND started_at > :minute
    UNION ALL
    SELECT chat_id, priority, units, started_at FROM tg_egress_leases
    WHERE bot_id = :bot AND started_at IS NULL
), bot_usage AS (
    SELECT coalesce(sum(units), 0) AS total,
           coalesce(sum(units) FILTER (WHERE priority = 1), 0) AS history
    FROM usage WHERE started_at IS NULL OR started_at > :second
), chat_usage AS (
    SELECT chat_id, sum(units) AS total FROM usage GROUP BY chat_id
), candidates AS (
    SELECT job.*, route.group_id, route.tg_chat_id AS chat_id, parent.state AS dependency_state,
           CASE WHEN json_valid(job.payload_json)
             THEN json_type(job.payload_json, '$.simulation_only') IS 'true' ELSE 0 END AS simulated,
           CASE WHEN job.kind = 'send_media' AND json_valid(job.payload_json) THEN
             max(1, min(10, coalesce(json_array_length(job.payload_json, '$.media_ids'), 0)))
             WHEN job.kind = 'send_anchor' AND json_valid(job.payload_json)
               AND NOT EXISTS (
                   SELECT 1 FROM tg_egress_events AS ev
                   WHERE ev.outbox_id = job.id AND ev.action = 'fallback'
               ) THEN
             max(1, min(10, coalesce(json_array_length(job.payload_json, '$.media_ids'), 0)))
             ELSE 1 END AS item_count,
           route.group_id IN (SELECT value FROM json_each(:groups)) AS own_group
    FROM outbox AS job JOIN routes AS route ON route.id = job.route_id
    LEFT JOIN outbox AS parent ON parent.id = job.depends_on
    WHERE job.kind IN {SEND_KINDS} AND job.state = 'pending' AND job.next_attempt_at <= :now
      AND (job.depends_on IS NULL OR parent.state IN ('done', 'dead'))
      AND (own_group OR (job.priority = 0 AND route.group_id IN (SELECT value FROM json_each(:peers))))
), counted AS (
    SELECT *, CASE WHEN attempts = 0 THEN min(item_count, :global_limit, :chat_limit,
                 CASE WHEN priority = 1 THEN :history_limit ELSE 10 END) ELSE item_count END AS units
    FROM candidates
)
SELECT job.* FROM counted AS job CROSS JOIN bot_usage
LEFT JOIN chat_usage AS chat ON chat.chat_id = job.chat_id
LEFT JOIN tg_egress_gates AS bot_gate ON bot_gate.bot_id = :bot AND bot_gate.chat_id = 0
LEFT JOIN tg_egress_gates AS chat_gate ON chat_gate.bot_id = :bot AND chat_gate.chat_id = job.chat_id
WHERE (job.simulated AND job.own_group) OR (
    NOT job.simulated AND :bot IS NOT NULL
    AND bot_usage.total + job.units <= :global_limit AND coalesce(chat.total, 0) + job.units <= :chat_limit
    AND (job.priority = 0 OR bot_usage.history + job.units <= :history_limit)
    AND bot_gate.pause_event IS NULL AND chat_gate.pause_event IS NULL
    AND coalesce(bot_gate.cooldown_until, 0) <= :now AND coalesce(chat_gate.cooldown_until, 0) <= :now
)
ORDER BY job.priority, job.own_group DESC, job.id LIMIT 1
"""


def valid_int(value, minimum=1):
    return type(value) is int and minimum <= value <= MAX_INT


def media_ids(payload):
    if not isinstance(payload, dict):
        return []
    if "media_ids" not in payload:
        media_id = payload.get("media_id")
        return [media_id] if valid_int(media_id) else []
    items = payload["media_ids"]
    if (not isinstance(items, list) or not 2 <= len(items) <= 10 or "media_id" in payload
            or not all(valid_int(item) for item in items) or len(set(items)) != len(items)):
        return []
    return items


def media_selection(ids):
    return {"media_id": ids[0]} if len(ids) == 1 else {"media_ids": ids}


def album_cap(cfg, priority):
    limits = cfg.ratelimit
    return min(10, limits["tg_global_per_sec"], limits["tg_per_chat_per_min"],
               limits["tg_history_per_sec"] if priority else 10)


def token_bot_id(token):
    if isinstance(token, str):
        prefix, _, secret = token.partition(":")
        if secret and 0 < len(prefix) <= 19 and prefix.isascii() and prefix.isdecimal():
            bot = int(prefix)
            if valid_int(bot):
                return bot
    return None


def settings_problem(cfg):
    for label, value, minimum, maximum in (
        ("tg_bot_id", cfg.tg_bot_id, 0, MAX_INT),
        ("ratelimit.tg_global_per_sec", cfg.ratelimit["tg_global_per_sec"], 1, MAX_INT),
        ("ratelimit.tg_per_chat_per_min", cfg.ratelimit["tg_per_chat_per_min"], 1, MAX_INT),
        ("ratelimit.tg_history_per_sec", cfg.ratelimit["tg_history_per_sec"], 1, MAX_INT),
        ("outbox.max_retry", cfg.outbox["max_retry"], 0, MAX_INT - 1),
        ("outbox.max_backlog", cfg.outbox["max_backlog"], 1, MAX_INT),
        ("outbox.late_after_seconds", cfg.outbox["late_after_seconds"], 1, MAX_INT // 1000),
    ):
        if type(value) is not int or not minimum <= value <= maximum:
            return f"{label} 必须是 {minimum} 到 {maximum} 的整数"
    return None


def retry_after_ms(value):
    if type(value) in (int, float) and 0 < value <= MAX_INT // 1000:
        delay = math.ceil(value * 1000)
        if valid_int(delay):
            return delay
    return None


def retry_delay(attempt):
    delay = min(2 ** min(max(0, attempt - 1), 9), 300) * 1000
    return delay + random.randint(0, min(250, 300_000 - delay))


def status_code(error):
    if isinstance(error, str) and error.startswith("telegram_http_"):
        suffix = error.removeprefix("telegram_http_")
        if len(suffix) == 3 and suffix.isascii() and suffix.isdecimal() and 400 <= int(suffix) <= 599:
            return int(suffix)
    return None


def reportable_error(error):
    return (error if status_code(error) is not None or error in
            LOCAL_ERRORS | SAVED_ERRORS | UNKNOWN_ERRORS | RETRY_ERRORS | CHAT_PAUSES | {"dry_run", "mirror_disabled"}
            else None)


class TelegramEgress:
    def __init__(self, store: Storage):
        self.store = store
        self.db = store.db

    def setup(self):
        with self.store.transaction():
            for statement in _SCHEMA:
                self.db.execute(statement)

    def bot(self):
        row = self.db.execute("SELECT bot_id FROM tg_egress_account WHERE singleton = 1").fetchone()
        return row[0] if row is not None else None

    def bind(self, bot_id, configured):
        if not valid_int(bot_id) or (configured and configured != bot_id):
            return False
        active = self.bot()
        if active is None:
            self._write_one("INSERT INTO tg_egress_account VALUES (1, ?)", (bot_id,))
            return True
        return active == bot_id

    def claim(self, groups, peers, bot_id, cfg, now, lease_ms):
        if not groups or self.store.restore_held:
            return None
        with self.store.transaction():
            self.prune(now)
            if bot_id is not None and bot_id != self.bot():
                return None
            job = self.db.execute(_READY, {
                "groups": json.dumps(groups), "peers": json.dumps(peers), "bot": bot_id, "now": now,
                "minute": now - 60_000, "second": now - 1000,
                "global_limit": cfg.ratelimit["tg_global_per_sec"], "chat_limit": cfg.ratelimit["tg_per_chat_per_min"],
                "history_limit": cfg.ratelimit["tg_history_per_sec"],
            }).fetchone()
            if job is None or not job["own_group"]:
                return None
            job = dict(job)
            units = job["item_count"] if job["simulated"] else job["units"]
            if units < job["item_count"]:
                self._split_unstarted_album(job, units)
            owner = uuid.uuid4().hex
            self._write_one("UPDATE outbox SET state = 'inflight', owner = ? WHERE id = ? AND state = 'pending'",
                            (owner, job["id"]))
            self._write_one("""
                INSERT INTO tg_egress_leases(outbox_id, owner, bot_id, chat_id, priority, units, expires_at, max_retry)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (job["id"], owner, None if job["simulated"] else bot_id, job["chat_id"], job["priority"],
                  units, now + lease_ms, cfg.outbox["max_retry"]))
            return job | {"owner": owner}

    def _split_unstarted_album(self, job, units):
        try:
            payload = json.loads(job["payload_json"])
        except (ValueError, RecursionError):
            return
        ids = media_ids(payload)
        if not ids:
            return
        del payload["media_ids"]
        first = payload | media_selection(ids[:units])
        job["payload_json"] = json.dumps(first)
        self.store.set_outbox_payload(job["id"], first)
        if job["kind"] == "send_anchor":
            # 相册锚拆分：首片保留 caption，溢出片转为无 caption 的 send_media 并回复首片锚
            overflow_base = {
                k: v for k, v in payload.items()
                if k not in ("caption", "parse_mode", "fallback_text", "fallback_parse_mode", "_text_projected")
            }
            overflow_depends = job["id"]
        else:
            overflow_base = payload
            overflow_depends = job["depends_on"]
        for index in range(units, len(ids), units):
            self.store.enqueue("send_media", overflow_base | media_selection(ids[index:index + units]),
                               priority=job["priority"], message_id=job["message_id"], depends_on=overflow_depends)

    def prune(self, now):
        self.db.execute("DELETE FROM tg_egress_spend WHERE started_at <= ?", (now - 60_000,))

    def _write_one(self, sql, params):
        cursor = self.db.execute(sql, params)
        if cursor.rowcount != 1:
            raise sqlite3.IntegrityError("Telegram state update did not affect one row")
        return cursor.lastrowid

    def gate(self, bot_id, chat_id):
        row = self.db.execute("""
            SELECT gate.cooldown_until, gate.pause_event, event.reason AS pause_reason, event.occurred_at AS paused_at
            FROM tg_egress_gates AS gate LEFT JOIN tg_egress_events AS event ON event.id = gate.pause_event
            WHERE gate.bot_id = ? AND gate.chat_id = ?
        """, (bot_id, chat_id)).fetchone()
        return dict(row) if row else dict(cooldown_until=0, pause_event=None, pause_reason=None, paused_at=None)

    def held(self, job):
        return self.db.execute("""
            SELECT lease.*, job.attempts, job.kind, job.message_id, job.next_attempt_at
            FROM tg_egress_leases AS lease JOIN outbox AS job ON job.id = lease.outbox_id
            WHERE job.id = ? AND job.state = 'inflight' AND job.owner = ? AND lease.owner = job.owner
        """, (job["id"], job["owner"])).fetchone()

    def start(self, job, now):
        with self.store.transaction():
            lease = self.held(job)
            if lease is None or lease["bot_id"] is None or lease["started_at"] is not None:
                return False
            blocked = self.db.execute("""
                SELECT 1 FROM tg_egress_gates WHERE bot_id = ? AND chat_id IN (0, ?)
                AND (cooldown_until > ? OR pause_event IS NOT NULL)
            """, (lease["bot_id"], lease["chat_id"], now)).fetchone()
            if blocked or now >= lease["expires_at"]:
                self._release_unstarted(lease)
                return False
            self._write_one("UPDATE tg_egress_leases SET started_at = ? WHERE owner = ?", (now, lease["owner"]))
            self._count_attempt(lease)
            self._write_one("""
                INSERT INTO tg_egress_spend(bot_id, chat_id, priority, units, started_at) VALUES (?, ?, ?, ?, ?)
            """, (lease["bot_id"], lease["chat_id"], lease["priority"], lease["units"], now))
            return True

    def _count_attempt(self, lease):
        self._write_one("UPDATE outbox SET attempts = attempts + 1 WHERE id = ? AND owner = ?",
                        (lease["outbox_id"], lease["owner"]))

    def _event(self, now, action, reason, *, bot, chat, job=None, attempt=None, not_before=0):
        return self._write_one("""
            INSERT INTO tg_egress_events(outbox_id, bot_id, chat_id, occurred_at, action, reason, attempt, not_before)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (job, bot, chat, now, action, reason, attempt, not_before))

    def used_action(self, job_id, action):
        return self.db.execute("""
            SELECT 1 FROM tg_egress_events WHERE outbox_id = ? AND action = ? LIMIT 1
        """, (job_id, action)).fetchone() is not None

    def action_count(self, job_id, action):
        return self.db.execute("""
            SELECT count(*) FROM tg_egress_events WHERE outbox_id = ? AND action = ?
        """, (job_id, action)).fetchone()[0]

    def last_action_reason(self, job_id, action):
        row = self.db.execute("""
            SELECT reason FROM tg_egress_events WHERE outbox_id = ? AND action = ? ORDER BY id DESC LIMIT 1
        """, (job_id, action)).fetchone()
        return row["reason"] if row is not None else None

    def _close(self, lease, state, reason, due=0):
        if not self.store._finish(lease["outbox_id"], state, reason, lease["owner"], due):
            raise sqlite3.IntegrityError("Telegram lease did not update outbox state")
        self._drop_lease(lease)

    def _drop_lease(self, lease):
        self._write_one("DELETE FROM tg_egress_leases WHERE owner = ?", (lease["owner"],))

    def _release_unstarted(self, lease):
        self._write_one("UPDATE outbox SET state = 'pending', owner = NULL WHERE id = ? AND owner = ?",
                        (lease["outbox_id"], lease["owner"]))
        self._drop_lease(lease)

    def confirm(self, job, now, *, simulated, record_mapping):
        with self.store.transaction():
            lease = self.held(job)
            if lease is None or now >= lease["expires_at"]:
                return False
            if simulated != (lease["bot_id"] is None) or (not simulated and lease["started_at"] is None):
                raise ValueError("invalid confirmation for lease")
            self._close(lease, "done", "dry_run" if simulated else None)
            if not simulated:
                record_mapping()
            return True

    def fail(self, job, now, error, *, method=None, delay=None, preparing=False):
        with self.store.transaction():
            lease = self.held(job)
            if lease is None or now >= lease["expires_at"]:
                return False
            if lease["started_at"] is None:
                if not preparing and error == "TimeoutError":
                    error = "tg_preflight_timeout"
                    self._count_attempt(lease)
                    lease = self.held(job)
                elif error not in (SAVED_ERRORS | LOCAL_ERRORS if preparing else LOCAL_ERRORS):
                    raise ValueError("invalid result before start")
            elif error in LOCAL_ERRORS | SAVED_ERRORS:
                raise ValueError("local result after start")
            self._failure(lease, now, error, method=method, delay=delay)
        return True

    def _failure(self, lease, now, error, *, method=None, delay=None, hold_until=0):
        job, attempts = lease["outbox_id"], lease["attempts"]
        bot, chat = lease["bot_id"], lease["chat_id"]
        status = status_code(error)
        state, due = "pending", 0
        action = "failed"
        fallback_count = self.action_count(job, "fallback")
        if error == "telegram_http_401" or error in CHAT_PAUSES:
            action = "pause"
        elif status == 429:
            action = "throttle"
        elif error in UNKNOWN_ERRORS or status == 408 or (status is not None and status >= 500):
            action = "unknown"
        elif error in RETRY_ERRORS:
            action = "retry"
        elif (
            (lease["kind"] == "send_anchor" and fallback_count < 2 and (
                (method in ("sendPhoto", "sendMediaGroup", "sendVideo", "sendDocument") and status in (400, 413))
                or error in LOCAL_ERRORS
            ))
            or (fallback_count == 0 and method == "sendPhoto" and status in (400, 413))
        ):
            action = "fallback"
        if action in RETRY_ACTIONS:
            due = min(MAX_INT, now + (delay if delay is not None else retry_delay(attempts)))
            due = max(due, hold_until)
            if (attempts > lease["max_retry"] or self.used_action(job, "requeue")
                    or (lease["kind"] == "send_recall" and action == "unknown")):
                state = "dead"
        elif action == "failed":
            state = "dead"
        event = self._event(now, action, error, bot=bot, chat=chat, job=job, attempt=attempts,
                            not_before=due if action == "throttle" else hold_until)
        if action == "pause":
            self._write_one("""
                INSERT INTO tg_egress_gates(bot_id, chat_id, pause_event) VALUES (?, ?, ?)
                ON CONFLICT(bot_id, chat_id) DO UPDATE SET pause_event = excluded.pause_event
            """, (bot, 0 if status == 401 else chat, event))
        if action == "throttle":
            # Bot API retry_after does not identify which rate limit was hit.
            self._write_one("""
                INSERT INTO tg_egress_gates(bot_id, chat_id, cooldown_until) VALUES (?, 0, ?)
                ON CONFLICT(bot_id, chat_id) DO UPDATE SET cooldown_until = max(cooldown_until, excluded.cooldown_until)
            """, (bot, due))
        self._close(lease, state, error, due if state == "pending" else 0)
        text_fallback = (
            action == "fallback"
            and lease["kind"] == "send_anchor"
            and (
                error in LOCAL_ERRORS
                or method in ("sendMediaGroup", "sendVideo", "sendDocument")
                or fallback_count >= 1
            )
        )
        if (state == "dead" and lease["kind"] in ("send_media", "send_anchor")) or text_fallback:
            if error == "legacy_original_missing":
                self.store.set_outbox_payload(job, {})
                self.store.add_image_status(lease["message_id"], f"TG 图片未发送 {error}")
            else:
                saved = self.db.execute("SELECT payload_json FROM outbox WHERE id = ?", (job,)).fetchone()[0]
                try:
                    originals = media_ids(json.loads(saved))
                except (ValueError, RecursionError):
                    originals = []
                for media_id in originals:
                    media = self.store.get_media(media_id, lease["message_id"])
                    if media is not None:
                        self.store.note_media_mirror(media, error)

    def abandon(self, job, now, *, expired=False, collector_exit=False):
        with self.store.transaction():
            lease = self.held(job)
            if lease is None:
                return
            if lease["started_at"] is None:
                self._release_unstarted(lease)
            else:
                self._failure(lease, now, "delivery_unconfirmed",
                              hold_until=lease["expires_at"] if collector_exit else 0)
        if lease["started_at"] is not None or expired:
            LOG.warning("TG 待发任务 %s 租约结束（%s）", job["id"],
                        "delivery_unconfirmed" if lease["started_at"] is not None else "claim_expired")

    def recover(self, now, *, group=None, kinds=None, restart=False):
        kind_filter = json.dumps(kinds) if kinds is not None else None
        with self.store.transaction():
            jobs = self.db.execute("""
                SELECT job.id, lease.owner FROM tg_egress_leases AS lease
                JOIN outbox AS job ON job.id = lease.outbox_id JOIN routes AS route ON route.id = job.route_id
                WHERE (? IS NULL OR route.group_id = ?)
                  AND (? IS NULL OR job.kind IN (SELECT value FROM json_each(?)))
            """, (group, group, kind_filter, kind_filter)).fetchall()
            unknown = 0
            for job in jobs:
                lease = self.held(job)
                if lease is None:
                    self.db.execute("DELETE FROM tg_egress_leases WHERE owner = ?", (job["owner"],))
                elif lease["started_at"] is None:
                    self._release_unstarted(lease)
                else:
                    deadline = lease["expires_at"] if restart else 0
                    self._failure(lease, now, "delivery_unconfirmed", hold_until=deadline)
                    unknown += 1
        if unknown:
            LOG.warning("TG 恢复了 %s 项未确认的投递尝试", unknown)

    def backlog(self, now):
        counts = {lane: {"count": 0, "oldest_age_ms": None} for lane in ("realtime", "history")}
        for priority, count, oldest in self.db.execute(f"""
            SELECT priority, count(*), min(created_at) FROM outbox
            WHERE state IN ('pending', 'inflight') AND {MIRROR_WORK} GROUP BY priority
        """):
            lane = "history" if priority else "realtime"
            counts[lane] = {"count": count, "oldest_age_ms": max(0, now - oldest)}
        return counts

    def backlog_at_least(self, limit):
        return self.db.execute(f"""
            SELECT 1 FROM outbox WHERE state IN ('pending', 'inflight') AND {MIRROR_WORK}
            LIMIT 1 OFFSET ?
        """, (limit - 1,)).fetchone() is not None

    def warnings(self):
        return [dict(row) | {"active": bool(row["active"])} for row in self.db.execute(
            "SELECT * FROM tg_egress_warnings ORDER BY kind")]

    def check_warnings(self, now, max_backlog, late_after_ms):
        lanes = self.backlog(now)
        totals = {kind: lane["oldest_age_ms"] or 0 for kind, lane in lanes.items()}
        count = sum(lane["count"] for lane in lanes.values())
        checks = [("backlog", count, max_backlog),
                  ("late_realtime", totals["realtime"], late_after_ms),
                  ("late_history", totals["history"], late_after_ms)]
        previous = {row["kind"]: row["active"] for row in self.warnings()}
        changes = [(kind, value, limit, value >= limit) for kind, value, limit in checks
                   if (value >= limit) != previous.get(kind, False)]
        if not changes:
            return
        with self.store.transaction():
            self.db.executemany("""
                INSERT INTO tg_egress_warnings(kind, active, changed_at) VALUES (?, ?, ?)
                ON CONFLICT(kind) DO UPDATE SET active = excluded.active, changed_at = excluded.changed_at
            """, ((kind, active, now) for kind, _, _, active in changes))
        for kind, value, limit, active in changes:
            LOG.log(logging.WARNING if active else logging.INFO, "TG %s %s（%s/%s）",
                    kind, "达到阈值" if active else "恢复", value, limit)
