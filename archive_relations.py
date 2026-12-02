"""Collector-owned relations for QQ replies, recalls, and expanded forwards."""
from __future__ import annotations

import hashlib
import json
import uuid

import qq_content
from tg_egress import valid_int

FORWARD_EXPAND = "expand_qq_forward"
RECALL_WAIT_MS = 60_000
REVERSE_REPLY_WAIT_MS = 3_000
RECALL_SCAN_LIMIT = 32

_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS qq_replies (
        message_id INTEGER PRIMARY KEY REFERENCES messages(id),
        target_qq_id INTEGER,
        preview TEXT NOT NULL,
        reason TEXT,
        CHECK ((target_qq_id IS NULL) = (reason IS NOT NULL))
    )""",
    """CREATE TABLE IF NOT EXISTS qq_reverse_replies (
        job_id INTEGER PRIMARY KEY,
        archive_key TEXT NOT NULL UNIQUE,
        target_archive_key TEXT,
        target_qq_id INTEGER,
        preview TEXT NOT NULL,
        resolution TEXT NOT NULL DEFAULT 'pending' CHECK (resolution IN ('pending', 'native', 'text')),
        CHECK ((resolution = 'native') = (target_qq_id IS NOT NULL))
    )""",
    """CREATE INDEX IF NOT EXISTS qq_reverse_replies_target ON qq_reverse_replies(target_archive_key, job_id)""",
    """CREATE TABLE IF NOT EXISTS qq_recalls (
        id INTEGER PRIMARY KEY,
        archive_key TEXT NOT NULL UNIQUE,
        group_id INTEGER NOT NULL,
        qq_message_id INTEGER NOT NULL,
        route_id INTEGER NOT NULL REFERENCES routes(id),
        first_seen INTEGER NOT NULL,
        last_seen INTEGER NOT NULL,
        notice_count INTEGER NOT NULL,
        deadline INTEGER NOT NULL,
        next_check INTEGER NOT NULL,
        annotation_job INTEGER UNIQUE REFERENCES outbox(id),
        annotation_reason TEXT,
        UNIQUE (group_id, qq_message_id)
    )""",
    """CREATE INDEX IF NOT EXISTS qq_recalls_waiting ON qq_recalls(next_check, id)
        WHERE annotation_job IS NULL AND annotation_reason IS NULL""",
    """CREATE INDEX IF NOT EXISTS qq_recalls_queued ON qq_recalls(deadline, annotation_job)
        WHERE annotation_job IS NOT NULL AND annotation_reason IS NULL""",
    """CREATE TABLE IF NOT EXISTS qq_recall_notices (
        id INTEGER PRIMARY KEY,
        recall_id INTEGER NOT NULL REFERENCES qq_recalls(id),
        fingerprint TEXT NOT NULL,
        source_at INTEGER,
        sender_id INTEGER,
        operator_id INTEGER,
        reason TEXT NOT NULL,
        first_seen INTEGER NOT NULL,
        last_seen INTEGER NOT NULL,
        count INTEGER NOT NULL,
        UNIQUE (recall_id, fingerprint)
    )""",
    """CREATE INDEX IF NOT EXISTS qq_recall_notices_order ON qq_recall_notices(recall_id, id)""",
    """CREATE TABLE IF NOT EXISTS qq_forwards (
        id INTEGER PRIMARY KEY,
        archive_key TEXT NOT NULL UNIQUE,
        message_id INTEGER NOT NULL REFERENCES messages(id),
        ordinal INTEGER NOT NULL,
        job_id INTEGER UNIQUE REFERENCES outbox(id),
        state TEXT NOT NULL CHECK (state IN ('disabled', 'pending', 'expanded', 'partial', 'unsupported', 'failed')),
        reason TEXT,
        capability TEXT NOT NULL DEFAULT 'unknown' CHECK (capability IN ('unknown', 'supported', 'unsupported')),
        attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        verified_by TEXT CHECK (verified_by IS NULL OR verified_by IN ('response', 'request')),
        UNIQUE (message_id, ordinal)
    )""",
    """CREATE TABLE IF NOT EXISTS qq_forward_nodes (
        id INTEGER PRIMARY KEY,
        archive_key TEXT NOT NULL UNIQUE,
        forward_id INTEGER NOT NULL REFERENCES qq_forwards(id),
        parent_id INTEGER REFERENCES qq_forward_nodes(id),
        body TEXT NOT NULL,
        search_text TEXT NOT NULL,
        reason TEXT,
        sender_label TEXT,
        sender_id INTEGER
    )""",
    """CREATE INDEX IF NOT EXISTS qq_forward_nodes_order ON qq_forward_nodes(forward_id, id)""",
    """CREATE TABLE IF NOT EXISTS qq_forward_media (
        media_id INTEGER PRIMARY KEY REFERENCES media(id),
        forward_id INTEGER NOT NULL REFERENCES qq_forwards(id),
        node_id INTEGER NOT NULL REFERENCES qq_forward_nodes(id)
    )""",
    """CREATE INDEX IF NOT EXISTS qq_forward_media_node ON qq_forward_media(node_id, media_id)""",
)

CONFIRMED_TG = """
    FROM msg_map AS mm
    JOIN outbox AS o ON o.id = mm.outbox_id AND o.state = 'done' AND o.last_error IS NULL
        AND (o.kind = 'send_' || mm.relation OR (mm.relation = 'media' AND o.kind = 'send_anchor'))
    JOIN messages AS m ON m.id = o.message_id AND m.group_id = mm.group_id AND m.qq_message_id = mm.qq_message_id
        AND (m.route_id IS NULL OR m.route_id = o.route_id)
    JOIN routes AS r ON r.id = o.route_id AND r.group_id = mm.group_id AND r.tg_chat_id = mm.tg_chat_id
    WHERE mm.relation IN ('anchor', 'part', 'media', 'recall')
      AND coalesce(mm.tg_topic_id, 0) = CASE WHEN json_valid(r.topic_map) THEN
          CASE WHEN m.is_backfill THEN coalesce(json_extract(r.topic_map, '$.history'),
                                                json_extract(r.topic_map, '$.live'), 0)
               ELSE coalesce(json_extract(r.topic_map, '$.live'), 0) END END
"""

TELEGRAM_PROXY_FIELDS = {
    "forward_origin", "forward_from", "forward_from_chat", "forward_from_message_id", "forward_sender_name",
    "forward_signature", "forward_date", "is_automatic_forward", "sender_chat", "via_bot", "sender_business_bot",
    "business_connection_id", "is_from_offline", "author_signature",
}


def telegram_group_target(message):
    chat = message.get("chat")
    if (not isinstance(chat, dict) or chat.get("type") not in ("group", "supergroup")
            or not valid_int(chat.get("id"), minimum=-2**63) or chat["id"] >= 0):
        return None
    if "message_thread_id" in message:
        topic = message["message_thread_id"]
        if not valid_int(topic) or chat["type"] != "supergroup":
            return None
    elif message.get("is_topic_message"):
        return None
    else:
        topic = 0
    return chat["id"], topic


def telegram_reply_context(message, target):
    if "external_reply" in message or "reply_to_story" in message:
        return {"reason": "external_reply"}
    if "reply_to_message" not in message:
        return None
    parent = message["reply_to_message"]
    if (not isinstance(parent, dict) or telegram_group_target(parent) != target
            or not valid_int(parent.get("message_id")) or parent["message_id"] == message.get("message_id")):
        return {"reason": "other_reply_target"}
    context = {"message_id": parent["message_id"]}
    preview = message.get("quote")
    text = preview.get("text") if isinstance(preview, dict) else parent.get("text") or parent.get("caption")
    if isinstance(text, str) and (clean := qq_content.redact_locators(text[:4096]).strip()[:1024]):
        context["quote"] = clean
    sender = parent.get("from")
    if (isinstance(sender, dict) and valid_int(sender.get("id")) and type(sender.get("is_bot")) is bool
            and TELEGRAM_PROXY_FIELDS.isdisjoint(parent)):
        context.update(sender_id=sender["id"], is_bot=sender["is_bot"])
    return context


def qq_reply_fallback(body, context, limit):
    quote = context.get("quote")
    quote = qq_content.redact_locators(quote[:4096])[:1024] if isinstance(quote, str) else ""
    prefix = f"[引用] {quote}\n" if quote else "[引用]\n"
    prefix = prefix.rstrip()[:max(0, limit // 2 - 1)] + "\n"
    return prefix + body[:limit - len(prefix)]


class ArchiveRelations:
    def __init__(self, store):
        self.store = store
        self.db = store.db

    def setup(self):
        with self.store.transaction():
            for statement in _SCHEMA:
                self.db.execute(statement)
            for table, column, definition in (
                ("qq_forwards", "verified_by",
                 "TEXT CHECK (verified_by IS NULL OR verified_by IN ('response', 'request'))"),
                ("qq_forward_nodes", "sender_label", "TEXT"),
                ("qq_forward_nodes", "sender_id", "INTEGER"),
            ):
                if not self.db.execute(
                    f"SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?", (column,)
                ).fetchone():
                    self.db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
            self.db.execute("""
                CREATE INDEX IF NOT EXISTS qq_forward_nodes_sender
                ON qq_forward_nodes(sender_id) WHERE sender_id IS NOT NULL
            """)

    def confirmed_anchor(self, group, qq_id, target):
        return self.db.execute("SELECT mm.*, m.archive_key " + CONFIRMED_TG + """
            AND mm.group_id = ? AND mm.qq_message_id = ? AND mm.tg_chat_id = ?
            AND coalesce(mm.tg_topic_id, 0) = ? AND mm.relation = 'anchor'
        """, (group, qq_id, *target)).fetchone()

    def qq_reply(self, group, target, bot, context):
        sender = context.get("sender_id")
        tg_id = context.get("message_id")
        if (not valid_int(bot) or self.store.egress.bot() != bot or not valid_int(tg_id) or not valid_int(sender)
                or type(context.get("is_bot")) is not bool):
            return None
        chat, topic = target
        if context["is_bot"]:
            if sender != bot:
                return None
            return self.db.execute("SELECT mm.qq_message_id, m.archive_key " + CONFIRMED_TG + """
                AND mm.group_id = ? AND mm.tg_chat_id = ? AND coalesce(mm.tg_topic_id, 0) = ?
                AND mm.tg_message_id = ? AND mm.relation IN ('anchor', 'part', 'media') AND mm.qq_message_id != 0
            """, (group, chat, topic, tg_id)).fetchone()
        if sender == bot or self.db.execute("""
            SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'qq_reverse_jobs'
        """).fetchone() is None:
            return None
        return self.db.execute("""
            SELECT mm.qq_message_id, rr.archive_key FROM msg_map AS mm JOIN qq_reverse_jobs AS j
                ON j.group_id = mm.group_id AND j.qq_message_id = mm.qq_message_id
                AND j.tg_chat_id = mm.tg_chat_id AND j.tg_message_id = mm.tg_message_id
                AND j.tg_topic_id = coalesce(mm.tg_topic_id, 0) AND j.state = 'confirmed'
            LEFT JOIN qq_reverse_replies AS rr ON rr.job_id = j.id
            WHERE mm.relation = 'reverse' AND mm.group_id = ? AND mm.tg_chat_id = ? AND j.tg_topic_id = ?
                AND mm.tg_message_id = ? AND j.bot_id = ? AND j.tg_sender_id = ?
        """, (group, chat, topic, tg_id, bot, sender)).fetchone()

    def add_reply(self, message_id, reply):
        self.db.execute("INSERT INTO qq_replies VALUES (?, ?, ?, ?)", (message_id, *reply))

    def add_reverse_reply(self, job_id, context):
        self.db.execute("INSERT INTO qq_reverse_replies(job_id, archive_key, preview) VALUES (?, ?, ?)",
                        (job_id, uuid.uuid4().hex, context.get("quote", "")))

    def resolve_reverse_reply(self, job_id, mapped):
        self.db.execute("""
            UPDATE qq_reverse_replies SET resolution = ?, target_qq_id = ?, target_archive_key = ? WHERE job_id = ?
        """, ("text", None, None, job_id) if mapped is None else
              ("native", mapped["qq_message_id"], mapped["archive_key"], job_id))

    def add_forward(self, message_id, ordinal, token, enabled, priority, simulation, *,
                    defer_anchor=False, depends_on=None):
        reason = "forward_disabled" if not enabled else "unsupported_reference" if token is None else None
        state = "disabled" if not enabled else "unsupported" if reason else "pending"
        forward = self.db.execute("""
            INSERT INTO qq_forwards(archive_key, message_id, ordinal, state, reason) VALUES (?, ?, ?, ?, ?)
        """, (uuid.uuid4().hex, message_id, ordinal, state, reason)).lastrowid
        if reason is None:
            payload = {"id": token, **simulation}
            if defer_anchor:
                payload["defer_anchor"] = True
            job = self.store.enqueue(FORWARD_EXPAND, payload, priority=priority,
                                     message_id=message_id, depends_on=depends_on)
            self.db.execute("UPDATE qq_forwards SET job_id = ? WHERE id = ?", (job, forward))
            return job
        return None

    def configure_forwards(self, groups, enabled):
        allowed = json.dumps(tuple(groups) if enabled else ())
        # 收集因关闭转发展开而失效的延迟锚点，供调用方补建文本锚防止丢消息
        deferred = self.db.execute("""
            SELECT job.message_id, job.priority, r.group_id,
                   CASE WHEN json_valid(job.payload_json)
                        THEN json_type(job.payload_json, '$.simulation_only') IS 'true' ELSE 0 END AS simulation_only
            FROM outbox AS job JOIN routes AS r ON r.id = job.route_id
            WHERE job.state = 'pending' AND job.kind = ? AND job.route_id IN (
                SELECT id FROM routes WHERE group_id NOT IN (SELECT value FROM json_each(?))
            )
            AND CASE WHEN json_valid(job.payload_json)
                THEN json_type(job.payload_json, '$.defer_anchor') = 'true' END
            ORDER BY job.id
        """, (FORWARD_EXPAND, allowed)).fetchall()
        self.db.execute("""
            UPDATE outbox SET state = 'dead', last_error = 'forward_disabled', payload_json = '{}'
            WHERE state = 'pending' AND kind = ? AND route_id IN (
                SELECT id FROM routes WHERE group_id NOT IN (SELECT value FROM json_each(?))
            )
        """, (FORWARD_EXPAND, allowed))
        self.db.execute("""
            UPDATE qq_forwards SET state = 'disabled', reason = 'forward_disabled'
            WHERE state = 'pending' AND job_id IN (
                SELECT id FROM outbox WHERE kind = ? AND state = 'dead' AND last_error = 'forward_disabled'
            )
        """, (FORWARD_EXPAND,))
        return [dict(row) | {"simulation_only": bool(row["simulation_only"])} for row in deferred]

    def add_forward_node(self, forward, parent, body, search_text, reason, sender_label=None, sender_id=None):
        sender_id = sender_id if valid_int(sender_id) else None
        return self.db.execute("""
            INSERT INTO qq_forward_nodes(archive_key, forward_id, parent_id, body, search_text, reason,
                                         sender_label, sender_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (uuid.uuid4().hex, forward, parent, body, search_text, reason, sender_label, sender_id)).lastrowid

    def add_recall(self, event, route, message_id, now, dry_run):
        group = route.qq_group_id
        reason = None if route.allows_qq_to_tg else "mirror_disabled"
        reason = reason or ("dry_run" if dry_run else None)
        recall = self.db.execute("""
            INSERT INTO qq_recalls(archive_key, group_id, qq_message_id, route_id, first_seen, last_seen,
                                   notice_count, deadline, next_check, annotation_reason)
            VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
            ON CONFLICT(group_id, qq_message_id) DO UPDATE SET
                last_seen = max(last_seen, excluded.last_seen), notice_count = notice_count + 1
            RETURNING *
        """, (uuid.uuid4().hex, group, message_id, self.store.route_ids[group], now, now,
              now + RECALL_WAIT_MS, now, reason)).fetchone()
        sender, operator = (qq_content.qq_id(event.get(key)) for key in ("user_id", "operator_id"))
        sender = sender if valid_int(sender) else None
        operator = operator if valid_int(operator) else None
        label = qq_content.safe_excerpt(event.get("reason")) or (
            "self_recall" if sender is not None and sender == operator else "group_recall")
        source = qq_content.qq_time(qq_content.qq_id(event.get("time"), allow_zero=True))
        fingerprint = hashlib.sha256(json.dumps((source, sender, operator, label)).encode()).hexdigest()
        notice = self.db.execute("""
            INSERT INTO qq_recall_notices(recall_id, fingerprint, source_at, sender_id, operator_id, reason,
                                            first_seen, last_seen, count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
            ON CONFLICT(recall_id, fingerprint) DO UPDATE SET
                last_seen = max(last_seen, excluded.last_seen), count = count + 1
            RETURNING id, count
        """, (recall["id"], fingerprint, source, sender, operator, label, now, now)).fetchone()
        message = self.store.message_by_qq(group, message_id)
        if message is not None and notice["count"] == 1:
            notices = self.recall_index_entries(recall["id"])
            if any(item["id"] == notice["id"] for item in notices):
                self.store.append_search_text(message["id"], f"QQ 撤回 group_recall {label}")
        return self.reconcile_recall(recall, route if not dry_run else None, message, now)

    def include_recall_for_message(self, group, qq_id, message_id):
        recall = self.recall_by_qq(group, qq_id)
        if recall is not None:
            labels = " ".join(dict.fromkeys(item["reason"] for item in self.recall_index_entries(recall["id"])))
            self.store.append_search_text(message_id, f"QQ 撤回 group_recall {labels}")

    def recall_index_entries(self, recall):
        return self.db.execute("""
            SELECT id, reason FROM qq_recall_notices WHERE recall_id = ? ORDER BY id LIMIT 8
        """, (recall,)).fetchall()

    def recall_by_qq(self, group, qq_id):
        return self.db.execute("""
            SELECT * FROM qq_recalls WHERE group_id = ? AND qq_message_id = ?
        """, (group, qq_id)).fetchone()

    def reconcile_recall(self, recall, route, message, now):
        if (self.store.restore_held or recall is None
                or recall["annotation_job"] is not None or recall["annotation_reason"] is not None):
            return False
        reason = None
        if route is None or not route.allows_qq_to_tg:
            reason = "mirror_disabled"
        elif recall["route_id"] != self.store.route_ids[route.qq_group_id]:
            reason = "target_changed"
        elif now >= recall["deadline"]:
            reason = "original_unavailable" if message is None else "anchor_unavailable"
        elif message is not None:
            if message["route_id"] != recall["route_id"]:
                reason = "target_changed"
            else:
                target = route.history_target if message["is_backfill"] else route.live_target
                if self.confirmed_anchor(route.qq_group_id, message["qq_message_id"], target) is not None:
                    job = self.store.enqueue("send_recall", {"text": "[QQ 撤回] 原消息已保留在归档。"},
                                             priority=int(message["is_backfill"]), message_id=message["id"])
                    self.db.execute("UPDATE qq_recalls SET annotation_job = ? WHERE id = ?", (job, recall["id"]))
                    return True
        self.db.execute("UPDATE qq_recalls SET annotation_reason = ?, next_check = ? WHERE id = ?",
                        (reason, min(now + 1000, recall["deadline"]), recall["id"]))
        return False

    def check_recalls(self, routes, now):
        waiting = self.db.execute("""
            SELECT * FROM qq_recalls WHERE annotation_job IS NULL AND annotation_reason IS NULL AND next_check <= ?
            ORDER BY next_check, id LIMIT ?
        """, (now, RECALL_SCAN_LIMIT)).fetchall()
        for recall in waiting:
            group, qq_id = recall["group_id"], recall["qq_message_id"]
            self.reconcile_recall(recall, routes.get(group), self.store.message_by_qq(group, qq_id), now)
        expired = self.db.execute("""
            UPDATE outbox SET state = 'dead', last_error = 'recall_deadline'
            WHERE id IN (
                SELECT r.annotation_job FROM qq_recalls AS r JOIN outbox AS o ON o.id = r.annotation_job
                WHERE r.deadline <= ? AND r.annotation_reason IS NULL AND o.state = 'pending'
                ORDER BY r.deadline LIMIT ?
            )
        """, (now, RECALL_SCAN_LIMIT)).rowcount
        # Retire settled annotation rows from the deadline index.
        settled = self.db.execute("""
            UPDATE qq_recalls SET annotation_reason = 'annotation_settled'
            WHERE id IN (
                SELECT r.id FROM qq_recalls AS r JOIN outbox AS o ON o.id = r.annotation_job
                WHERE r.deadline <= ? AND r.annotation_reason IS NULL AND o.state IN ('done', 'dead')
                ORDER BY r.deadline LIMIT ?
            )
        """, (now, RECALL_SCAN_LIMIT)).rowcount
        return max(len(waiting), expired, settled) == RECALL_SCAN_LIMIT
