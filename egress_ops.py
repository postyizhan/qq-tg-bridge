"""Inspect delivery and recover selected jobs through the collector."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path

import delivery_ipc
from bridge import Config
from tg_egress import MAX_INT, RETRY_ACTIONS, SEND_KINDS, reportable_error, valid_int

FRAME_LIMIT = 8192
TARGET_LIMIT = 32
EVENT_LIMIT = 16


def socket_path(root):
    return root / "state" / "egress.sock"


def _chat_id(value, *, global_scope=False):
    return type(value) is int and -MAX_INT - 1 <= value <= MAX_INT and (global_scope or value != 0)


class Operations:
    def __init__(self, bridge, onebot=None, *, qq_delivery=None):
        self.bridge = bridge
        self.onebot = onebot
        self.store = bridge.storage
        self.db = self.store.db
        self.egress = self.store.egress
        self.qq_delivery = qq_delivery

    def listen(self, workers):
        return delivery_ipc.listen_private(socket_path(self.store.root), self.handle, workers,
                                           frame_limit=FRAME_LIMIT, max_clients=8)

    async def handle(self, reader, writer):
        try:
            delivery_ipc._check_peer(writer)
            try:
                request = await asyncio.wait_for(
                    delivery_ipc._read(reader, limit=FRAME_LIMIT, object_pairs_hook=delivery_ipc.unique_fields),
                    delivery_ipc.IO_TIMEOUT,
                )
                response = {"ok": True, "result": self.request(request)}
            except ValueError as exc:
                response = {"ok": False, "error": str(exc)}
            await delivery_ipc._write(writer, response)
        except (EOFError, OSError, delivery_ipc.ProtocolError):
            pass
        finally:
            await delivery_ipc._close(writer)

    def request(self, request):
        op = request.get("op")
        if (self.qq_delivery is not None
                and op in ("reverse-status", "reverse-pause", "reverse-resume", "reverse-retry", "reverse-close")):
            return self.qq_delivery.request(request)
        if op == "status":
            if request.keys() <= {"op", "chat", "after_chat"}:
                chat, after = request.get("chat"), request.get("after_chat")
                if ("chat" in request and not _chat_id(chat) or "after_chat" in request and not _chat_id(after)
                        or chat is not None and after is not None):
                    raise ValueError("invalid_scope")
                return self._status(chat, after)
            if request.keys() == {"op", "job"} and valid_int(request["job"]):
                row = self._job(request["job"])
                if row is not None:
                    return {"job": dict(row) | {"last_error": reportable_error(row["last_error"])},
                            "events": self._events("outbox_id = ?", (row["id"],))}
                raise ValueError("job_not_found")
        if (op == "resume" and request.keys() == {"op", "chat", "event", "bot_id"}
                and _chat_id(request["chat"], global_scope=True) and valid_int(request["event"])):
            return self._resume(request)
        if (op in ("retry", "requeue") and request.keys() == {"op", "job", "chat", "event", "bot_id"}
                and _chat_id(request["chat"]) and valid_int(request["job"]) and valid_int(request["event"])):
            return self._recover_job(request)
        raise ValueError("invalid_request")

    def _qq(self):
        connected = None
        if self.onebot is not None:
            ws = self.onebot.ws
            connected = ws is not None and not ws.closed
        checkpoint, windows = None, []
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name = 'qq_receive_checkpoint'").fetchone():
            row = self.db.execute("SELECT last_confirmed_at FROM qq_receive_checkpoint WHERE id = 1").fetchone()
            checkpoint = row[0] if row is not None else None
            windows = [dict(row) for row in self.db.execute("""
                SELECT id, started_at, resumed_at, reason, coverage FROM qq_receive_gaps ORDER BY id DESC LIMIT 8
            """)]
        return {"connected": connected, "last_confirmed_at": checkpoint, "risk_windows": windows}

    def _events(self, clause, params):
        return [dict(row) for row in self.db.execute(f"""
            SELECT id, outbox_id, chat_id, occurred_at, action, reason, attempt, not_before
            FROM tg_egress_events WHERE {clause} ORDER BY id DESC LIMIT ?
        """, (*params, EVENT_LIMIT))]

    def _status(self, chat, after):
        now = self.bridge.clock()
        bot = self.egress.bot()
        bot_gate = self.egress.gate(bot, 0)
        targets = self.db.execute(f"""
            WITH targets AS (
                SELECT DISTINCT tg_chat_id AS chat_id FROM routes
                WHERE (? IS NULL OR tg_chat_id = ?) AND (? IS NULL OR tg_chat_id > ?)
                ORDER BY tg_chat_id LIMIT ?
            )
            SELECT target.chat_id,
                (SELECT count(*) FROM outbox AS job JOIN routes AS route ON route.id = job.route_id
                 WHERE route.tg_chat_id = target.chat_id AND job.kind IN {SEND_KINDS} AND job.state = 'dead') AS dead,
                (SELECT count(*) FROM tg_egress_events
                 WHERE chat_id = target.chat_id AND action = 'unknown') AS unknown
            FROM targets AS target ORDER BY target.chat_id
        """, (chat, chat, after, after, TARGET_LIMIT + 1)).fetchall()
        page = []
        for target in targets[:TARGET_LIMIT]:
            gate = self.egress.gate(bot, target["chat_id"])
            page.append(dict(target) | gate | {
                "cooldown_until": max(gate["cooldown_until"], bot_gate["cooldown_until"]),
            })
        unknown = self._events("action = 'unknown'" + (" AND chat_id = ?" if chat is not None else ""),
                               (chat,) if chat is not None else ())
        dead = [dict(row) | {"last_error": reportable_error(row["last_error"])} for row in self.db.execute(f"""
            SELECT job.id, route.tg_chat_id AS chat_id, job.attempts, job.last_error
            FROM outbox AS job JOIN routes AS route ON route.id = job.route_id
            WHERE job.kind IN {SEND_KINDS} AND job.state = 'dead' AND (? IS NULL OR route.tg_chat_id = ?)
            ORDER BY job.id DESC LIMIT ?
        """, (chat, chat, EVENT_LIMIT))]
        return {
            "now": now, "bot_id": bot, "configured_bot_id": self.bridge.cfg.tg_bot_id,
            "dry_run": self.bridge.cfg.dry_run, "restore_held": self.store.restore_held,
            "bot_gate": bot_gate, "targets": page,
            "next_after_chat": page[-1]["chat_id"] if len(targets) > TARGET_LIMIT else None,
            "backlog": self.egress.backlog(now), "warnings": self.egress.warnings(), "recent_unknown": unknown,
            "recent_dead": dead,
            "max_backlog": self.bridge.cfg.outbox["max_backlog"],
            "late_after_seconds": self.bridge.cfg.outbox["late_after_seconds"], "qq": self._qq(),
        }

    def _job(self, job):
        return self.db.execute(f"""
            SELECT job.id, job.kind, job.state, job.attempts, job.last_error, job.next_attempt_at, job.priority,
                   job.created_at, lease.started_at, lease.expires_at AS lease_expires_at,
                   route.tg_chat_id AS chat_id, route.group_id, message.is_backfill,
                   message.qq_message_id, job.depends_on, parent.state AS dependency_state,
                   CASE WHEN json_valid(job.payload_json)
                     THEN json_type(job.payload_json, '$.simulation_only') IS 'true' ELSE 0 END AS simulated
            FROM outbox AS job JOIN routes AS route ON route.id = job.route_id
            JOIN messages AS message ON message.id = job.message_id AND message.group_id = route.group_id
            LEFT JOIN outbox AS parent ON parent.id = job.depends_on
            LEFT JOIN tg_egress_leases AS lease ON lease.outbox_id = job.id
            WHERE job.id = ? AND job.kind IN {SEND_KINDS}
        """, (job,)).fetchone()

    def _require_account(self, bot):
        if (not valid_int(bot) or self.bridge.cfg.dry_run or bot != self.egress.bot()
                or self.bridge.cfg.tg_bot_id not in (0, bot)):
            raise ValueError("account_mismatch")

    def _resume(self, request):
        bot, chat, event = request["bot_id"], request["chat"], request["event"]
        with self.store.transaction():
            self._require_account(bot)
            changed = self.db.execute("""
                UPDATE tg_egress_gates SET pause_event = NULL WHERE bot_id = ? AND chat_id = ? AND pause_event = ?
            """, (bot, chat, event)).rowcount
            if not changed:
                raise ValueError("stale_pause")
            audit = self.egress._event(self.bridge.clock(), "resume", "operator_resume", bot=bot, chat=chat)
        return {"event": audit}

    def _recover_job(self, request):
        job, bot, chat, event = request["job"], request["bot_id"], request["chat"], request["event"]
        requeue = request["op"] == "requeue"
        now = self.bridge.clock()
        with self.store.transaction():
            self._require_account(bot)
            row = self._job(job)
            latest = self.db.execute("""
                SELECT id, bot_id, action, reason, not_before FROM tg_egress_events
                WHERE outbox_id = ? ORDER BY id DESC LIMIT 1
            """, (job,)).fetchone()
            if (row is None or row["kind"] == "send_recall" or row["chat_id"] != chat
                    or row["group_id"] not in self.bridge._outbox_ready
                    or row["simulated"] or (row["depends_on"] is not None and row["dependency_state"] != "done")
                    or row["state"] != ("dead" if requeue else "pending")
                    or latest is None or latest["id"] != event or latest["bot_id"] != bot
                    or latest["reason"] != row["last_error"] or latest["action"] not in RETRY_ACTIONS):
                raise ValueError("job_not_recoverable")
            if self.db.execute("""
                SELECT 1 FROM msg_map WHERE outbox_id = ? OR (? = 'send_anchor' AND relation = 'anchor'
                    AND group_id = ? AND qq_message_id = ? AND tg_chat_id = ?)
            """, (job, row["kind"], row["group_id"], row["qq_message_id"], chat)).fetchone():
                raise ValueError("job_already_mapped")
            earliest = max(now, latest["not_before"])
            if requeue:
                if self.egress.used_action(job, "requeue"):
                    raise ValueError("requeue_limit")
            elif latest["action"] == "throttle" or row["next_attempt_at"] <= earliest:
                raise ValueError("job_cannot_expedite")
            self.egress._write_one("""
                UPDATE outbox SET state = 'pending', next_attempt_at = ?
                WHERE id = ? AND state = ? AND owner IS NULL
            """, (earliest, job, row["state"]))
            audit = self.egress._event(now, "requeue" if requeue else "expedite", "operator_" + request["op"],
                                       bot=bot, chat=chat, job=job, attempt=row["attempts"], not_before=earliest)
        self.bridge._outbox_ready[row["group_id"]].set()
        return {"event": audit}


async def _command(root, request):
    path = socket_path(root)
    delivery_ipc._check_archive(root)
    if delivery_ipc._check_socket(path).st_mode & 0o077:
        raise ValueError("unsafe_socket")
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path), delivery_ipc.IO_TIMEOUT)
    try:
        delivery_ipc._check_peer(writer)
        await delivery_ipc._write(writer, request)
        return await asyncio.wait_for(delivery_ipc._read(reader), delivery_ipc.IO_TIMEOUT)
    finally:
        await delivery_ipc._close(writer)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    commands = parser.add_subparsers(dest="op", required=True)
    status = commands.add_parser("status")
    scope = status.add_mutually_exclusive_group()
    scope.add_argument("--chat", type=int)
    scope.add_argument("--after-chat", type=int)
    scope.add_argument("--job", type=int)
    for op in ("resume", "retry", "requeue"):
        command = commands.add_parser(op)
        if op != "resume":
            command.add_argument("job", type=int)
        command.add_argument("--chat", type=int, required=True, help="0 for a bot-wide pause")
        command.add_argument("--bot-id", type=int, required=True)
        command.add_argument("--event", type=int, required=True)
    status = commands.add_parser("reverse-status")
    scope = status.add_mutually_exclusive_group()
    scope.add_argument("--group", type=int)
    scope.add_argument("--job", type=int)
    for op in ("reverse-pause", "reverse-resume", "reverse-retry", "reverse-close"):
        command = commands.add_parser(op)
        if op in ("reverse-retry", "reverse-close"):
            command.add_argument("job", type=int)
        command.add_argument("--group", type=int, required=True)
        command.add_argument("--bot-id", type=int, required=True)
        command.add_argument("--revision", type=int, required=True)
    args = vars(parser.parse_args(argv))
    config = args.pop("config")
    try:
        cfg = Config.load(config, load_tg_token=False, split_mode=True)
        root = Path(cfg.storage["root"]).resolve()
        result = asyncio.run(_command(root, {key: value for key, value in args.items() if value is not None}))
    except (OSError, ValueError, EOFError, TypeError):
        print(json.dumps({"ok": False, "error": "egress_status_unavailable"}))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("ok") is True else 2


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())
