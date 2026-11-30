"""Bounded QQ group history scans owned by the split collector."""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

import aiohttp

import delivery_ipc
from bridge import Bridge, Config, OneBot
from storage import now_ms

VERSION = 1
FRAME_LIMIT = 4096
MAX_CLIENTS = 8
MAX_PAGES = 1000
DEFAULT_PAGES = 100
MAX_FAILURES = 4
MAX_PAGE_BYTES = 1024 * 1024
MAX_SEGMENTS = 256
MAX_NESTING = 16
MAX_SQLITE_INT = 2**63 - 1
MAX_QQ_TIME = 253402214399  # Leave room for timezone conversion at year 9999.
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
HISTORY_DEFAULTS = {
    "backfill_interval_seconds": 1,
    "backfill_max_backlog": 1000,
    "auto_gap_repair": False,
    "gap_repair_max_pages": 20,
}

_CREATE_JOBS = """
CREATE TABLE IF NOT EXISTS qq_history_jobs (
    id INTEGER PRIMARY KEY,
    group_id INTEGER NOT NULL,
    gap_id INTEGER,
    since_at INTEGER,
    until_at INTEGER,
    new_limit INTEGER,
    max_pages INTEGER NOT NULL,
    page_size INTEGER NOT NULL,
    mirror INTEGER NOT NULL DEFAULT 0,
    mirror_chat_id INTEGER,
    mirror_topic_id INTEGER,
    simulation_only INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','paused','done','exhausted','blocked')),
    revision INTEGER NOT NULL DEFAULT 0,
    reason TEXT,
    pages INTEGER NOT NULL DEFAULT 0,
    archived_count INTEGER NOT NULL DEFAULT 0,
    oldest_seq INTEGER,
    oldest_time INTEGER,
    oldest_message_id INTEGER,
    ordered INTEGER NOT NULL DEFAULT 1,
    contiguous INTEGER NOT NULL DEFAULT 0,
    saw_upper INTEGER NOT NULL DEFAULT 0,
    observed INTEGER NOT NULL DEFAULT 0,
    coverage TEXT CHECK (coverage IN ('history_observed', 'inconclusive')),
    failures INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    UNIQUE (group_id, gap_id),
    CHECK (since_at IS NOT NULL OR new_limit IS NOT NULL),
    CHECK (gap_id IS NULL OR (since_at IS NOT NULL AND until_at IS NOT NULL AND since_at < until_at AND mirror = 0)),
    CHECK ((oldest_seq IS NULL) = (oldest_time IS NULL) AND (oldest_seq IS NULL) = (oldest_message_id IS NULL))
)
"""


class RequestError(ValueError):
    pass


class PageError(ValueError):
    pass


def _positive_int(value, maximum=MAX_SQLITE_INT):
    return type(value) is int and 0 < value <= maximum


def settings_problem(settings):
    settings = HISTORY_DEFAULTS | settings
    for name in ("allow_backfill", "auto_gap_repair"):
        if type(settings[name]) is not bool:
            return f"archive.{name} must be boolean"
    for name, minimum, maximum in (("backfill_page_size", 1, 200),
                                   ("backfill_max_backlog", 1, MAX_SQLITE_INT),
                                   ("gap_repair_max_pages", 1, MAX_PAGES)):
        value = settings[name]
        if type(value) is not int or not minimum <= value <= maximum:
            return f"archive.{name} must be an integer between {minimum} and {maximum}"
    interval = settings["backfill_interval_seconds"]
    if type(interval) not in (int, float) or not 0.1 <= interval <= 300:
        return "archive.backfill_interval_seconds must be between 0.1 and 300"
    return None


def _cutoff(value):
    if not isinstance(value, str) or len(value) > 64:
        raise RequestError("invalid_since")
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.utcoffset() is None:
            raise ValueError
        elapsed = stamp - EPOCH
    except (ValueError, OverflowError) as exc:
        raise RequestError("invalid_since") from exc
    # The comparison is inclusive, so round up fractions of a millisecond.
    return (elapsed.days * 86400 + elapsed.seconds) * 1000 + (elapsed.microseconds + 999) // 1000


def _check_nesting(value, depth=0):
    if isinstance(value, (dict, list)):
        if depth == MAX_NESTING:
            raise PageError("invalid_history_row")
        children = value.values() if isinstance(value, dict) else value
        for child in children:
            _check_nesting(child, depth + 1)


def _event(row, group):
    # LLBot 历史里会带回机器人自己发出的消息（post_type=message_sent）；它们同样是这一页
    # 的一部分，必须参与锚点推进，只是随后由 render_onebot_message 的 bot_uin 过滤排除。
    post_type = row.get("post_type", "message") if isinstance(row, dict) else None
    if (not isinstance(row, dict) or type(row.get("group_id")) is not int or row["group_id"] != group
            or post_type not in ("message", "message_sent") or row.get("message_type", "group") != "group"
            or not _positive_int(row.get("message_seq")) or not _positive_int(row.get("user_id"))
            or type(row.get("message_id")) is not int or not -2**63 <= row["message_id"] <= MAX_SQLITE_INT
            or (row.get("group_name") is not None and not isinstance(row["group_name"], str))
            or type(row.get("time")) is not int or not 0 <= row["time"] <= MAX_QQ_TIME):
        raise PageError("invalid_history_row")
    sender = row.get("sender")
    segments = row.get("message")
    if ((sender is not None and not isinstance(sender, dict))
            or not isinstance(segments, list) or len(segments) > MAX_SEGMENTS
            or any(not isinstance(seg, dict) or not isinstance(seg.get("type"), str)
                   or not isinstance(seg.get("data"), dict) for seg in segments)):
        raise PageError("invalid_history_row")
    try:
        size = len(json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode())
    except (ValueError, TypeError, RecursionError) as exc:
        raise PageError("invalid_history_row") from exc
    _check_nesting(row)
    return row | {"post_type": "message", "message_type": "group"}, size


def _page(reply, job, count):
    if not isinstance(reply, dict) or type(reply.get("retcode")) is not int:
        raise PageError("invalid_history_reply")
    if reply["retcode"] != 0:
        raise PageError("history_action_failed")
    data = reply.get("data")
    rows = data.get("messages") if isinstance(data, dict) else None
    if not isinstance(rows, list) or len(rows) > count:
        raise PageError("invalid_history_reply")
    by_seq = {}
    page_size = 0
    for row in rows:
        event, size = _event(row, job["group_id"])
        page_size += size
        if page_size > MAX_PAGE_BYTES:
            raise PageError("history_page_too_large")
        seq = event["message_seq"]
        previous = by_seq.setdefault(seq, event)
        if (previous["message_id"], previous["time"]) != (event["message_id"], event["time"]):
            raise PageError("conflicting_sequence")

    if not by_seq:
        return [], "empty_page"
    anchor = job["oldest_seq"]
    if anchor is not None:
        echoed = by_seq.get(anchor)
        if echoed is not None and (echoed["time"] * 1000, echoed["message_id"]) != (
                job["oldest_time"], job["oldest_message_id"]):
            raise PageError("invalid_echoed_anchor")
        if min(by_seq) > anchor:
            raise PageError("reversed_anchor")
        by_seq = {seq: event for seq, event in by_seq.items() if seq < anchor}
    end = None
    if len(rows) < count:
        end = "short_page"
    elif not by_seq:
        end = "anchor_stalled"
    return [by_seq[seq] for seq in sorted(by_seq, reverse=True)], end


def _unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate fields")
    return result


class Backfill:
    def __init__(self, bridge: Bridge, onebot: OneBot) -> None:
        assert bridge.storage is not None
        self.bridge = bridge
        self.store = bridge.storage
        self.db = self.store.db
        self.onebot = onebot
        self.settings = HISTORY_DEFAULTS | bridge.cfg.archive
        self.groups = {route.qq_group_id for route in bridge.cfg.routes}
        self.next_call = 0.0
        if problem := settings_problem(self.settings):
            raise ValueError(problem)
        with self.store.transaction():
            self.db.execute(_CREATE_JOBS)
            columns = {row["name"] for row in self.db.execute("PRAGMA table_info(qq_history_jobs)")}
            if "mirror_chat_id" not in columns:
                self.db.execute("ALTER TABLE qq_history_jobs ADD COLUMN mirror_chat_id INTEGER")
            if "mirror_topic_id" not in columns:
                self.db.execute("ALTER TABLE qq_history_jobs ADD COLUMN mirror_topic_id INTEGER")
            if "contiguous" not in columns:
                self.db.execute("ALTER TABLE qq_history_jobs ADD COLUMN contiguous INTEGER NOT NULL DEFAULT 0")
                self.db.execute("""
                    UPDATE qq_history_jobs SET coverage = 'inconclusive' WHERE coverage = 'history_observed'
                """)
            self.db.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS qq_history_active_group ON qq_history_jobs(group_id)
                WHERE state IN ('pending', 'paused')
            """)
            self.db.execute("""
                CREATE INDEX IF NOT EXISTS qq_history_ready ON qq_history_jobs(updated_at, id, next_attempt_at)
                WHERE state = 'pending'
            """)
            if not self.store.restore_held:
                for job in self.db.execute("""
                    SELECT * FROM qq_history_jobs WHERE mirror = 1 AND state IN ('pending', 'paused')
                """).fetchall():
                    if problem := self._policy_problem(job):
                        self._failure(job, problem, permanent=True)

    def listen(self, workers):
        assert self.store.root is not None
        return delivery_ipc.listen_private(socket_path(self.store.root), self.handle, workers,
                                           frame_limit=FRAME_LIMIT, max_clients=MAX_CLIENTS)

    def _route_problem(self, group, mirror):
        if not self.settings["allow_backfill"]:
            return "backfill_disabled"
        route = self.bridge.cfg.qq_routes.get(group)
        if route is None or not route.backfill:
            return "route_backfill_disabled"
        if mirror and not route.allows_qq_to_tg:
            return "route_mirror_disabled"
        return None

    def _job(self, job_id):
        row = self.db.execute("SELECT * FROM qq_history_jobs WHERE id = ?", (job_id,)).fetchone()
        return self._status(row)

    @staticmethod
    def _status(row):
        if row is None:
            return None
        result = dict(row)
        for key in ("ordered", "contiguous", "saw_upper", "revision", "oldest_message_id"):
            del result[key]
        for key in ("mirror", "simulation_only", "observed"):
            result[key] = bool(result[key])
        return result

    def _active(self, group):
        return self.db.execute("""
            SELECT * FROM qq_history_jobs WHERE group_id = ? AND state IN ('pending', 'paused')
        """, (group,)).fetchone()

    def request(self, request):
        version, op, group = (request.get(field) for field in ("version", "op", "group"))
        if (type(version) is not int or version != VERSION or not _positive_int(group)
                or op not in ("start", "status", "pause", "resume", "abandon")):
            raise RequestError("invalid_request")
        common = {"version", "op", "group"}
        if op == "start":
            if request.keys() - (common | {"since", "limit", "max_pages", "mirror"}):
                raise RequestError("invalid_request")
            return self._start(group, request)
        if request.keys() - (common | ({"gap"} if op == "status" else set())):
            raise RequestError("invalid_request")
        if group not in self.groups:
            raise RequestError("unknown_group")
        if op == "status":
            if "gap" in request:
                if not _positive_int(request["gap"]):
                    raise RequestError("invalid_gap")
                row = self.db.execute("""
                    SELECT * FROM qq_history_jobs WHERE group_id = ? AND gap_id = ?
                """, (group, request["gap"])).fetchone()
            else:
                row = self._active(group)
                if row is None:
                    row = self.db.execute("""
                        SELECT * FROM qq_history_jobs WHERE group_id = ? ORDER BY id DESC LIMIT 1
                    """, (group,)).fetchone()
            return self._status(row)
        return self._set_state(group, op)

    def _start(self, group, request):
        since = _cutoff(request["since"]) if "since" in request else None
        limit = request.get("limit")
        max_pages = request.get("max_pages", DEFAULT_PAGES)
        mirror = request.get("mirror", False)
        if "limit" in request and not _positive_int(limit):
            raise RequestError("invalid_limit")
        if since is None and limit is None:
            raise RequestError("missing_history_bound")
        if not _positive_int(max_pages, MAX_PAGES) or type(mirror) is not bool:
            raise RequestError("invalid_request")
        if problem := self._route_problem(group, mirror):
            raise RequestError(problem)
        if self._active(group) is not None:
            raise RequestError("history_job_active")
        target = self.bridge.cfg.qq_routes[group].history_target if mirror else (None, None)
        job_id = self.db.execute("""
            INSERT INTO qq_history_jobs(group_id, since_at, new_limit, max_pages, page_size,
                                        mirror, mirror_chat_id, mirror_topic_id, simulation_only, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (group, since, limit, max_pages, self.settings["backfill_page_size"],
              mirror, *target, self.bridge.cfg.dry_run, now_ms())).lastrowid
        return self._job(job_id)

    def _set_state(self, group, op):
        job = self._active(group)
        if job is None:
            raise RequestError("no_active_history_job")
        if op == "abandon":
            self.db.execute("""
                UPDATE qq_history_jobs SET state = 'blocked', reason = 'operator_abandoned', next_attempt_at = 0,
                       coverage = CASE WHEN gap_id IS NOT NULL THEN 'inconclusive' END,
                       revision = revision + 1, updated_at = ? WHERE id = ?
            """, (now_ms(), job["id"]))
            return self._job(job["id"])
        if op == "resume":
            if problem := self._policy_problem(job):
                raise RequestError(problem)
        state = "paused" if op == "pause" else "pending"
        if state != job["state"]:
            self.db.execute("""
                UPDATE qq_history_jobs SET state = ?, revision = revision + 1, updated_at = ? WHERE id = ?
            """, (state, now_ms(), job["id"]))
        return self._job(job["id"])

    def _queue_gaps(self):
        if not self.settings["auto_gap_repair"] or not self.settings["allow_backfill"]:
            return
        for group, route in self.bridge.cfg.qq_routes.items():
            if not route.backfill or self._active(group) is not None:
                continue
            gap = self.db.execute("""
                SELECT id, started_at, resumed_at FROM qq_receive_gaps AS gap
                WHERE started_at < resumed_at AND reason <> 'startup'
                AND gap.id > coalesce((SELECT max(gap_id) FROM qq_history_jobs WHERE group_id = ?), 0)
                ORDER BY gap.id LIMIT 1
            """, (group,)).fetchone()
            if gap is not None:
                self.db.execute("""
                    INSERT INTO qq_history_jobs(group_id, gap_id, since_at, until_at, max_pages, page_size, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (group, gap["id"], gap["started_at"], gap["resumed_at"],
                      self.settings["gap_repair_max_pages"], self.settings["backfill_page_size"], now_ms()))

    def _policy_problem(self, job):
        if job["gap_id"] is not None and not self.settings["auto_gap_repair"]:
            return "auto_gap_repair_disabled"
        group = job["group_id"]
        if problem := self._route_problem(group, job["mirror"]):
            return problem
        if job["mirror"]:
            target = job["mirror_chat_id"], job["mirror_topic_id"]
            if None in target:
                return "mirror_destination_unknown"
            if target != self.bridge.cfg.qq_routes[group].history_target:
                return "mirror_destination_changed"
        return None

    async def run(self):
        while True:
            ws = self.onebot.ws
            await self.step(connected=ws is not None and not ws.closed)
            await asyncio.sleep(0.25)

    async def step(self, *, connected=True):
        """Process at most one RPC. Intake receives events while this coroutine waits."""
        if self.store.restore_held or monotonic() < self.next_call:
            return False
        self._queue_gaps()
        job = self.db.execute("""
            SELECT * FROM qq_history_jobs WHERE state = 'pending' AND next_attempt_at <= ?
            ORDER BY updated_at, id LIMIT 1
        """, (now_ms(),)).fetchone()
        if job is None:
            return False
        if problem := self._policy_problem(job):
            self._failure(job, problem, permanent=True)
            return True
        if not connected:
            return False
        if job["mirror"] and self._egress_full():
            self._mark_egress_backlog(job)
            job = self.db.execute("""
                SELECT * FROM qq_history_jobs WHERE state = 'pending' AND mirror = 0 AND next_attempt_at <= ?
                ORDER BY updated_at, id LIMIT 1
            """, (now_ms(),)).fetchone()
            if job is None:
                return False
            if problem := self._policy_problem(job):
                self._failure(job, problem, permanent=True)
                return True
        if self.store.backlog_at_least(1, self.settings["backfill_max_backlog"],
                                       group_ids=tuple(self.bridge.cfg.qq_routes)):
            if job["reason"] is None:
                self.db.execute("UPDATE qq_history_jobs SET reason = 'history_backlog' WHERE id = ?", (job["id"],))
            return False
        params = {"group_id": job["group_id"], "count": job["page_size"]}
        if job["oldest_seq"] is not None:
            params["message_seq"] = job["oldest_seq"]
            # An inclusive endpoint may spend one slot repeating the anchor.
            params["count"] = max(2, params["count"])
        self.next_call = monotonic() + self.settings["backfill_interval_seconds"]
        try:
            reply = await self.onebot.call("get_group_msg_history", params)
        except (RuntimeError, OSError, aiohttp.ClientError, TimeoutError):
            if self._is_current(job):
                self._failure(job, "history_rpc_failed")
            return True
        if not self._is_current(job):
            return True
        if job["mirror"] and self._egress_full():
            self._mark_egress_backlog(job)
            return True
        try:
            events, end = _page(reply, job, params["count"])
            archived = self._commit_page(job, events, end)
        except PageError as exc:
            self._failure(job, str(exc))
        except sqlite3.Error as exc:
            code = getattr(exc, "sqlite_errorcode", 0) & 0xff
            retryable = isinstance(exc, sqlite3.IntegrityError) or code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            if not retryable or self.db.in_transaction:
                raise
            # If SQLite cannot persist the failure either, let the collector fail.
            self._failure(job, "history_page_write_failed")
        else:
            if archived:
                self.bridge.wake_archive_workers(job["group_id"])
        return True

    def _egress_full(self):
        return self.store.egress.backlog_at_least(self.bridge.cfg.outbox["max_backlog"])

    def _mark_egress_backlog(self, job):
        if job["reason"] != "egress_backlog":
            self.db.execute("UPDATE qq_history_jobs SET reason = 'egress_backlog' WHERE id = ?", (job["id"],))

    def _is_current(self, job):
        return self.db.execute("""
            SELECT 1 FROM qq_history_jobs WHERE id = ? AND revision = ? AND state = 'pending'
        """, (job["id"], job["revision"])).fetchone() is not None

    def _failure(self, job, reason, *, permanent=False):
        failures = job["failures"] + 1
        blocked = permanent or failures >= MAX_FAILURES
        now = now_ms()
        self.db.execute("""
            UPDATE qq_history_jobs SET failures = ?, state = ?, reason = ?, next_attempt_at = ?,
                   coverage = CASE WHEN gap_id IS NOT NULL AND ? THEN 'inconclusive' END,
                   updated_at = ?
            WHERE id = ?
        """, (failures, "blocked" if blocked else "pending", reason,
              0 if blocked else now + 1000 * 2**(failures - 1), blocked, now, job["id"]))

    def _commit_page(self, job, events, end):
        group, lower, upper = job["group_id"], job["since_at"], job["until_at"]
        route = self.bridge.cfg.qq_routes[group]
        oldest_seq, oldest_time = job["oldest_seq"], job["oldest_time"]
        oldest_message_id = job["oldest_message_id"]
        count, ordered = job["archived_count"], bool(job["ordered"])
        contiguous = oldest_seq is None or bool(job["contiguous"])
        saw_upper, observed = bool(job["saw_upper"]), bool(job["observed"])
        pages = job["pages"] + 1
        new = 0
        egress_full = False
        with self.store.transaction():
            for event in events:
                source_at = event["time"] * 1000
                seq = event["message_seq"]
                in_bounds = (upper is None or source_at < upper) and (lower is None or source_at >= lower)
                if job["mirror"] and in_bounds and self._egress_full():
                    # Keep the last processed anchor so the remainder can be fetched again.
                    egress_full, end = True, None
                    break
                if oldest_seq is not None:
                    ordered = ordered and source_at <= oldest_time
                    contiguous = contiguous and seq == oldest_seq - 1
                oldest_seq, oldest_time = seq, source_at
                oldest_message_id = event["message_id"]
                if upper is not None and source_at >= upper:
                    saw_upper = True
                    continue
                if lower is not None and source_at < lower:
                    continue
                try:
                    created = self.bridge.archive_qq_message(event, route, history=True, mirror=bool(job["mirror"]),
                                                             simulation_only=bool(job["simulation_only"]))
                except (ValueError, OverflowError) as exc:
                    raise PageError("history_ingest_failed") from exc
                new += created
                if upper is not None and not observed:
                    observed = created or self.db.execute("""
                        SELECT 1 FROM messages WHERE group_id = ? AND qq_message_id = ? AND source_at = ?
                    """, (group, event["message_id"], source_at)).fetchone() is not None
                if job["new_limit"] is not None and count + new >= job["new_limit"]:
                    end = "limit"
                    break

            # Timestamp bounds filter rows. Only the sequence anchor can advance the scan.
            state = "done" if end else "pending"
            if end is None and pages >= job["max_pages"]:
                state, end = "exhausted", "page_budget"
            coverage = None
            if upper is not None and end:
                reached_end = end == "empty_page" or (end == "short_page" and bool(events))
                bracketed = saw_upper and oldest_time is not None and oldest_time < lower
                coverage = ("history_observed" if reached_end and bracketed and observed and ordered and contiguous
                            else "inconclusive")
            self.db.execute("""
                UPDATE qq_history_jobs SET oldest_seq = ?, oldest_time = ?, oldest_message_id = ?,
                       archived_count = ?, pages = ?,
                       ordered = ?, contiguous = ?, saw_upper = ?, observed = ?, state = ?, reason = ?, coverage = ?,
                       failures = 0, next_attempt_at = 0, updated_at = ?
                WHERE id = ?
            """, (oldest_seq, oldest_time, oldest_message_id, count + new, pages, ordered, contiguous,
                  saw_upper, observed, state, end or ("egress_backlog" if egress_full else None),
                  coverage, now_ms(), job["id"]))
        return new

    async def handle(self, reader, writer):
        try:
            delivery_ipc._check_peer(writer)
            try:
                request = await asyncio.wait_for(delivery_ipc._read(reader, limit=FRAME_LIMIT,
                                                                   object_pairs_hook=_unique_fields),
                                                 delivery_ipc.IO_TIMEOUT)
                result = {"ok": True, "job": self.request(request)}
            except (RequestError, delivery_ipc.ProtocolError) as exc:
                result = {"ok": False, "error": str(exc)}
            await delivery_ipc._write(writer, result)
        except (EOFError, OSError, delivery_ipc.ProtocolError):
            pass
        finally:
            await delivery_ipc._close(writer)


def socket_path(root):
    return root / "state" / "history.sock"


async def _command(root, request):
    delivery_ipc._check_archive(root)
    path = socket_path(root)
    if delivery_ipc._check_socket(path).st_mode & 0o077:
        raise ValueError("history.sock must be private")
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path, limit=FRAME_LIMIT),
                                            delivery_ipc.IO_TIMEOUT)
    try:
        delivery_ipc._check_peer(writer)
        frame_size = len(json.dumps(request, separators=(",", ":")).encode()) + 1
        if frame_size > FRAME_LIMIT:
            raise RequestError("request_too_large")
        await delivery_ipc._write(writer, request)
        result = await asyncio.wait_for(delivery_ipc._read(reader, limit=FRAME_LIMIT), delivery_ipc.IO_TIMEOUT)
        if result.get("ok") is False and isinstance(result.get("error"), str):
            raise RequestError(result["error"])
        if result.get("ok") is not True or "job" not in result:
            raise RequestError("invalid_response")
        return result["job"]
    finally:
        await delivery_ipc._close(writer)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Control QQ group history scans in the running collector.")
    parser.add_argument("config", type=Path)
    operations = parser.add_subparsers(dest="op", required=True)
    start = operations.add_parser("start")
    start.add_argument("--since")
    start.add_argument("--limit", type=int)
    start.add_argument("--max-pages", type=int)
    start.add_argument("--mirror", action="store_true")
    status = operations.add_parser("status")
    status.add_argument("--gap", type=int)
    pause = operations.add_parser("pause")
    resume = operations.add_parser("resume")
    abandon = operations.add_parser("abandon")
    for operation in (start, status, pause, resume, abandon):
        operation.add_argument("group", type=int)
    arguments = vars(parser.parse_args(argv))
    path = arguments.pop("config")
    request = {"version": VERSION} | {key: value for key, value in arguments.items() if value is not None}
    try:
        cfg = Config.load(path, load_tg_token=False, split_mode=True)
        result = asyncio.run(_command(Path(cfg.storage["root"]).resolve(), request))
    except (EOFError, OSError, TypeError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
