"""Conservative evidence bounds for loss of the QQ feed, not a replay cursor."""
from __future__ import annotations

import asyncio
import logging
import time

from bridge import Bridge
from storage import Storage, now_ms

LOG = logging.getLogger("receive_health")
CHECKPOINT_INTERVAL = 5
EVIDENCE_TIMEOUT = 90

_SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS qq_receive_checkpoint (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_confirmed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS qq_receive_gaps (
    id INTEGER PRIMARY KEY,
    started_at INTEGER NOT NULL,
    resumed_at INTEGER,
    reason TEXT NOT NULL,
    coverage TEXT NOT NULL DEFAULT 'unverified',
    CHECK (resumed_at IS NULL OR resumed_at >= started_at)
);
CREATE UNIQUE INDEX IF NOT EXISTS qq_receive_one_open_gap ON qq_receive_gaps((1)) WHERE resumed_at IS NULL;
COMMIT;
"""


class ReceiveHealth:
    def __init__(self, store: Storage) -> None:
        self.store = store
        store.db.executescript(_SCHEMA)
        prior = store.db.execute("SELECT last_confirmed_at FROM qq_receive_checkpoint WHERE id = 1").fetchone()
        self.checkpoint = prior[0] if prior is not None else None
        open_gap = store.db.execute("SELECT id, started_at FROM qq_receive_gaps WHERE resumed_at IS NULL").fetchone()
        self.gap: tuple[int, int] | None = (open_gap[0], open_gap[1]) if open_gap is not None else None
        self.last_evidence = self.last_checkpoint = None
        self.mark_gap("collector_restart" if prior is not None else "startup")

    def mark_gap(self, reason: str) -> None:
        self.last_evidence = None
        if self.gap is not None:
            return
        start = self.checkpoint if self.checkpoint is not None else now_ms()
        cursor = self.store.db.execute("""
            INSERT INTO qq_receive_gaps(started_at, reason) VALUES (?, ?)
        """, (start, reason))
        assert cursor.lastrowid is not None
        self.gap = (cursor.lastrowid, start)
        LOG.warning("QQ 接收风险区间 #%s 开始（%s），覆盖未核实", self.gap[0], reason)

    def confirm(self) -> None:
        tick = self.last_evidence = time.monotonic()
        if self.gap is None and self.last_checkpoint is not None and tick - self.last_checkpoint < CHECKPOINT_INTERVAL:
            return
        observed = max(now_ms(), self.checkpoint or 0, self.gap[1] if self.gap is not None else 0)
        with self.store.transaction():
            self.store.db.execute("""
                INSERT INTO qq_receive_checkpoint(id, last_confirmed_at) VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET last_confirmed_at = excluded.last_confirmed_at
            """, (observed,))
            if self.gap is not None:
                self.store.db.execute("UPDATE qq_receive_gaps SET resumed_at = ? WHERE id = ?", (observed, self.gap[0]))
        self.checkpoint = observed
        self.last_checkpoint = tick
        if self.gap is not None:
            LOG.info("QQ 接收风险区间 #%s 已观察到恢复；缺口仍未核实", self.gap[0])
            self.gap = None

    async def on_event(self, bridge: Bridge, event: dict) -> None:
        if event.get("post_type") == "meta_event" and event.get("meta_event_type") == "heartbeat":
            status = event.get("status")
            if isinstance(status, dict):
                if status.get("online") is False or status.get("good") is False:
                    self.mark_gap("onebot_offline")
                elif status.get("online") is True and status.get("good") is True:
                    self.confirm()
        elif await bridge.on_onebot_event(event):
            self.confirm()

    async def watch(self) -> None:
        while True:
            await asyncio.sleep(CHECKPOINT_INTERVAL)
            if self.last_evidence is not None and time.monotonic() - self.last_evidence >= EVIDENCE_TIMEOUT:
                self.mark_gap("feed_unconfirmed")
