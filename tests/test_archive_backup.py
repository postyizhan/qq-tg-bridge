"""Offline archive acceptance. The fake packet transport exercises the archive workflow."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import archive_backup as backup
import delivery_ipc
import egress_ops
import reverse_ipc
from archive_reader import Archive, QueryError
from bridge import Bridge, Config, Route, Telegram
from backfill import Backfill
from receive_health import ReceiveHealth
from reverse import ReverseDelivery, ReverseError
from split_bridge import config_problem
from storage import Storage
from test_backfill import response, row
from test_bridge import qq_event
from test_qq_media import LOCATOR, PNG, QQStub
from test_reverse import peer, sent, update
from test_tg_egress import TelegramStub

GROUP = 100000101
CHAT = -1000000000101
BOT = 777
MEMBER = 12345
KEY = "A" * 40
OTHER = "B" * 40
LIMIT = 8 * 1024**2

# Injected only in tests. Real OpenPGP has a separate executable integration test.
PACKET = """import hashlib, os, sys
from pathlib import Path
from types import SimpleNamespace
op, key, status = sys.argv[1:]
data = sys.stdin.buffer.read()
if op == "encrypt":
    sys.stdout.buffer.write(b"test-packet:" + key.encode() + hashlib.sha256(data).digest() + data)
elif data.startswith(b"test-packet:"):
    recipient = data[12:52]
    plain = data[84:]
    if hashlib.sha256(plain).digest() != data[52:84]:
        sys.exit(2)
    os.write(int(status), b"[GNUPG:] DECRYPTION_KEY " + recipient + b" " + recipient +
             b" -\\n[GNUPG:] DECRYPTION_OKAY\\n")
    sys.stdout.buffer.write(plain)
else:
    sys.exit(2)
"""


class ArchiveBackupTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="agb-")
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.root = self.base / "source"
        self.dest = self.base / "restored"
        self.output = self.base / "snapshot.gpg"
        self.keys = self.base / "keys"
        self.keys.mkdir(mode=0o700)
        self.cfg = Config(routes=[Route(GROUP, CHAT, "both", tg_allowed_user_ids=[MEMBER])],
                          dry_run=False, split_tg_to_qq=True, tg_bot_id=BOT,
                          storage={"root": str(self.root)})

    def packet(self, _home, operation, key, status_fd, _max_output):
        return [sys.executable, "-B", "-c", PACKET, operation, key, str(status_fd)]

    def create_backup(self, *, limit=LIMIT, key=KEY):
        return backup.create_backup(self.root, self.output, self.keys, key, limit)

    def restore(self, receipt, *, key=KEY, dest=None, limit=LIMIT):
        return backup.restore_backup(self.output, dest or self.dest, self.keys, key,
                                     receipt["sha256"], receipt["snapshot_id"], limit)

    def stored(self, store, data=PNG):
        digest = hashlib.sha256(data).hexdigest()
        path = Path("media", "sha256", digest[:2], digest)
        (self.root / path.parent).mkdir(mode=0o700, parents=True, exist_ok=True)
        (self.root / path).write_bytes(data)
        message, _ = store.insert_message(GROUP, 15, source_at=1234000, body="offline original")
        media = store.attach_media(message, kind="image", state="stored", sha256=digest,
                                   bytes=len(data), relative_path=str(path), mime="image/png")
        return message, media, path

    def test_tampered_wrong_key_and_wrong_snapshot_leave_no_destination(self):
        packet = patch.object(backup, "gpg_command", side_effect=self.packet)
        packet.start()
        self.addCleanup(packet.stop)
        with closing(Storage.open(self.root)) as store:
            self.stored(store)
        receipt = self.create_backup()
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(backup.BackupError):
            self.restore(receipt, key=OTHER)
        with self.assertRaises(backup.BackupError):
            self.restore(receipt | {"snapshot_id": "0" * 32})
        with self.output.open("ab") as file:
            file.write(b"bad")
        with self.assertRaises(backup.BackupError):
            self.restore(receipt)
        self.assertEqual(set(p.name for p in self.base.iterdir()), {"source", "keys", "snapshot.gpg"})

    def test_refuses_existing_and_symlink_destinations_and_backup_output(self):
        with closing(Storage.open(self.root)):
            pass
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            receipt = self.create_backup()
            self.dest.mkdir()
            with self.assertRaises(backup.BackupError):
                self.restore(receipt)
            self.assertEqual(list(self.dest.iterdir()), [])
            self.dest.rmdir()
            self.dest.symlink_to(self.root, target_is_directory=True)
            for dest in (self.dest, self.dest / "escaped"):
                with self.subTest(dest=dest.name), self.assertRaises((backup.BackupError, OSError)):
                    self.restore(receipt, dest=dest)
            original = self.output.read_bytes()
            with self.assertRaises(backup.BackupError):
                self.create_backup()
            self.assertEqual(self.output.read_bytes(), original)

    def malicious_packet(self, manifest, payload=b""):
        header = json.dumps(manifest).encode()
        raw = backup.MAGIC + len(header).to_bytes(4, "big") + header + payload
        self.output.write_bytes(b"test-packet:" + KEY.encode() + hashlib.sha256(raw).digest() + raw)
        self.output.chmod(0o600)
        return {"snapshot_id": manifest["snapshot_id"],
                "sha256": hashlib.sha256(self.output.read_bytes()).hexdigest()}

    def test_rejects_malicious_paths_duplicate_and_oversized_payload(self):
        entry = {"path": "state/archive.sqlite3", "bytes": 1, "sha256": "0" * 64}
        manifest = {"snapshot_id": "1" * 32, "created_at": 1, "files": [entry]}
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            for files in ([entry | {"path": "../escape"}], [entry | {"path": "/escape"}],
                          [entry, entry], [entry | {"bytes": LIMIT + 1}], [entry | {"path": "state//archive.sqlite3"}]):
                with self.subTest(files=files), self.assertRaises(backup.BackupError):
                    self.restore(self.malicious_packet(manifest | {"files": files}))
            with self.assertRaises(backup.BackupError):
                self.restore(self.malicious_packet(manifest, b"bad digest"))
        self.assertFalse(self.dest.exists())
        self.assertFalse((self.base / "escape").exists())

    def test_refuses_missing_changed_or_symlinked_original_and_small_bound(self):
        with closing(Storage.open(self.root)) as store:
            _, _, relative = self.stored(store)
            with patch.object(backup, "gpg_command", side_effect=self.packet):
                with self.assertRaises(backup.BackupError):
                    self.create_backup(limit=1024)
                original = self.root / relative
                original.write_bytes(b"x" * len(PNG))
                with self.assertRaises(backup.BackupError):
                    self.create_backup()
                original.unlink()
                with self.assertRaises(backup.BackupError):
                    self.create_backup()
                outside = self.base / "outside"
                outside.write_bytes(PNG)
                original.symlink_to(outside)
                with self.assertRaises((backup.BackupError, OSError)):
                    self.create_backup()
                self.assertFalse(self.output.exists())

    def test_quarantine_requires_opt_in_grace_and_preserves_references(self):
        with closing(Storage.open(self.root)) as store:
            _, _, referenced = self.stored(store)
        incoming = self.root / "incoming"
        incoming.mkdir(mode=0o700)
        stale = incoming / "qq-image-stale.part"
        fresh = incoming / "qq-image-fresh.part"
        orphan_hash = hashlib.sha256(b"orphan").hexdigest()
        orphan = self.root / "media" / "sha256" / orphan_hash[:2] / orphan_hash
        orphan.parent.mkdir(mode=0o700, exist_ok=True)
        for file in (stale, fresh, orphan):
            file.write_bytes(b"orphan")
        for file in (stale, orphan, self.root / referenced):
            os.utime(file, (1, 1))
        self.assertEqual(backup.cleanup(self.root, 24)["eligible"], 2)
        self.assertTrue(stale.exists() and orphan.exists())
        self.assertEqual(backup.cleanup(self.root, 24, quarantine=True)["quarantined"], 2)
        self.assertFalse(stale.exists() or orphan.exists())
        self.assertTrue(fresh.exists() and (self.root / referenced).exists())
        quarantined = list((self.root / "quarantine").iterdir())
        self.assertEqual(len(quarantined), 2)
        self.assertEqual(backup.cleanup(self.root, 24, purge_after_days=1)["purged"], 0)
        for file in quarantined:
            os.utime(file, (1, 1))
        self.assertEqual(backup.cleanup(self.root, 24, purge_after_days=1)["purged"], 2)

    def test_real_gpg_ephemeral_key_end_to_end(self):
        if not shutil.which("gpg"):
            self.skipTest("GPG binary unavailable")
        base = ["gpg", "--no-options", "--homedir", str(self.keys), "--batch",
                "--pinentry-mode", "loopback", "--passphrase", ""]
        env = os.environ | {"GNUPGHOME": str(self.keys)}
        created = subprocess.run(base + ["--quick-generate-key", "Offline test <test@example.invalid>",
                                        "ed25519", "cert", "1d"], env=env, capture_output=True, timeout=30)
        if created.returncode and b"No agent running" in created.stderr:
            self.skipTest("GPG agent unavailable in socket-restricted sandbox")
        self.assertEqual(created.returncode, 0, created.stderr.decode())
        self.addCleanup(subprocess.run, ["gpgconf", "--homedir", str(self.keys), "--kill", "gpg-agent"],
                        env=env, capture_output=True, timeout=10)
        keys = subprocess.check_output(base + ["--with-colons", "--list-keys"], env=env).splitlines()
        primary = next(line.split(b":")[9].decode() for line in keys if line.startswith(b"fpr:"))
        subprocess.run(base + ["--quick-add-key", primary, "cv25519", "encr", "1d"], env=env, check=True,
                       capture_output=True, timeout=30)
        with closing(Storage.open(self.root)) as store:
            self.stored(store)
        receipt = self.create_backup(key=primary)
        with self.assertRaises(backup.BackupError):
            self.restore(receipt, key=OTHER)
        self.assertFalse(self.dest.exists())
        self.restore(receipt, key=primary)
        self.assertTrue((self.dest / "state" / "archive.sqlite3").is_file())

    def test_offline_capture_history_delivery_ipc_and_restore(self):
        asyncio.run(self.accept_archive())

    async def accept_archive(self):
        wall = 1_800_000_000_000
        self.cfg.ratelimit["tg_per_chat_per_min"] = 1
        event = threading.Event()
        continue_backup = threading.Event()
        original_snapshot = backup._snapshot

        def snapshot(*args):
            original_snapshot(*args)
            event.set()
            if not continue_backup.wait(5):
                raise TimeoutError("writer did not commit while backup was running")

        with closing(Storage.open(self.root)) as store:
            bridge = Bridge(self.cfg, store, clock=lambda: wall)
            self.cfg.tg_token = f"{BOT}:synthetic"
            fake_tg = TelegramStub()
            bridge.tg = Telegram(self.cfg, fake_tg)
            fake_qq = SimpleNamespace(call=AsyncMock(), send_available=True)
            health = ReceiveHealth(store)
            history = Backfill(bridge, fake_qq)
            reverse = ReverseDelivery(bridge, fake_qq)
            self.assertTrue(reverse.bind(BOT))
            cursor = reverse.cursor(BOT)
            wall += 2000
            accepted = reverse.ingest(BOT, cursor, [update(45, wall, topic=None, user=MEMBER)])
            self.assertEqual(accepted["pending_offset"], 46)
            fake_qq.call.return_value = sent(901, group_id=GROUP)
            self.assertTrue(await reverse.step(GROUP))
            self.assertEqual(fake_qq.call.call_args.args[0], "send_group_msg")
            cursor = reverse.cursor(BOT)
            accepted = reverse.ingest(BOT, cursor, [update(46, wall, topic=None, user=MEMBER)])
            self.assertEqual(accepted["pending_offset"], 47)

            def live(ident):
                return qq_event([{"type": "text", "data": {"text": f"offline live {ident}"}}],
                                msg_id=ident, group=GROUP)

            await health.on_event(bridge, live(30))
            await health.on_event(bridge, live(30))
            self.assertTrue(await bridge._send_next(GROUP))
            await health.on_event(bridge, live(31))
            self.assertFalse(await bridge._send_next(GROUP))
            self.assertEqual([method for method, _ in fake_tg.calls], ["sendMessage"])
            history.request({"version": 1, "op": "start", "group": GROUP, "limit": 1, "max_pages": 1})
            fake_qq.call.return_value = response(row(22, group=GROUP, body="offline history"))
            self.assertTrue(await history.step())
            self.assertEqual(fake_qq.call.call_args.args[0], "get_group_msg_history")
            history.request({"version": 1, "op": "start", "group": GROUP, "limit": 1, "max_pages": 1})
            bridge.media_session = QQStub()
            await health.on_event(bridge, qq_event([{"type": "image", "data": {"url": LOCATOR}}],
                                                   msg_id=15, group=GROUP))
            self.assertTrue(await bridge._fetch_next())
            archive_id = store.message_by_qq(GROUP, 15)["archive_key"]
            media, original_hash, original_state = store.db.execute("SELECT id, sha256, state FROM media").fetchone()
            self.assertEqual((original_hash, original_state), (hashlib.sha256(PNG).hexdigest(), "stored"))
            self.assertEqual(len(bridge.media_session.calls), 1)
            preserved = {
                table: [tuple(row) for row in store.db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                for table in ("messages", "media", "msg_map", "backfill_state", "qq_history_jobs",
                              "tg_reverse_poll", "qq_reverse_jobs", "outbox", "tg_egress_spend")
            }
            with (patch.object(backup, "gpg_command", side_effect=self.packet),
                  patch.object(backup, "_snapshot", side_effect=snapshot), ThreadPoolExecutor() as worker):
                task = worker.submit(self.create_backup)
                try:
                    async with asyncio.timeout(5):
                        while not event.is_set() and not task.done():
                            await asyncio.sleep(0.01)
                    if task.done():
                        task.result()
                        self.fail("backup did not wait for live capture")
                    await health.on_event(bridge, live(32))
                    self.assertIsNotNone(store.message_by_qq(GROUP, 32))
                finally:
                    continue_backup.set()
                receipt = task.result(timeout=5)
                self.restore(receipt)

        with closing(sqlite3.connect(self.dest / "state" / "archive.sqlite3")) as db:
            for table, expected in preserved.items():
                self.assertEqual(db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall(), expected)
        with Archive(self.dest) as reader:
            reply, _ = reader.submit({"version": 1, "op": "get", "archive_id": archive_id}, os.geteuid()).result()
            self.assertEqual(reply["message"]["archive_id"], archive_id)
            reply, data = reader.submit({"version": 1, "op": "file", "archive_id": archive_id, "media_id": str(media),
                                         "fetch": True}, os.geteuid()).result()
            self.assertEqual(reply["state"], "available")
            with closing(data):
                self.assertEqual(data.read(), PNG)

        wall += 65_000
        with closing(Storage.open(self.dest)) as restored:
            bridge = Bridge(self.cfg, restored, clock=lambda: wall)
            bridge.tg = Telegram(self.cfg, fake_tg)
            qq = SimpleNamespace(call=AsyncMock(), send_available=True)
            reverse = ReverseDelivery(bridge, qq)
            history = Backfill(bridge, qq)
            await bridge.on_onebot_event(live(33))
            self.assertFalse(await bridge._send_next(GROUP))
            self.assertFalse(await reverse.step(GROUP))
            self.assertFalse(await history.step())
            self.assertTrue(egress_ops.Operations(bridge).request({"op": "status"})["restore_held"])
            hello = {"op": "hello", "version": delivery_ipc.PROTOCOL_VERSION, "group": GROUP,
                     "dry_run": False, "route": [CHAT, 0], "history_route": [CHAT, 0],
                     "api_base": self.cfg.tg_api_base, "bot_id": BOT}
            server = delivery_ipc.DeliveryServer(bridge)
            async with peer(server, uid=os.geteuid() + 1) as streams:
                await delivery_ipc._write(streams[1], hello)
                self.assertEqual(await asyncio.wait_for(streams[0].read(), 1), b"")
            async with peer(server) as streams:
                await delivery_ipc._write(streams[1], hello)
                self.assertEqual(await delivery_ipc._read(streams[0]), {"error": "restore_held"})
            poller = reverse_ipc.PollServer(reverse)
            async with peer(poller) as streams:
                await delivery_ipc._write(streams[1], {"op": "hello", "version": reverse_ipc.VERSION,
                                                     "bot_id": BOT, "policy": reverse.policy})
                self.assertEqual(await delivery_ipc._read(streams[0]), {"ok": False, "error": "restore_held"})
            self.assertEqual([method for method, _ in fake_tg.calls], ["sendMessage"])
            qq.call.assert_not_called()
            with self.assertRaises(backup.BackupError):
                backup.approve_replay(self.dest, receipt["snapshot_id"])
        with self.assertRaises(backup.BackupError):
            backup.approve_replay(self.dest, "0" * 32)
        self.assertFalse(backup.approve_replay(self.dest, receipt["snapshot_id"])["restore_held"])
        with self.assertRaises(backup.BackupError):
            backup.approve_replay(self.dest, receipt["snapshot_id"])
        with closing(Storage.open(self.dest)) as restored:
            bridge = Bridge(self.cfg, restored, clock=lambda: wall)
            bridge.tg = Telegram(self.cfg, fake_tg)
            self.assertTrue(await bridge._send_next(GROUP))
            self.assertEqual([tuple(row) for row in restored.db.execute(
                "SELECT qq_message_id, tg_message_id FROM msg_map ORDER BY qq_message_id")],
                [(30, 1), (31, 2), (901, 45)])
            self.assertEqual([row[0] for row in restored.db.execute(
                "SELECT action FROM archive_restore_events ORDER BY id")], ["restored", "approved"])

    def test_soft_warning_and_wal_reserve_keep_intake_running(self):
        import qq_media
        from split_bridge import config_problem

        self.cfg.storage["soft_limit_gb"] = len(PNG) / 1024**3
        with closing(Storage.open(self.root)) as store:
            self.stored(store)
            bridge = Bridge(self.cfg, store)
            async def capture():
                interested = qq_event([{"type": "image", "data": {"url": LOCATOR}}], group=GROUP, msg_id=60)
                self.assertTrue(await bridge.on_onebot_event(interested))
                self.assertTrue(await bridge._fetch_next())

            bridge.media_session = QQStub()
            with (patch.object(qq_media.shutil, "disk_usage", return_value=SimpleNamespace(free=qq_media.DISK_RESERVE)),
                  self.assertLogs("bridge", level="WARNING") as warnings):
                bridge._check_disk_warnings()
                bridge._check_disk_warnings()
                asyncio.run(capture())
            self.assertEqual([line.rsplit(" ", 1)[-1] for line in warnings.output[:2]],
                             ["media_soft_limit", "wal_space_low"])
            self.assertEqual(len(warnings.output), 3)
            self.assertEqual(bridge.media_session.calls, [])
            self.assertIsNotNone(store.message_by_qq(GROUP, 60))
            self.assertEqual(store.db.execute("SELECT reason FROM media WHERE state='failed'").fetchone()[0],
                             "disk_limit")
            self.cfg.storage["soft_limit_gb"] = 0
            with (patch.object(qq_media.shutil, "disk_usage", return_value=SimpleNamespace(free=2 * qq_media.DISK_RESERVE)),
                  self.assertLogs("bridge", level="INFO") as recovered):
                bridge._check_disk_warnings()
            self.assertTrue(all("archive_disk_recovered" in line for line in recovered.output))
        self.assertIsNone(config_problem(self.cfg, is_sender=False))
        self.cfg.storage["soft_limit_gb"] = float("nan")
        self.assertIn("soft_limit_gb", config_problem(self.cfg, is_sender=False))
        self.cfg.storage["soft_limit_gb"] = 0
        self.cfg.storage["retention_days"] = 1
        self.assertIn("retention_days", config_problem(self.cfg, is_sender=False))

    def test_snapshots_staged_object_at_its_canonical_path_and_protects_it_from_cleanup(self):
        with closing(Storage.open(self.root)) as store:
            message, _ = store.insert_message(GROUP, 55, body="staged in progress")
            media = store.attach_media(message, kind="image")
            incoming = self.root / "incoming"
            incoming.mkdir(mode=0o700)
            staged = incoming / "qq-image-stale.part"
            staged.write_bytes(PNG)
            os.utime(staged, (1, 1))
            digest = hashlib.sha256(PNG).hexdigest()
            relative = f"media/sha256/{digest[:2]}/{digest}"
            job = store.enqueue("fetch_qq_image", {"media_id": media, "staged": {"name": staged.name, "metadata": {
                "relative_path": relative, "bytes": len(PNG), "sha256": digest, "mime": "image/png"}}},
                message_id=message)
            with self.assertRaises(backup.BackupError):
                backup.cleanup(self.root, 24, quarantine=True)
        self.assertEqual(backup.cleanup(self.root, 24, quarantine=True)["quarantined"], 0)
        self.assertTrue(staged.exists())
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            receipt = self.create_backup()
            self.restore(receipt)
        self.assertEqual((self.dest / relative).read_bytes(), PNG)
        with closing(sqlite3.connect(self.dest / "state" / "archive.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT state FROM outbox WHERE id=?", (job,)).fetchone()[0], "pending")

    def test_accepts_legacy_database_without_mutating_it_and_holds_upgraded_copy(self):
        from storage import _SCHEMA_V1

        self.root.mkdir(mode=0o700)
        state = self.root / "state"
        state.mkdir(mode=0o700)
        (state / "writer.lock").touch(mode=0o600)
        database = state / "archive.sqlite3"
        with closing(sqlite3.connect(database)) as db:
            db.executescript(_SCHEMA_V1 + "PRAGMA user_version=1;")
        before = database.read_bytes()
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            receipt = self.create_backup()
            self.restore(receipt)
        self.assertEqual(database.read_bytes(), before)
        with closing(Storage.open(self.dest, self.cfg)) as store:
            self.assertEqual(store.db.execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertTrue(store.restore_held)
            self.assertIsNone(store.egress.bot())

    def test_offline_operations_reject_linked_database_and_restore_rename_is_exclusive(self):
        with closing(Storage.open(self.root)):
            pass
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            receipt = self.create_backup()
            original_verify = backup._verify_key

            def compete(status, key):
                original_verify(status, key)
                self.dest.mkdir()
                (self.dest / "marker").write_bytes(b"existing")

            with patch.object(backup, "_verify_key", side_effect=compete), self.assertRaises(backup.BackupError):
                self.restore(receipt)
            self.assertEqual([path.name for path in self.dest.iterdir()], ["marker"])
            self.assertEqual((self.dest / "marker").read_bytes(), b"existing")
        database = self.root / "state" / "archive.sqlite3"
        outside = self.base / "outside.sqlite3"
        database.rename(outside)
        os.symlink(outside, database)
        for action in (lambda: backup.cleanup(self.root, 24, quarantine=True),
                       lambda: backup.approve_replay(self.root, receipt["snapshot_id"])):
            with self.assertRaises((backup.BackupError, OSError)):
                action()
        self.assertFalse((self.root / "quarantine").exists())

    def test_rollback_marker_refuses_query_and_backup_without_changes(self):
        with closing(Storage.open(self.root)) as store:
            store.insert_message(GROUP, 1, body="synthetic committed text")
        reader = self.enterContext(Archive(self.root))
        state = self.root / "state"
        marker = state / "archive.sqlite3-journal"
        for payload in (b"", b"synthetic recovery marker"):
            marker.write_bytes(payload)
            before = {path.name: path.read_bytes() for path in state.iterdir()}
            output_before = set(self.base.iterdir())
            with self.subTest(payload=payload, op="query"):
                with self.assertRaisesRegex(QueryError, "sqlite_recovery_required"):
                    reader.submit({"version": 1, "op": "search"}, os.geteuid()).result(5)
                with self.assertRaisesRegex(QueryError, "sqlite_recovery_required"):
                    with Archive(self.root):
                        pass
            with self.subTest(payload=payload, op="backup"):
                with patch.object(backup, "gpg_command", side_effect=self.packet) as command:
                    with self.assertRaisesRegex(backup.BackupError, "sqlite_recovery_required"):
                        self.create_backup()
                command.assert_not_called()
                self.assertEqual({path.name: path.read_bytes() for path in state.iterdir()}, before)
                self.assertEqual(set(self.base.iterdir()), output_before)
            self.output.unlink(missing_ok=True)

    def test_cleanup_cap_is_independent_and_protects_published_and_staged_references(self):
        incoming = self.root / "incoming"
        with closing(Storage.open(self.root)) as store:
            message, media, published = self.stored(store)
            incoming.mkdir(mode=0o700)
            stage = incoming / "qq-image-referenced.part"
            stage.write_bytes(b"synthetic staged original")
            digest = hashlib.sha256(stage.read_bytes()).hexdigest()
            staged_target = Path("media", "sha256", digest[:2], digest)
            store.enqueue("fetch_qq_image", {"media_id": media, "staged": {
                "name": stage.name, "metadata": {"relative_path": str(staged_target),
                                                 "bytes": stage.stat().st_size, "sha256": digest}}},
                message_id=message)
            (self.root / staged_target.parent).mkdir(mode=0o700, exist_ok=True)
            (self.root / staged_target).write_bytes(stage.read_bytes())
        orphan = incoming / "qq-image-unused.part"
        orphan.touch()
        for path in (stage, self.root / published, self.root / staged_target, orphan):
            os.utime(path, (1, 1))
        state = self.root / "state"
        before = {path.name: path.read_bytes() for path in state.iterdir()}
        with patch.object(backup, "MANIFEST_LIMIT", 200):
            with self.assertRaisesRegex(backup.BackupError, "byte_limit_exceeded"):
                self.create_backup()
            self.assertFalse(self.output.exists())
            self.assertEqual(backup.cleanup(self.root, 24), {"eligible": 1, "quarantined": 0, "purged": 0})
            self.assertEqual({path.name: path.read_bytes() for path in state.iterdir()}, before)
            holding = self.root / "quarantine"
            self.assertFalse(holding.exists())
            self.assertTrue(orphan.exists())
            self.assertEqual(backup.cleanup(self.root, 24, quarantine=True)["quarantined"], 1)
            self.assertFalse(orphan.exists())
            quarantined, = holding.iterdir()
            os.utime(quarantined, (1, 1))
            protected = holding / f"{'a' * 32}--{stage.name}"
            protected.write_bytes(stage.read_bytes())
            os.utime(protected, (1, 1))
            self.assertEqual(backup.cleanup(self.root, 24, purge_after_days=1)["purged"], 1)
            self.assertEqual(list(holding.iterdir()), [protected])
        self.assertEqual(stage.read_bytes(), (self.root / staged_target).read_bytes())
        self.assertEqual((self.root / published).read_bytes(), PNG)

    def test_restore_hold_preserves_pending_work_under_altered_configuration(self):
        asyncio.run(self.restart_altered_restore())

    async def restart_altered_restore(self):
        wall = 1_800_000_000_000
        second = Route(GROUP + 1, CHAT - 1, "qq_to_tg")
        self.cfg = replace(self.cfg, routes=[self.cfg.routes[0], second], archive={"expand_forwards": True})
        qq = SimpleNamespace(call=AsyncMock(), send_available=True)
        tg = SimpleNamespace(call=AsyncMock())

        def rows(db, table):
            return [tuple(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid")]

        with closing(Storage.open(self.root)) as store:
            bridge = Bridge(self.cfg, store, clock=lambda: wall)
            reverse = ReverseDelivery(bridge, qq)
            history = Backfill(bridge, qq)
            history.request({"version": 1, "op": "start", "group": GROUP, "limit": 1, "mirror": True})
            history.request({"version": 1, "op": "pause", "group": GROUP})
            self.assertTrue(reverse.bind(BOT))
            cursor = reverse.cursor(BOT)
            wall += 2000
            self.assertEqual(reverse.ingest(BOT, cursor, [update(n, wall, topic=None, user=MEMBER)
                                                         for n in (51, 52)])["queued"], 2)
            self.assertIsNotNone(reverse._start(GROUP))
            self.assertTrue(await bridge.on_onebot_event(qq_event(
                [{"type": "forward", "data": {"id": "synthetic_forward"}}], group=second.qq_group_id)))
            self.assertTrue(await bridge.on_onebot_event(qq_event(
                [{"type": "image", "data": {}}], group=GROUP, msg_id=99)))
            await bridge.on_onebot_event({"post_type": "notice", "notice_type": "group_recall",
                                          "group_id": GROUP, "message_id": 101})
            before = {table: rows(store.db, table) for table in ("tg_reverse_routes", "tg_reverse_poll",
                                                                "qq_history_jobs", "qq_forwards", "qq_recalls",
                                                                "outbox")}
            pending_reverse = rows(store.db, "qq_reverse_jobs")[1]
        with patch.object(backup, "gpg_command", side_effect=self.packet):
            receipt = self.create_backup()
            self.restore(receipt)

        changed_route = replace(self.cfg.routes[0], tg_topic_history=9, tg_allowed_user_ids=(MEMBER + 1,))
        changed = replace(self.cfg, routes=[changed_route, replace(second, enabled=False)],
                          archive={"expand_forwards": False})
        wall += 120_000
        for dry_run in (True, False):
            cfg = replace(changed, dry_run=dry_run)
            self.assertIsNone(config_problem(cfg, is_sender=False))
            with closing(Storage.open(self.dest)) as store:
                bridge = Bridge(cfg, store, clock=lambda: wall)
                bridge.tg = tg
                bridge.media_session = QQStub()
                reverse = ReverseDelivery(bridge, qq)
                history = Backfill(bridge, qq)
                self.assertTrue(store.restore_held)
                for table in before.keys() - {"outbox"}:
                    self.assertEqual(rows(store.db, table), before[table], table)
                self.assertEqual(rows(store.db, "outbox")[:len(before["outbox"])], before["outbox"])
                self.assertEqual(rows(store.db, "qq_reverse_jobs")[1], pending_reverse)
                self.assertEqual([tuple(row) for row in store.db.execute(
                    "SELECT state, reason, attempts FROM qq_reverse_jobs ORDER BY id")],
                    [("uncertain", "collector_restart", 1), ("pending", None, 0)])
                self.assertFalse(await bridge._recall_next())
                self.assertEqual(rows(store.db, "qq_recalls"), before["qq_recalls"])
                self.assertFalse(await bridge._fetch_next())
                self.assertFalse(await bridge._forward_next())
                self.assertFalse(await reverse.step(GROUP))
                self.assertFalse(await bridge._send_next(GROUP))
                self.assertFalse(await history.step())
                self.assertFalse(reverse.bind(BOT))
                with self.assertRaisesRegex(ValueError, "restore_held"):
                    reverse.cursor(BOT)
                if not dry_run:
                    async with peer(reverse_ipc.PollServer(reverse)) as streams:
                        with (patch.object(delivery_ipc, "_check_socket", return_value=SimpleNamespace(st_mode=0o600)),
                              patch.object(asyncio, "open_unix_connection", new=AsyncMock(return_value=streams)),
                              self.assertRaisesRegex(ReverseError, "collector_rejected")):
                            await reverse_ipc._poll_session(SimpleNamespace(cfg=cfg, call=tg.call), self.dest, BOT,
                                                          reverse_ipc.socket_path(self.dest))
                    await bridge.on_onebot_event({"post_type": "notice", "notice_type": "group_recall",
                                                  "group_id": GROUP, "message_id": 102})
                self.assertTrue(await bridge.on_onebot_event(qq_event(
                    [{"type": "text", "data": {"text": "still capturing"}}, {"type": "image", "data": {"url": LOCATOR}}],
                    group=GROUP, msg_id=200 + int(dry_run))))
                message = store.message_by_qq(GROUP, 200 + int(dry_run))
                self.assertEqual(message["body"], "still capturing[图片]")
                self.assertTrue(await bridge._fetch_next())
                self.assertEqual(store.db.execute("SELECT state FROM media WHERE message_id = ?", (message["id"],))
                                 .fetchone()[0], "stored")
                self.assertFalse(await bridge._fetch_next())
        qq.call.assert_not_awaited()
        tg.call.assert_not_awaited()

        backup.approve_replay(self.dest, receipt["snapshot_id"])
        wall += 120_000
        with closing(Storage.open(self.dest)) as store:
            bridge = Bridge(changed, store, clock=lambda: wall)
            ReverseDelivery(bridge, qq)
            Backfill(bridge, qq)
            await bridge._recall_next()
            self.assertNotEqual(rows(store.db, "tg_reverse_routes"), before["tg_reverse_routes"])
            self.assertEqual(store.db.execute("SELECT state, reason FROM qq_reverse_jobs WHERE update_id = 52")
                             .fetchone()[:], ("cancelled", "policy_revoked"))
            self.assertEqual(store.db.execute("SELECT state, reason FROM qq_history_jobs").fetchone()[:],
                             ("blocked", "mirror_destination_changed"))
            self.assertEqual(store.db.execute("SELECT state, reason FROM qq_forwards").fetchone()[:],
                             ("disabled", "forward_disabled"))
            self.assertEqual(store.db.execute(
                "SELECT state, last_error FROM outbox WHERE kind = 'expand_qq_forward'"
            ).fetchone()[:], ("dead", "forward_disabled"))
            self.assertEqual(store.db.execute("""
                SELECT o.state, o.last_error FROM outbox AS o JOIN routes AS r ON r.id = o.route_id
                WHERE o.kind = 'send_anchor' AND r.group_id = ?
            """, (second.qq_group_id,)).fetchone()[:], ("dead", "mirror_disabled"))
            self.assertEqual([row[0] for row in store.db.execute(
                "SELECT annotation_reason FROM qq_recalls ORDER BY qq_message_id")],
                ["target_changed", "original_unavailable"])
